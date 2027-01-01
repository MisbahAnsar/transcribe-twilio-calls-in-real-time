"""FastAPI app that receives Twilio Media Streams and relays audio to AssemblyAI."""

from __future__ import annotations

import asyncio
import json
import os
import sys
from typing import Any
from urllib.parse import parse_qsl
from xml.sax.saxutils import escape

from dotenv import load_dotenv
from fastapi import FastAPI, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse, Response
from starlette.requests import HTTPConnection
from twilio.request_validator import RequestValidator

from app.assemblyai_session import speech_model_from_env
from app.call_session import VALID_TRACKS, CallSession

load_dotenv()
# Keep transcript lines visible while uvicorn is running.
sys.stdout.reconfigure(line_buffering=True)

app = FastAPI(title="Transcribe Twilio calls in real time")

# Most recent active call, used by the debug drop-session route.
_active_calls: dict[str, CallSession] = {}
_latest_call_sid: str | None = None


def _env_flag(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on")


def public_base_url(connection: HTTPConnection) -> str:
    public_url = (os.getenv("PUBLIC_URL") or "").strip().rstrip("/")
    if public_url:
        return public_url
    host = connection.headers.get("host") or "localhost:8000"
    forwarded_proto = (connection.headers.get("x-forwarded-proto") or "").split(",")[0].strip()
    scheme = forwarded_proto or connection.url.scheme or "https"
    return f"{scheme}://{host}"


def to_wss_url(base_url: str) -> str:
    base = base_url.strip().rstrip("/")
    if base.startswith("https://"):
        return "wss://" + base[len("https://") :]
    if base.startswith("http://"):
        return "wss://" + base[len("http://") :]
    if base.startswith("wss://") or base.startswith("ws://"):
        return base.replace("ws://", "wss://", 1)
    return "wss://" + base


def build_signed_http_url(request: Request) -> str:
    base = public_base_url(request)
    url = f"{base}{request.url.path}"
    if request.url.query:
        url = f"{url}?{request.url.query}"
    return url


def build_signed_ws_url(websocket: WebSocket) -> str:
    base = to_wss_url(public_base_url(websocket))
    url = f"{base}{websocket.url.path}"
    if websocket.url.query:
        url = f"{url}?{websocket.url.query}"
    return url


def with_trailing_slash(url: str) -> str:
    """Return the same URL with a trailing slash on the path."""
    path, sep, query = url.partition("?")
    if path.endswith("/"):
        return url
    return f"{path}/{sep}{query}"


def parse_form_params(body: bytes) -> dict[str, Any]:
    """Parse application/x-www-form-urlencoded POST parameters for signature checks."""
    params: dict[str, Any] = {}
    if not body:
        return params
    for key, value in parse_qsl(body.decode("utf-8"), keep_blank_values=True):
        if key in params:
            existing = params[key]
            if isinstance(existing, list):
                existing.append(value)
            else:
                params[key] = [existing, value]
        else:
            params[key] = value
    return params


def signature_validation_enabled() -> bool:
    """Validation is on unless VALIDATE_TWILIO_SIGNATURE is explicitly false."""
    raw = (os.getenv("VALIDATE_TWILIO_SIGNATURE") or "").strip().lower()
    return raw not in ("0", "false", "no", "off")


def validate_twilio_signature(
    url: str,
    params: dict[str, Any],
    signature: str | None,
    *alternate_urls: str,
) -> tuple[bool, str]:
    """Validate X-Twilio-Signature unless explicitly disabled for local testing.

    Accepts the signature if it matches url or any alternate_urls.
    """
    if not signature_validation_enabled():
        return True, ""
    auth_token = (os.getenv("TWILIO_AUTH_TOKEN") or "").strip()
    if not auth_token:
        return False, "TWILIO_AUTH_TOKEN is missing; cannot validate Twilio signature"
    if not signature:
        return False, "missing X-Twilio-Signature header"
    validator = RequestValidator(auth_token)
    for candidate in (url, *alternate_urls):
        if validator.validate(candidate, params, signature):
            return True, ""
    return False, f"invalid X-Twilio-Signature for {url}"


def stream_twiml(stream_url: str) -> str:
    safe_url = escape(stream_url, {'"': "&quot;"})
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        "<Response>"
        "<Start>"
        f'<Stream url="{safe_url}" track="both_tracks" />'
        "</Start>"
        '<Pause length="600" />'
        "</Response>"
    )


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/voice")
async def voice(request: Request) -> Response:
    body = await request.body()
    params = parse_form_params(body)
    signed_url = build_signed_http_url(request)
    signature = request.headers.get("x-twilio-signature")
    ok, reason = validate_twilio_signature(signed_url, params, signature)
    if not ok:
        print(f"POST /voice rejected: {reason}")
        return Response(content="Forbidden", status_code=403)

    base = public_base_url(request)
    stream_url = f"{to_wss_url(base)}/media"
    print(f"POST /voice returning Stream url={stream_url}")
    return Response(content=stream_twiml(stream_url), media_type="application/xml")


@app.post("/debug/drop-session")
async def debug_drop_session(track: str = "inbound") -> JSONResponse:
    """Force-close one AssemblyAI session so reconnect can be tested mid-call."""
    if not _env_flag("ENABLE_DEBUG_ROUTES", default=False):
        return JSONResponse({"ok": False, "error": "not found"}, status_code=404)
    if track not in VALID_TRACKS:
        return JSONResponse(
            {"ok": False, "error": "track must be inbound or outbound"},
            status_code=400,
        )
    call = None
    if _latest_call_sid:
        call = _active_calls.get(_latest_call_sid)
    if call is None and _active_calls:
        call = next(reversed(_active_calls.values()))
    if call is None:
        return JSONResponse(
            {"ok": False, "error": "no active call"},
            status_code=404,
        )
    dropped = await call.force_close_track(track)
    if not dropped:
        return JSONResponse(
            {"ok": False, "error": f"no {track} session on the active call"},
            status_code=404,
        )
    return JSONResponse({"ok": True, "track": track, "callSid": call.call_sid})


@app.websocket("/media")
async def media(websocket: WebSocket) -> None:
    global _latest_call_sid
    signed_url = build_signed_ws_url(websocket)
    signature = websocket.headers.get("x-twilio-signature")
    # Twilio notes that voice WSS handshake signatures can be computed over the
    # URL with a trailing slash, so accept either form.
    ok, reason = validate_twilio_signature(
        signed_url, {}, signature, with_trailing_slash(signed_url)
    )
    if not ok:
        print(f"WS /media rejected: {reason}")
        await websocket.close(code=1008)
        return

    await websocket.accept()
    api_key = (os.getenv("ASSEMBLYAI_API_KEY") or "").strip()
    call: CallSession | None = None
    try:
        while True:
            raw = await websocket.receive_text()
            try:
                message = json.loads(raw)
            except json.JSONDecodeError:
                print("ignored non-JSON Twilio frame")
                continue
            if not isinstance(message, dict):
                print("ignored Twilio frame that is not a JSON object")
                continue

            event = message.get("event")
            if event == "connected":
                print(
                    "Twilio Media Stream connected "
                    f"protocol={message.get('protocol')} version={message.get('version')}"
                )
                continue

            if event == "start":
                if not api_key:
                    print("ASSEMBLYAI_API_KEY is missing; cannot open streaming sessions")
                    await websocket.close()
                    return
                start = message.get("start")
                if not isinstance(start, dict):
                    start = {}
                if call is not None:
                    # Twilio sends start once per stream; ignore a duplicate so the
                    # sessions already open for this call are not orphaned.
                    print("ignored duplicate start event")
                    continue
                call = CallSession(api_key=api_key, speech_model=speech_model_from_env())
                try:
                    await call.start(start)
                except Exception as exc:
                    print(f"failed to start AssemblyAI sessions: {exc}")
                    await call.stop()
                    await websocket.close()
                    return
                _latest_call_sid = call.call_sid
                _active_calls[call.call_sid] = call
                continue

            if event == "media":
                media_event = message.get("media")
                if call is not None and isinstance(media_event, dict):
                    await call.on_media(media_event)
                continue

            if event == "stop":
                if call is not None:
                    await call.stop()
                break
    except WebSocketDisconnect:
        print("Twilio Media Stream disconnected")
        if call is not None:
            await call.stop()
    finally:
        if call is not None:
            # Covers unexpected errors and server shutdown, not just stop/disconnect,
            # so no AssemblyAI session is left open and billing.
            try:
                await asyncio.shield(call.stop())
            except Exception as exc:
                print(f"error while stopping call sessions: {exc}")
            _active_calls.pop(call.call_sid, None)
            if _latest_call_sid == call.call_sid:
                _latest_call_sid = None
