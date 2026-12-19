"""FastAPI app that receives Twilio Media Streams and relays audio to AssemblyAI."""

from __future__ import annotations

import json
import os
import sys
from typing import Any
from xml.sax.saxutils import escape

from dotenv import load_dotenv
from fastapi import FastAPI, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse, Response

from app.call_session import VALID_TRACKS, CallSession
from app.assemblyai_session import speech_model_from_env

load_dotenv()
# Keep transcript lines visible while uvicorn is running.
sys.stdout.reconfigure(line_buffering=True)

app = FastAPI(title="Transcribe Twilio calls in real time")

# Most recent active call, used by the debug drop-session route.
_active_calls: dict[str, CallSession] = {}
_latest_call_sid: str | None = None


def public_base_url(request: Request) -> str:
    public_url = (os.getenv("PUBLIC_URL") or "").strip().rstrip("/")
    if public_url:
        return public_url
    host = request.headers.get("host") or "localhost:8000"
    forwarded_proto = (request.headers.get("x-forwarded-proto") or "").split(",")[0].strip()
    scheme = forwarded_proto or request.url.scheme or "https"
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
    base = public_base_url(request)
    stream_url = f"{to_wss_url(base)}/media"
    print(f"POST /voice returning Stream url={stream_url}")
    return Response(content=stream_twiml(stream_url), media_type="application/xml")


@app.api_route("/debug/drop-session", methods=["GET", "POST"])
async def debug_drop_session(track: str = "inbound") -> JSONResponse:
    """Force-close one AssemblyAI session so reconnect can be tested mid-call."""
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
    await websocket.accept()
    api_key = (os.getenv("ASSEMBLYAI_API_KEY") or "").strip()
    call: CallSession | None = None
    try:
        while True:
            raw = await websocket.receive_text()
            try:
                message: dict[str, Any] = json.loads(raw)
            except json.JSONDecodeError:
                print("ignored non-JSON Twilio frame")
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
                start = message.get("start") or {}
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
                if call is not None:
                    await call.on_media(message.get("media") or {})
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
            _active_calls.pop(call.call_sid, None)
            if _latest_call_sid == call.call_sid:
                _latest_call_sid = None
