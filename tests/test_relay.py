"""Behavior tests for Twilio signature validation, per-track isolation, shutdown, and startup."""

from __future__ import annotations

import asyncio
import base64
import json
import time
from typing import Any

import pytest
import websockets
from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect
from twilio.request_validator import RequestValidator
from websockets.datastructures import Headers
from websockets.http11 import Response as WsResponse

from app import main as app_main
from app.assemblyai_session import AssemblyAISession, AuthenticationError
from app.call_session import CallSession

TEST_AUTH_TOKEN = "test_twilio_auth_token_12345"
TEST_PUBLIC_URL = "https://example.ngrok-free.app"


def _signed_headers(url: str, params: dict[str, Any] | None = None) -> dict[str, str]:
    sig = RequestValidator(TEST_AUTH_TOKEN).compute_signature(url, params or {})
    return {"X-Twilio-Signature": sig}


# ---------------------------------------------------------------------------
# 1. Twilio signature validation and debug route gating
# ---------------------------------------------------------------------------


def test_voice_rejects_missing_and_invalid_signature(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TWILIO_AUTH_TOKEN", TEST_AUTH_TOKEN)
    monkeypatch.setenv("PUBLIC_URL", TEST_PUBLIC_URL)
    monkeypatch.setenv("VALIDATE_TWILIO_SIGNATURE", "true")

    client = TestClient(app_main.app)
    form = {"CallSid": "CA123", "From": "+15550001111", "To": "+15550002222"}

    # Missing signature -> 403
    resp_missing = client.post("/voice", data=form)
    assert resp_missing.status_code == 403

    # Wrong signature -> 403
    resp_bad = client.post(
        "/voice",
        data=form,
        headers={"X-Twilio-Signature": "not-a-valid-signature"},
    )
    assert resp_bad.status_code == 403

    # Valid signature against PUBLIC_URL/voice + POST params -> 200 TwiML
    headers = _signed_headers(f"{TEST_PUBLIC_URL}/voice", form)
    resp_ok = client.post("/voice", data=form, headers=headers)
    assert resp_ok.status_code == 200
    assert "application/xml" in resp_ok.headers["content-type"]
    assert 'url="wss://example.ngrok-free.app/media"' in resp_ok.text
    assert 'track="both_tracks"' in resp_ok.text


def test_media_rejects_unsigned_and_bad_signature_before_session(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("TWILIO_AUTH_TOKEN", TEST_AUTH_TOKEN)
    monkeypatch.setenv("PUBLIC_URL", TEST_PUBLIC_URL)
    monkeypatch.setenv("VALIDATE_TWILIO_SIGNATURE", "true")
    monkeypatch.setenv("ASSEMBLYAI_API_KEY", "test_key")

    created_sessions: list[Any] = []

    class TrackingCallSession:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            created_sessions.append((args, kwargs))

    monkeypatch.setattr(app_main, "CallSession", TrackingCallSession)

    client = TestClient(app_main.app)

    # Unsigned WebSocket upgrade is rejected before accept / CallSession creation
    with pytest.raises(WebSocketDisconnect):
        with client.websocket_connect("/media"):
            pass

    # Bad signature is also rejected
    with pytest.raises(WebSocketDisconnect):
        with client.websocket_connect(
            "/media", headers={"X-Twilio-Signature": "bad-sig"}
        ):
            pass

    assert created_sessions == []

    # Valid signature against wss://example.ngrok-free.app/media is accepted
    ws_headers = _signed_headers("wss://example.ngrok-free.app/media")
    with client.websocket_connect("/media", headers=ws_headers) as ws:
        ws.send_text(json.dumps({"event": "connected", "protocol": "Call", "version": "1.0.0"}))
        ws.send_text(json.dumps({"event": "stop"}))


def test_debug_drop_session_returns_404_by_default(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("ENABLE_DEBUG_ROUTES", raising=False)
    client = TestClient(app_main.app)

    resp = client.post("/debug/drop-session?track=inbound")
    assert resp.status_code == 404

    monkeypatch.setenv("ENABLE_DEBUG_ROUTES", "false")
    resp_false = client.post("/debug/drop-session?track=inbound")
    assert resp_false.status_code == 404


# ---------------------------------------------------------------------------
# Helpers: fake local AssemblyAI WebSocket server
# ---------------------------------------------------------------------------


class FakeAssemblyAIServer:
    """Local WebSocket server mimicking AssemblyAI v3 streaming protocol."""

    def __init__(self) -> None:
        self.server: Any = None
        self.port: int = 0
        self.connections: list[dict[str, Any]] = []
        self.connect_attempts: int = 0
        self.reject_until: float = 0.0
        self.reject_http_status: int | None = None
        self.fail_first_n_http: int = 0
        self.close_before_begin_code: int | None = None
        self.close_before_begin_error: str | None = None
        self.begin_delay: float = 0.0
        self.received_frames: list[tuple[int, float, int]] = []  # (conn_id, monotonic_t, bytes)
        self.terminates_received: list[int] = []
        self.active_sockets: dict[int, Any] = {}

    async def __aenter__(self) -> "FakeAssemblyAIServer":
        self.server = await websockets.serve(
            self._handler,
            "127.0.0.1",
            0,
            process_request=self._process_request,
        )
        self.port = self.server.sockets[0].getsockname()[1]
        return self

    async def __aexit__(self, *args: Any) -> None:
        if self.server is not None:
            self.server.close()
            await self.server.wait_closed()

    @property
    def ws_base(self) -> str:
        return f"ws://127.0.0.1:{self.port}/v3/ws"

    def _process_request(self, connection: Any, request: Any) -> WsResponse | None:
        self.connect_attempts += 1
        if self.reject_http_status is not None:
            return WsResponse(
                self.reject_http_status,
                "Rejected",
                Headers(),
                b"rejected",
            )
        if self.fail_first_n_http > 0:
            self.fail_first_n_http -= 1
            return WsResponse(503, "Service Unavailable", Headers(), b"try again")
        if time.monotonic() < self.reject_until:
            return WsResponse(503, "Outage", Headers(), b"outage")
        return None

    async def _handler(self, ws: Any) -> None:
        conn_id = len(self.connections)
        record = {
            "id": conn_id,
            "bytes": 0,
            "timestamps": [],
            "terminated": False,
        }
        self.connections.append(record)
        self.active_sockets[conn_id] = ws
        try:
            if self.close_before_begin_code is not None:
                if self.close_before_begin_error:
                    await ws.send(
                        json.dumps(
                            {
                                "type": "Error",
                                "error_code": self.close_before_begin_code,
                                "error": self.close_before_begin_error,
                            }
                        )
                    )
                await ws.close(code=self.close_before_begin_code, reason="See Error message")
                return

            if self.begin_delay > 0:
                await asyncio.sleep(self.begin_delay)

            await ws.send(
                json.dumps(
                    {
                        "type": "Begin",
                        "id": f"sess-{conn_id}",
                        "configuration": {"model": "assemblyai-stt-3-7-realtime"},
                    }
                )
            )
            async for message in ws:
                now = time.monotonic()
                if isinstance(message, bytes):
                    record["bytes"] += len(message)
                    record["timestamps"].append(now)
                    self.received_frames.append((conn_id, now, len(message)))
                else:
                    data = json.loads(message)
                    if data.get("type") == "Terminate":
                        record["terminated"] = True
                        self.terminates_received.append(conn_id)
                        await ws.send(
                            json.dumps(
                                {
                                    "type": "Termination",
                                    "audio_duration_seconds": round(record["bytes"] / 8000, 2),
                                }
                            )
                        )
                        await ws.close(code=1000)
                        return
        except websockets.ConnectionClosed:
            pass
        finally:
            self.active_sockets.pop(conn_id, None)


# ---------------------------------------------------------------------------
# 2. Per-track isolation during a 7.5-second outage and replay
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_per_track_isolation_during_7_5s_outage() -> None:
    """Reproduce the 7.5s outage scenario: healthy track must not stall."""
    async with FakeAssemblyAIServer() as inbound_srv, FakeAssemblyAIServer() as outbound_srv:
        def factory(track: str, api_key: str, speech_model: str) -> AssemblyAISession:
            srv = inbound_srv if track == "inbound" else outbound_srv
            return AssemblyAISession(
                track,
                api_key,
                speech_model,
                ws_base=srv.ws_base,
                backoff_start=0.25,
                backoff_cap=1.0,
                catch_up_sleep=0.04,
            )

        call = CallSession("test_key", "assemblyai-stt-3-7-realtime", session_factory=factory)
        await call.start({"callSid": "CA-ISOLATION", "tracks": ["inbound", "outbound"]})

        frame_b64 = base64.b64encode(bytes([0xFF] * 160)).decode("ascii")

        # Stream 20ms frames to both tracks for ~12 seconds total:
        # at t=0.5s drop inbound and keep it down for 7.5s (until t=8.0s),
        # then let inbound reconnect and replay buffered audio while outbound keeps flowing.
        start_t = time.monotonic()
        dropped = False
        while time.monotonic() - start_t < 11.5:
            elapsed = time.monotonic() - start_t
            if not dropped and elapsed >= 0.5:
                dropped = True
                inbound_srv.reject_until = time.monotonic() + 7.5
                await call.force_close_track("inbound")

            await call.on_media({"track": "inbound", "payload": frame_b64})
            await call.on_media({"track": "outbound", "payload": frame_b64})
            await asyncio.sleep(0.02)

        await call.stop()

        # Verify outbound kept receiving frames continuously with no multi-second stall.
        out_timestamps = outbound_srv.connections[0]["timestamps"]
        assert len(out_timestamps) >= 80, f"expected >=80 outbound chunks, got {len(out_timestamps)}"
        gaps = [b - a for a, b in zip(out_timestamps, out_timestamps[1:])]
        max_gap = max(gaps)
        print(
            f"[stall test] outbound chunks={len(out_timestamps)}, "
            f"max_gap={max_gap:.3f}s, inbound_connections={len(inbound_srv.connections)}"
        )
        assert max_gap < 0.5, f"healthy outbound track stalled for {max_gap:.3f}s"

        # Verify inbound reconnected and replayed buffered audio on its second connection.
        assert len(inbound_srv.connections) >= 2
        assert inbound_srv.connections[1]["bytes"] >= 40_000
        assert outbound_srv.connections[0]["terminated"] is True


# ---------------------------------------------------------------------------
# 3. Independent close with timeout
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_independent_close_when_one_session_hangs_or_raises() -> None:
    async with FakeAssemblyAIServer() as healthy_srv:
        healthy_session = AssemblyAISession(
            "outbound",
            "test_key",
            "assemblyai-stt-3-7-realtime",
            ws_base=healthy_srv.ws_base,
        )

        class HangingSession(AssemblyAISession):
            def __init__(self) -> None:
                super().__init__(
                    "inbound",
                    "test_key",
                    "assemblyai-stt-3-7-realtime",
                    ws_base=healthy_srv.ws_base,
                )
                self.aborted = False

            async def start(self) -> None:
                pass

            async def flush_and_terminate(self) -> None:
                await asyncio.sleep(30.0)

            async def force_abort(self) -> None:
                self.aborted = True

        hanging = HangingSession()

        def factory(track: str, api_key: str, speech_model: str) -> AssemblyAISession:
            return hanging if track == "inbound" else healthy_session

        call = CallSession(
            "test_key",
            "assemblyai-stt-3-7-realtime",
            session_factory=factory,
            close_timeout=0.4,
        )
        await call.start({"callSid": "CA-CLOSE-HANG", "tracks": ["inbound", "outbound"]})

        t0 = time.monotonic()
        await call.stop()
        elapsed = time.monotonic() - t0

        assert elapsed < 2.0, f"stop() took too long: {elapsed:.2f}s"
        assert hanging.aborted is True
        assert healthy_srv.connections[0]["terminated"] is True


@pytest.mark.asyncio
async def test_independent_close_when_one_session_raises() -> None:
    async with FakeAssemblyAIServer() as healthy_srv:
        healthy_session = AssemblyAISession(
            "outbound",
            "test_key",
            "assemblyai-stt-3-7-realtime",
            ws_base=healthy_srv.ws_base,
        )

        class RaisingSession(AssemblyAISession):
            def __init__(self) -> None:
                super().__init__(
                    "inbound",
                    "test_key",
                    "assemblyai-stt-3-7-realtime",
                    ws_base=healthy_srv.ws_base,
                )
                self.aborted = False

            async def start(self) -> None:
                pass

            async def flush_and_terminate(self) -> None:
                raise RuntimeError("boom during close")

            async def force_abort(self) -> None:
                self.aborted = True

        raising = RaisingSession()

        def factory(track: str, api_key: str, speech_model: str) -> AssemblyAISession:
            return raising if track == "inbound" else healthy_session

        call = CallSession(
            "test_key",
            "assemblyai-stt-3-7-realtime",
            session_factory=factory,
            close_timeout=2.0,
        )
        await call.start({"callSid": "CA-CLOSE-RAISE", "tracks": ["inbound", "outbound"]})
        await call.stop()

        assert raising.aborted is True
        assert healthy_srv.connections[0]["terminated"] is True


# ---------------------------------------------------------------------------
# 4. Hangup during outage: final reconnect flush or explicit loss log
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_hangup_during_outage_flushes_via_final_reconnect() -> None:
    async with FakeAssemblyAIServer() as srv:
        session = AssemblyAISession(
            "inbound",
            "test_key",
            "assemblyai-stt-3-7-realtime",
            ws_base=srv.ws_base,
            backoff_start=5.0,  # Long backoff so background reconnect is still sleeping
            final_reconnect_timeout=3.0,
            catch_up_sleep=0.0,
        )
        await session.start()
        # Drop the session and temporarily reject reconnects.
        srv.reject_until = time.monotonic() + 0.3
        await session.force_close()
        await asyncio.sleep(0.1)

        # Buffer 1600 bytes (200 ms) while disconnected.
        for _ in range(10):
            session.enqueue_audio(bytes([0xAB] * 160))
        await asyncio.sleep(0.25)

        # Allow the final reconnect on hangup to succeed.
        srv.reject_until = 0.0
        await session.flush_and_terminate()

        assert len(srv.connections) == 2
        assert srv.connections[1]["bytes"] == 1600
        assert srv.connections[1]["terminated"] is True


@pytest.mark.asyncio
async def test_hangup_during_outage_logs_exact_lost_bytes_when_reconnect_fails(
    capsys: pytest.CaptureFixture[str],
) -> None:
    async with FakeAssemblyAIServer() as srv:
        session = AssemblyAISession(
            "inbound",
            "test_key",
            "assemblyai-stt-3-7-realtime",
            ws_base=srv.ws_base,
            backoff_start=5.0,
            final_reconnect_timeout=1.0,
        )
        await session.start()
        srv.reject_http_status = 503
        await session.force_close()
        await asyncio.sleep(0.1)

        # Buffer 1600 bytes (200 ms) while disconnected.
        for _ in range(10):
            session.enqueue_audio(bytes([0xCD] * 160))
        await asyncio.sleep(0.05)

        await session.flush_and_terminate()
        out = capsys.readouterr().out
        assert "lost 1600 bytes (200 ms) of buffered audio" in out


# ---------------------------------------------------------------------------
# 5. Startup: concurrent connect, transient retry, fast-fail on bad API key
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_startup_connects_both_tracks_concurrently() -> None:
    async with FakeAssemblyAIServer() as srv:
        srv.begin_delay = 0.35

        def factory(track: str, api_key: str, speech_model: str) -> AssemblyAISession:
            return AssemblyAISession(track, api_key, speech_model, ws_base=srv.ws_base)

        call = CallSession("test_key", "assemblyai-stt-3-7-realtime", session_factory=factory)
        t0 = time.monotonic()
        await call.start({"callSid": "CA-CONCURRENT", "tracks": ["inbound", "outbound"]})
        elapsed = time.monotonic() - t0
        await call.stop()

        # Sequential would take >= 0.70s; concurrent takes ~0.35s.
        assert elapsed < 0.60, f"startup was not concurrent: {elapsed:.3f}s"
        assert len(srv.connections) == 2


@pytest.mark.asyncio
async def test_startup_retries_transient_http_503() -> None:
    async with FakeAssemblyAIServer() as srv:
        srv.fail_first_n_http = 1
        session = AssemblyAISession(
            "inbound",
            "test_key",
            "assemblyai-stt-3-7-realtime",
            ws_base=srv.ws_base,
            startup_max_attempts=3,
            startup_backoff_start=0.05,
        )
        await session.start()
        await session.flush_and_terminate()

        assert srv.connect_attempts == 2
        assert len(srv.connections) == 1


@pytest.mark.asyncio
async def test_startup_fails_fast_on_http_401() -> None:
    async with FakeAssemblyAIServer() as srv:
        srv.reject_http_status = 401
        session = AssemblyAISession(
            "inbound",
            "bad_key",
            "assemblyai-stt-3-7-realtime",
            ws_base=srv.ws_base,
            startup_max_attempts=3,
            startup_backoff_start=0.5,
        )
        with pytest.raises(AuthenticationError):
            await session.start()

        # Must not retry a 401.
        assert srv.connect_attempts == 1


@pytest.mark.asyncio
async def test_startup_fails_fast_on_close_1008_invalid_api_key() -> None:
    async with FakeAssemblyAIServer() as srv:
        srv.close_before_begin_code = 1008
        srv.close_before_begin_error = "Unauthorized Connection: Invalid API key"
        session = AssemblyAISession(
            "inbound",
            "bad_key",
            "assemblyai-stt-3-7-realtime",
            ws_base=srv.ws_base,
            startup_max_attempts=3,
            startup_backoff_start=0.5,
        )
        with pytest.raises(AuthenticationError):
            await session.start()

        # Must not retry an Invalid API key 1008.
        assert srv.connect_attempts == 1


# ---------------------------------------------------------------------------
# Review follow-ups: WSS trailing-slash signature, strict toggle, close budget
# ---------------------------------------------------------------------------


def test_media_accepts_signature_over_url_with_trailing_slash(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("TWILIO_AUTH_TOKEN", TEST_AUTH_TOKEN)
    monkeypatch.setenv("PUBLIC_URL", TEST_PUBLIC_URL)
    monkeypatch.setenv("VALIDATE_TWILIO_SIGNATURE", "true")

    client = TestClient(app_main.app)
    headers = _signed_headers("wss://example.ngrok-free.app/media/")
    with client.websocket_connect("/media", headers=headers) as ws:
        ws.send_text(json.dumps({"event": "connected", "protocol": "Call", "version": "1.0.0"}))
        ws.send_text(json.dumps({"event": "stop"}))

    # A signature over a different path is still rejected.
    bad = _signed_headers("wss://example.ngrok-free.app/other/")
    with pytest.raises(WebSocketDisconnect):
        with client.websocket_connect("/media", headers=bad):
            pass


def test_signature_toggle_typo_keeps_validation_on(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TWILIO_AUTH_TOKEN", TEST_AUTH_TOKEN)
    monkeypatch.setenv("PUBLIC_URL", TEST_PUBLIC_URL)
    client = TestClient(app_main.app)
    form = {"CallSid": "CA123", "Direction": "inbound"}

    monkeypatch.setenv("VALIDATE_TWILIO_SIGNATURE", "flase")
    assert client.post("/voice", data=form).status_code == 403

    monkeypatch.setenv("VALIDATE_TWILIO_SIGNATURE", "false")
    assert client.post("/voice", data=form).status_code == 200


def test_close_timeout_covers_final_reconnect_and_full_buffer_replay() -> None:
    from app.assemblyai_session import (
        BYTES_PER_MS,
        CATCH_UP_SLEEP_SECONDS,
        DOWN_BUFFER_MAX_BYTES,
        FINAL_RECONNECT_TIMEOUT_SECONDS,
        TARGET_CHUNK_BYTES,
        TERMINATION_TIMEOUT_SECONDS,
    )
    from app.call_session import SESSION_CLOSE_TIMEOUT_SECONDS

    replay_chunks = DOWN_BUFFER_MAX_BYTES / TARGET_CHUNK_BYTES
    worst_case = (
        2.0  # waiting for the sender task to stop
        + 2.0  # waiting for an in-flight reconnect to exit
        + FINAL_RECONNECT_TIMEOUT_SECONDS
        + replay_chunks * CATCH_UP_SLEEP_SECONDS
        + TERMINATION_TIMEOUT_SECONDS
    )
    assert DOWN_BUFFER_MAX_BYTES / BYTES_PER_MS == 30_000
    assert SESSION_CLOSE_TIMEOUT_SECONDS >= worst_case, (
        f"close timeout {SESSION_CLOSE_TIMEOUT_SECONDS}s is shorter than the "
        f"worst-case final flush of {worst_case:.1f}s"
    )


@pytest.mark.asyncio
async def test_force_abort_leaves_no_sender_waiter_tasks() -> None:
    async with FakeAssemblyAIServer() as srv:
        for drop_first in (False, True):
            session = AssemblyAISession(
                "inbound",
                "test_key",
                "assemblyai-stt-3-7-realtime",
                ws_base=srv.ws_base,
                backoff_start=30.0,
            )
            await session.start()
            if drop_first:
                # Session down: the sender waits on the queue, ready, and close events.
                await session.force_close()
            await asyncio.sleep(0.2)
            waiters_before = [
                task
                for task in asyncio.all_tasks()
                if not task.done()
                and task.get_coro().__qualname__ in ("Queue.get", "Event.wait")
            ]
            assert waiters_before, "expected the sender to be waiting before abort"
            await session.force_abort()
            await asyncio.sleep(0)
            leaked = [
                task
                for task in asyncio.all_tasks()
                if not task.done()
                and task.get_coro().__qualname__ in ("Queue.get", "Event.wait")
            ]
            assert leaked == [], f"leaked waiter tasks after force_abort: {leaked}"


# ---------------------------------------------------------------------------
# Line-by-line review: no AssemblyAI socket is left open on hangup or errors
# ---------------------------------------------------------------------------


def _open_server_sockets(srv: FakeAssemblyAIServer) -> int:
    return sum(1 for ws in srv.active_sockets.values() if int(ws.state) == 1)


async def _hangup_while_reconnect_waits_for_begin(pending_frames: int) -> FakeAssemblyAIServer:
    srv = FakeAssemblyAIServer()
    await srv.__aenter__()
    session = AssemblyAISession(
        "inbound",
        "test_key",
        "assemblyai-stt-3-7-realtime",
        ws_base=srv.ws_base,
        backoff_start=0.1,
        backoff_cap=0.1,
        catch_up_sleep=0.0,
    )
    await session.start()
    # Drop the session, then make the reconnect connect but stall before Begin.
    srv.begin_delay = 5.0
    await session.force_close()
    await asyncio.sleep(0.6)
    assert session.ws is not None and not session._ready
    for _ in range(pending_frames):
        session.enqueue_audio(bytes([0xAB] * 160))
    await asyncio.sleep(0.05)
    srv.begin_delay = 0.0
    await session.flush_and_terminate()
    await asyncio.sleep(0.3)
    return srv


@pytest.mark.asyncio
async def test_hangup_closes_reconnect_socket_that_never_received_begin() -> None:
    srv = await _hangup_while_reconnect_waits_for_begin(pending_frames=5)
    try:
        assert _open_server_sockets(srv) == 0
        # Buffered audio is still flushed and terminated on the final reconnect.
        assert srv.connections[-1]["bytes"] == 800
        assert srv.connections[-1]["terminated"] is True
    finally:
        await srv.__aexit__(None, None, None)


class _FakeTwilioSocket:
    def __init__(self, messages: list[Any]) -> None:
        self.messages = list(messages)
        self.headers = {"host": "localhost:8000"}
        self.url = type("U", (), {"path": "/media", "query": "", "scheme": "ws"})()

    async def accept(self) -> None:
        pass

    async def close(self, code: int = 1000) -> None:
        pass

    async def receive_text(self) -> str:
        if self.messages:
            return self.messages.pop(0)
        raise WebSocketDisconnect(1000)


@pytest.mark.asyncio
async def test_media_stops_sessions_when_handler_fails_or_is_cancelled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("VALIDATE_TWILIO_SIGNATURE", "false")
    monkeypatch.setenv("ASSEMBLYAI_API_KEY", "test_key")
    start = json.dumps(
        {"event": "start", "start": {"callSid": "CA-CLEANUP", "tracks": ["inbound", "outbound"]}}
    )
    real_connect = websockets.connect

    async with FakeAssemblyAIServer() as srv:

        async def patched_connect(url: str, **kwargs: Any) -> Any:
            return await real_connect(srv.ws_base + "?" + url.split("?", 1)[1], **kwargs)

        monkeypatch.setattr(websockets, "connect", patched_connect)

        # An unexpected error inside the handler still terminates both sessions.
        class FailingSocket(_FakeTwilioSocket):
            async def receive_text(self) -> str:
                if self.messages:
                    return self.messages.pop(0)
                raise RuntimeError("boom")

        with pytest.raises(RuntimeError):
            await app_main.media(FailingSocket([start]))
        await asyncio.sleep(0.3)
        assert len(srv.connections) == 2
        assert _open_server_sockets(srv) == 0
        assert all(c["terminated"] for c in srv.connections)

        # Server shutdown cancels the handler; sessions are still terminated.
        gate = asyncio.Event()

        class BlockingSocket(_FakeTwilioSocket):
            async def receive_text(self) -> str:
                if self.messages:
                    return self.messages.pop(0)
                await gate.wait()
                raise WebSocketDisconnect(1000)

        task = asyncio.create_task(app_main.media(BlockingSocket([start])))
        await asyncio.sleep(0.5)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await asyncio.sleep(0.3)
        assert len(srv.connections) == 4
        assert _open_server_sockets(srv) == 0
        assert all(c["terminated"] for c in srv.connections)


@pytest.mark.asyncio
async def test_media_ignores_malformed_frames_and_duplicate_start(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("VALIDATE_TWILIO_SIGNATURE", "false")
    monkeypatch.setenv("ASSEMBLYAI_API_KEY", "test_key")
    start = json.dumps(
        {"event": "start", "start": {"callSid": "CA-MALFORMED", "tracks": ["inbound", "outbound"]}}
    )
    real_connect = websockets.connect

    async with FakeAssemblyAIServer() as srv:

        async def patched_connect(url: str, **kwargs: Any) -> Any:
            return await real_connect(srv.ws_base + "?" + url.split("?", 1)[1], **kwargs)

        monkeypatch.setattr(websockets, "connect", patched_connect)
        socket = _FakeTwilioSocket(
            [
                start,
                "[1, 2]",
                json.dumps({"event": "media", "media": "not-an-object"}),
                json.dumps({"event": "media", "media": {"track": "inbound", "payload": "abcde"}}),
                start,
                json.dumps({"event": "stop"}),
            ]
        )
        await app_main.media(socket)
        await asyncio.sleep(0.3)
        # Only the first start opened sessions, and both closed cleanly.
        assert len(srv.connections) == 2
        assert _open_server_sockets(srv) == 0
        assert all(c["terminated"] for c in srv.connections)
