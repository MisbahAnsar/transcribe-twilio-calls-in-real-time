"""One AssemblyAI streaming session for a single Twilio media track."""

from __future__ import annotations

import asyncio
import json
import os
from typing import Any
from urllib.parse import urlencode

import websockets
from websockets.exceptions import ConnectionClosed, InvalidStatus

ASSEMBLYAI_WS_BASE = "wss://streaming.assemblyai.com/v3/ws"
DEFAULT_SPEECH_MODEL = "assemblyai-stt-3-7-realtime"
ENCODING = "pcm_mulaw"
SAMPLE_RATE = 8000

# 8 kHz mu-law is 8 bytes per millisecond.
BYTES_PER_MS = SAMPLE_RATE // 1000
MIN_CHUNK_BYTES = 20 * BYTES_PER_MS
TARGET_CHUNK_BYTES = 100 * BYTES_PER_MS
MAX_CHUNK_BYTES = 1000 * BYTES_PER_MS
# Keep at most 30 seconds of audio while a session is down.
DOWN_BUFFER_MAX_BYTES = 30 * SAMPLE_RATE
MULAW_SILENCE = 0xFF
TERMINATION_TIMEOUT_SECONDS = 10
BEGIN_TIMEOUT_SECONDS = 10
BACKOFF_START_SECONDS = 0.5
BACKOFF_CAP_SECONDS = 8.0
# Catch-up after reconnect stays under AssemblyAI's ~1.25x real-time throttle.
CATCH_UP_SLEEP_SECONDS = 0.08


def track_label(track: str) -> str:
    return f"[{track:<8}]"


def _close_details(exc: ConnectionClosed) -> tuple[int, str]:
    """Return the close code and reason without the deprecated .code and .reason.

    Matches the behavior of those attributes: the received close frame when
    there is one, otherwise 1006 (abnormal closure) and an empty reason.
    """
    if exc.rcvd is None:
        return 1006, ""
    return int(exc.rcvd.code), exc.rcvd.reason


def build_streaming_url(speech_model: str) -> str:
    query = urlencode(
        {
            "speech_model": speech_model,
            "encoding": ENCODING,
            "sample_rate": SAMPLE_RATE,
        }
    )
    return f"{ASSEMBLYAI_WS_BASE}?{query}"


def is_credential_error(close_code: int | None, error_text: str) -> bool:
    """Return True when retrying with the same key cannot succeed."""
    text = (error_text or "").lower()
    if close_code == 1008:
        if not text:
            return False
        return "too many concurrent sessions" not in text
    credential_markers = (
        "invalid api key",
        "missing authorization",
        "insufficient funds",
        "api key is disabled",
        "signature has expired",
        "no metronome account",
        "unauthorized",
    )
    return any(marker in text for marker in credential_markers)


class AssemblyAISession:
    """Connect, send mu-law audio, print transcripts, terminate, and reconnect."""

    def __init__(self, track: str, api_key: str, speech_model: str) -> None:
        self.track = track
        self.api_key = api_key
        self.speech_model = speech_model
        self.url = build_streaming_url(speech_model)
        self.ws: Any = None
        self.session_id: str | None = None
        self.last_error_text = ""
        self.last_close_code: int | None = None

        self._live_buffer = bytearray()
        self._down_buffer = bytearray()
        self._send_lock = asyncio.Lock()
        self._ready = False
        self._closing = False
        self._fatal = False
        self._closing_event = asyncio.Event()
        self._reader_task: asyncio.Task[None] | None = None
        self._reconnect_task: asyncio.Task[None] | None = None
        self._begin_event = asyncio.Event()
        self._termination_event = asyncio.Event()

    async def start(self) -> None:
        await self._connect()
        self._reader_task = asyncio.create_task(
            self._reader(), name=f"assemblyai-reader-{self.track}"
        )
        try:
            await asyncio.wait_for(self._begin_event.wait(), timeout=BEGIN_TIMEOUT_SECONDS)
        except TimeoutError:
            print(
                f"{track_label(self.track)} timed out waiting for Begin; "
                "continuing with audio send"
            )
            self._ready = True
        if self._fatal:
            raise RuntimeError(
                f"{self.track} AssemblyAI session failed: "
                f"{self.last_error_text or 'credential or account error'}"
            )

    async def send_audio(self, audio: bytes) -> None:
        if not audio or self._closing or self._fatal:
            return
        async with self._send_lock:
            if self._closing or self._fatal:
                return
            if not self._ready or self.ws is None:
                self._append_down_buffer(audio)
                return
            self._live_buffer.extend(audio)
            await self._send_ready_chunks_unlocked()

    async def flush_and_terminate(self) -> None:
        self._closing = True
        self._closing_event.set()
        reconnect_task = self._reconnect_task
        if (
            reconnect_task is not None
            and reconnect_task is not asyncio.current_task()
            and not reconnect_task.done()
        ):
            try:
                await reconnect_task
            except asyncio.CancelledError:
                pass

        async with self._send_lock:
            if self._down_buffer and self._ready and self.ws is not None:
                self._live_buffer.extend(self._down_buffer)
                self._down_buffer.clear()
            await self._flush_remainder_unlocked()

        await self._terminate_open_session(read_until_termination=False)
        if self._reader_task and not self._reader_task.done():
            try:
                await asyncio.wait_for(self._reader_task, timeout=2)
            except (TimeoutError, asyncio.CancelledError):
                self._reader_task.cancel()

    async def force_close(self) -> None:
        """Close the AssemblyAI socket without Terminate so reconnect can be tested."""
        print(f"{track_label(self.track)} debug: force-closing AssemblyAI session")
        ws = self.ws
        if ws is None:
            print(f"{track_label(self.track)} debug: no open AssemblyAI session")
            return
        await ws.close()
        print(
            f"{track_label(self.track)} debug: force-closed AssemblyAI session "
            f"close code={ws.close_code}"
        )

    async def _connect(self) -> None:
        self._begin_event = asyncio.Event()
        self._termination_event = asyncio.Event()
        self.last_error_text = ""
        self.last_close_code = None
        try:
            self.ws = await websockets.connect(
                self.url,
                additional_headers={"Authorization": self.api_key},
            )
        except InvalidStatus as exc:
            status = exc.response.status_code
            self.last_error_text = f"HTTP {status} during WebSocket handshake"
            self.last_close_code = status
            print(
                f"{track_label(self.track)} AssemblyAI handshake failed: "
                f"{self.last_error_text}"
            )
            if status in (401, 403):
                self._fatal = True
            raise
        self._ready = False

    async def _reader(self) -> None:
        while not self._closing and not self._fatal:
            try:
                await self._read_until_closed()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                print(f"{track_label(self.track)} reader error: {exc}")

            if self._closing or self._fatal:
                return

            close_code = self.last_close_code
            error_text = self.last_error_text
            print(
                f"{track_label(self.track)} AssemblyAI session dropped: "
                f"close code={close_code} error={error_text or '(none)'}"
            )

            if is_credential_error(close_code, error_text):
                print(
                    f"{track_label(self.track)} credential or account error; "
                    "not reconnecting"
                )
                self._fatal = True
                self._ready = False
                return

            self._reconnect_task = asyncio.current_task()
            try:
                await self._reconnect_with_backoff()
            finally:
                self._reconnect_task = None

    async def _read_until_closed(self) -> None:
        ws = self.ws
        if ws is None:
            return
        try:
            async for message in ws:
                if isinstance(message, bytes):
                    continue
                self._handle_server_message(message)
        except ConnectionClosed as exc:
            close_code, close_reason = _close_details(exc)
            self.last_close_code = close_code
            if not self.last_error_text and close_reason:
                self.last_error_text = close_reason
        finally:
            self._ready = False
            if self.ws is ws:
                self.ws = None

    def _handle_server_message(self, raw: str) -> None:
        try:
            data = json.loads(raw)
        except json.JSONDecodeError:
            print(f"{track_label(self.track)} ignored non-JSON message")
            return

        msg_type = data.get("type")
        if msg_type == "Begin":
            self.session_id = data.get("id")
            configuration = data.get("configuration") or {}
            model = configuration.get("model")
            print(
                f"{track_label(self.track)} session Begin id={self.session_id}, "
                f"model={model}"
            )
            if model != self.speech_model:
                print(
                    f"{track_label(self.track)} warning: requested "
                    f"speech_model={self.speech_model} but Begin reported model={model}"
                )
            self._ready = True
            self._begin_event.set()
            return

        if msg_type == "Turn":
            transcript = data.get("transcript") or ""
            if not transcript:
                return
            if data.get("end_of_turn"):
                print(f"{track_label(self.track)} {transcript}")
            else:
                print(f"{track_label(self.track)} (partial) {transcript}")
            return

        if msg_type == "Error":
            self.last_error_text = str(data.get("error") or "")
            error_code = data.get("error_code")
            print(
                f"{track_label(self.track)} AssemblyAI Error "
                f"error_code={error_code} error={self.last_error_text}"
            )
            return

        if msg_type == "Termination":
            audio_seconds = data.get("audio_duration_seconds")
            print(
                f"{track_label(self.track)} session Termination: {audio_seconds}s audio"
            )
            self._termination_event.set()

    async def _reconnect_with_backoff(self) -> None:
        delay = BACKOFF_START_SECONDS
        attempt = 0
        while not self._closing and not self._fatal:
            attempt += 1
            print(
                f"{track_label(self.track)} reconnecting in {delay:.1f}s "
                f"(attempt {attempt})"
            )
            try:
                await asyncio.wait_for(self._closing_event.wait(), timeout=delay)
                return
            except TimeoutError:
                pass
            if self._closing:
                return
            try:
                await self._connect()
                if self._closing:
                    await self._terminate_open_session(read_until_termination=True)
                    return
                try:
                    await self._wait_for_begin()
                except TimeoutError:
                    print(
                        f"{track_label(self.track)} reconnect timed out waiting for Begin"
                    )
                    if self._closing:
                        await self._terminate_open_session(read_until_termination=True)
                        return
                    await self._close_socket()
                    delay = min(delay * 2, BACKOFF_CAP_SECONDS)
                    continue

                if self._closing:
                    await self._terminate_open_session(read_until_termination=True)
                    return

                if self._fatal or is_credential_error(
                    self.last_close_code, self.last_error_text
                ):
                    self._fatal = True
                    return

                if not self._begin_event.is_set():
                    print(
                        f"{track_label(self.track)} reconnect closed before Begin"
                    )
                    await self._close_socket()
                    delay = min(delay * 2, BACKOFF_CAP_SECONDS)
                    continue

                await self._drain_down_buffer()
                print(f"{track_label(self.track)} reconnected")
                if self._closing:
                    await self._terminate_open_session(read_until_termination=True)
                return
            except InvalidStatus:
                if self._fatal:
                    return
                delay = min(delay * 2, BACKOFF_CAP_SECONDS)
            except Exception as exc:
                print(f"{track_label(self.track)} reconnect failed: {exc}")
                delay = min(delay * 2, BACKOFF_CAP_SECONDS)

    async def _wait_for_begin(self) -> None:
        """Read messages until Begin arrives during reconnect."""
        ws = self.ws
        if ws is None:
            raise TimeoutError
        loop = asyncio.get_running_loop()
        deadline = loop.time() + BEGIN_TIMEOUT_SECONDS
        try:
            while not self._begin_event.is_set() and not self._fatal:
                remaining = deadline - loop.time()
                if remaining <= 0:
                    raise TimeoutError
                raw = await asyncio.wait_for(ws.recv(), timeout=remaining)
                if isinstance(raw, bytes):
                    continue
                self._handle_server_message(raw)
        except ConnectionClosed as exc:
            close_code, close_reason = _close_details(exc)
            self.last_close_code = close_code
            if not self.last_error_text and close_reason:
                self.last_error_text = close_reason
            self._ready = False
            self.ws = None

    async def _drain_down_buffer(self) -> None:
        async with self._send_lock:
            if self._down_buffer:
                print(
                    f"{track_label(self.track)} sending {len(self._down_buffer)} "
                    "buffered bytes after reconnect"
                )
                self._live_buffer.extend(self._down_buffer)
                self._down_buffer.clear()
            self._ready = True
            while len(self._live_buffer) >= TARGET_CHUNK_BYTES and self.ws is not None:
                chunk = bytes(self._live_buffer[:TARGET_CHUNK_BYTES])
                del self._live_buffer[:TARGET_CHUNK_BYTES]
                await self.ws.send(chunk)
                await asyncio.sleep(CATCH_UP_SLEEP_SECONDS)
            await self._send_ready_chunks_unlocked()

    async def _send_ready_chunks_unlocked(self) -> None:
        if self.ws is None:
            return
        while len(self._live_buffer) >= TARGET_CHUNK_BYTES:
            chunk = bytes(self._live_buffer[:TARGET_CHUNK_BYTES])
            del self._live_buffer[:TARGET_CHUNK_BYTES]
            try:
                await self.ws.send(chunk)
            except ConnectionClosed:
                # Put the unsent chunk back so reconnect can forward it.
                self._live_buffer[0:0] = chunk
                self._append_down_buffer(bytes(self._live_buffer))
                self._live_buffer.clear()
                self._ready = False
                return

    async def _flush_remainder_unlocked(self) -> None:
        if not self._live_buffer:
            return
        remainder = bytes(self._live_buffer)
        self._live_buffer.clear()
        if len(remainder) < MIN_CHUNK_BYTES:
            remainder = remainder + bytes(
                [MULAW_SILENCE] * (MIN_CHUNK_BYTES - len(remainder))
            )
        if self.ws is None:
            return
        # Split if padding somehow exceeded the max, which it cannot for a remainder.
        offset = 0
        while offset < len(remainder):
            end = min(offset + MAX_CHUNK_BYTES, len(remainder))
            piece = remainder[offset:end]
            if len(piece) < MIN_CHUNK_BYTES:
                piece = piece + bytes([MULAW_SILENCE] * (MIN_CHUNK_BYTES - len(piece)))
            try:
                await self.ws.send(piece)
            except ConnectionClosed:
                return
            offset = end

    def _append_down_buffer(self, audio: bytes) -> None:
        self._down_buffer.extend(audio)
        overflow = len(self._down_buffer) - DOWN_BUFFER_MAX_BYTES
        if overflow > 0:
            del self._down_buffer[:overflow]

    async def _terminate_open_session(self, *, read_until_termination: bool) -> None:
        ws = self.ws
        if ws is None:
            return
        try:
            await ws.send(json.dumps({"type": "Terminate"}))
            print(f"{track_label(self.track)} sent Terminate")
        except ConnectionClosed as exc:
            close_code, close_reason = _close_details(exc)
            print(
                f"{track_label(self.track)} could not send Terminate: "
                f"close code={close_code} reason={close_reason}"
            )
            await self._close_socket()
            return

        if read_until_termination:
            loop = asyncio.get_running_loop()
            deadline = loop.time() + TERMINATION_TIMEOUT_SECONDS
            try:
                while not self._termination_event.is_set():
                    remaining = deadline - loop.time()
                    if remaining <= 0:
                        raise TimeoutError
                    raw = await asyncio.wait_for(ws.recv(), timeout=remaining)
                    if isinstance(raw, bytes):
                        continue
                    self._handle_server_message(raw)
            except TimeoutError:
                print(f"{track_label(self.track)} timed out waiting for Termination")
            except ConnectionClosed as exc:
                close_code, close_reason = _close_details(exc)
                self.last_close_code = close_code
                if not self.last_error_text and close_reason:
                    self.last_error_text = close_reason
        else:
            try:
                await asyncio.wait_for(
                    self._termination_event.wait(),
                    timeout=TERMINATION_TIMEOUT_SECONDS,
                )
            except TimeoutError:
                print(f"{track_label(self.track)} timed out waiting for Termination")

        await self._close_socket()

    async def _close_socket(self) -> None:
        ws = self.ws
        self.ws = None
        self._ready = False
        if ws is not None:
            try:
                await ws.close()
            except Exception:
                pass


def speech_model_from_env() -> str:
    return os.getenv("ASSEMBLYAI_SPEECH_MODEL", DEFAULT_SPEECH_MODEL).strip() or (
        DEFAULT_SPEECH_MODEL
    )
