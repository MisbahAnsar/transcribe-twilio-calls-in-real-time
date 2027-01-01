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
# Keep at most 30 seconds of audio while a session is down or catching up.
DOWN_BUFFER_MAX_BYTES = 30 * SAMPLE_RATE
# 30 seconds of 20 ms Twilio frames per track queue.
QUEUE_MAX_FRAMES = 1500
MULAW_SILENCE = 0xFF
TERMINATION_TIMEOUT_SECONDS = 10.0
BEGIN_TIMEOUT_SECONDS = 10.0
STARTUP_MAX_ATTEMPTS = 3
STARTUP_BACKOFF_START_SECONDS = 0.5
FINAL_RECONNECT_TIMEOUT_SECONDS = 5.0
BACKOFF_START_SECONDS = 0.5
BACKOFF_CAP_SECONDS = 8.0
# Catch-up after reconnect stays under AssemblyAI's ~1.25x real-time throttle.
CATCH_UP_SLEEP_SECONDS = 0.08


class AuthenticationError(RuntimeError):
    """Raised when AssemblyAI rejects the API key or account credentials."""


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


def build_streaming_url(speech_model: str, ws_base: str = ASSEMBLYAI_WS_BASE) -> str:
    query = urlencode(
        {
            "speech_model": speech_model,
            "encoding": ENCODING,
            "sample_rate": SAMPLE_RATE,
        }
    )
    return f"{ws_base}?{query}"


def is_credential_error(close_code: int | None, error_text: str) -> bool:
    """Return True when retrying with the same key cannot succeed.

    AssemblyAI uses close code 1008 for both rate limits ("Too many concurrent
    sessions") and credential or account failures. Only the rate-limit message
    is retryable.
    """
    text = (error_text or "").lower()
    if close_code in (401, 403):
        return True
    if close_code == 1008:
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

    def __init__(
        self,
        track: str,
        api_key: str,
        speech_model: str,
        *,
        ws_base: str = ASSEMBLYAI_WS_BASE,
        startup_max_attempts: int = STARTUP_MAX_ATTEMPTS,
        startup_backoff_start: float = STARTUP_BACKOFF_START_SECONDS,
        backoff_start: float = BACKOFF_START_SECONDS,
        backoff_cap: float = BACKOFF_CAP_SECONDS,
        begin_timeout: float = BEGIN_TIMEOUT_SECONDS,
        termination_timeout: float = TERMINATION_TIMEOUT_SECONDS,
        final_reconnect_timeout: float = FINAL_RECONNECT_TIMEOUT_SECONDS,
        catch_up_sleep: float = CATCH_UP_SLEEP_SECONDS,
        down_buffer_max_bytes: int = DOWN_BUFFER_MAX_BYTES,
        queue_max_frames: int = QUEUE_MAX_FRAMES,
    ) -> None:
        self.track = track
        self.api_key = api_key
        self.speech_model = speech_model
        self.url = build_streaming_url(speech_model, ws_base=ws_base)
        self.startup_max_attempts = max(1, startup_max_attempts)
        self.startup_backoff_start = startup_backoff_start
        self.backoff_start = backoff_start
        self.backoff_cap = backoff_cap
        self.begin_timeout = begin_timeout
        self.termination_timeout = termination_timeout
        self.final_reconnect_timeout = final_reconnect_timeout
        self.catch_up_sleep = catch_up_sleep
        self.down_buffer_max_bytes = down_buffer_max_bytes

        self.ws: Any = None
        self.session_id: str | None = None
        self.last_error_text = ""
        self.last_close_code: int | None = None
        self.dropped_bytes = 0

        self._queue: asyncio.Queue[bytes] = asyncio.Queue(maxsize=queue_max_frames)
        self._live_buffer = bytearray()
        self._down_buffer = bytearray()
        self._ready = False
        self._closing = False
        self._fatal = False
        self._closing_event = asyncio.Event()
        self._ready_event = asyncio.Event()
        self._reader_task: asyncio.Task[None] | None = None
        self._sender_task: asyncio.Task[None] | None = None
        self._reconnect_task: asyncio.Task[None] | None = None
        self._begin_event = asyncio.Event()
        self._termination_event = asyncio.Event()
        self._last_drop_log_bytes = 0

    async def start(self) -> None:
        """Connect to AssemblyAI, retrying transient errors and failing fast on auth errors."""
        delay = self.startup_backoff_start
        last_exc: Exception | None = None

        for attempt in range(1, self.startup_max_attempts + 1):
            try:
                await self._connect()
                await self._wait_for_begin(timeout=self.begin_timeout)
            except AuthenticationError:
                await self._close_socket()
                raise
            except InvalidStatus as exc:
                status = exc.response.status_code
                await self._close_socket()
                if status in (401, 403):
                    self._fatal = True
                    raise AuthenticationError(
                        f"{self.track} AssemblyAI authentication failed (HTTP {status}): "
                        "check ASSEMBLYAI_API_KEY"
                    ) from exc
                last_exc = exc
                print(
                    f"{track_label(self.track)} startup attempt {attempt}/"
                    f"{self.startup_max_attempts} failed with HTTP {status}"
                )
            except TimeoutError as exc:
                await self._close_socket()
                last_exc = exc
                print(
                    f"{track_label(self.track)} startup attempt {attempt}/"
                    f"{self.startup_max_attempts} timed out waiting for Begin"
                )
            except Exception as exc:
                await self._close_socket()
                last_exc = exc
                print(
                    f"{track_label(self.track)} startup attempt {attempt}/"
                    f"{self.startup_max_attempts} failed: {exc}"
                )
            else:
                if self._fatal or is_credential_error(
                    self.last_close_code, self.last_error_text
                ):
                    self._fatal = True
                    await self._close_socket()
                    raise AuthenticationError(
                        f"{self.track} AssemblyAI authentication failed: "
                        f"{self.last_error_text or f'close code {self.last_close_code}'}"
                    )
                if self._begin_event.is_set():
                    self._ready_event.set()
                    self._reader_task = asyncio.create_task(
                        self._reader(), name=f"assemblyai-reader-{self.track}"
                    )
                    self._sender_task = asyncio.create_task(
                        self._sender(), name=f"assemblyai-sender-{self.track}"
                    )
                    return
                await self._close_socket()
                last_exc = RuntimeError(
                    f"closed before Begin (code={self.last_close_code}, "
                    f"error={self.last_error_text or 'none'})"
                )
                print(
                    f"{track_label(self.track)} startup attempt {attempt}/"
                    f"{self.startup_max_attempts} closed before Begin "
                    f"(code={self.last_close_code})"
                )

            if attempt < self.startup_max_attempts:
                print(f"{track_label(self.track)} retrying startup in {delay:.1f}s")
                await asyncio.sleep(delay)
                delay = min(delay * 2, self.backoff_cap)

        raise RuntimeError(
            f"{self.track} AssemblyAI session failed to start after "
            f"{self.startup_max_attempts} attempts: {last_exc}"
        ) from last_exc

    def enqueue_audio(self, audio: bytes) -> None:
        """Non-blocking enqueue so the Twilio read loop never stalls on one track."""
        if not audio or self._closing or self._fatal:
            return
        try:
            self._queue.put_nowait(audio)
        except asyncio.QueueFull:
            try:
                dropped = self._queue.get_nowait()
                self._record_dropped_bytes(len(dropped), source="queue")
            except asyncio.QueueEmpty:
                pass
            try:
                self._queue.put_nowait(audio)
            except asyncio.QueueFull:
                self._record_dropped_bytes(len(audio), source="queue")

    async def send_audio(self, audio: bytes) -> None:
        """Compatibility wrapper around enqueue_audio."""
        self.enqueue_audio(audio)

    async def flush_and_terminate(self) -> None:
        """Flush buffered audio (with one final reconnect if down), then Terminate."""
        self._closing = True
        self._closing_event.set()
        self._ready_event.set()

        # Stop the sender task first so only this method touches buffers and ws.send().
        if self._sender_task and not self._sender_task.done():
            try:
                await asyncio.wait_for(self._sender_task, timeout=2.0)
            except (TimeoutError, asyncio.CancelledError):
                self._sender_task.cancel()
                try:
                    await self._sender_task
                except asyncio.CancelledError:
                    pass

        # Drain any frames left in the queue into the buffer.
        while not self._queue.empty():
            try:
                item = self._queue.get_nowait()
            except asyncio.QueueEmpty:
                break
            if self._ready and self.ws is not None:
                self._live_buffer.extend(item)
            else:
                self._append_down_buffer(item)

        # Wait briefly for any in-flight reconnect inside _reader to exit.
        reconnect_task = self._reconnect_task
        if (
            reconnect_task is not None
            and reconnect_task is not asyncio.current_task()
            and not reconnect_task.done()
        ):
            try:
                await asyncio.wait_for(asyncio.shield(reconnect_task), timeout=2.0)
            except (TimeoutError, asyncio.CancelledError):
                pass

        pending_bytes = len(self._down_buffer) + len(self._live_buffer)

        if self._ready and self.ws is not None:
            if self._down_buffer:
                self._live_buffer.extend(self._down_buffer)
                self._down_buffer.clear()
            await self._flush_all_buffered_audio()
            await self._terminate_open_session(read_until_termination=False)
        elif pending_bytes > 0 and not self._fatal:
            # Make one bounded final reconnect attempt so buffered audio is not lost.
            await self._cancel_reader_task()
            if self._ready and self.ws is not None:
                # The background reconnect finished while it was being stopped.
                if self._down_buffer:
                    self._live_buffer[0:0] = self._down_buffer
                    self._down_buffer.clear()
                await self._flush_all_buffered_audio()
                await self._terminate_open_session(read_until_termination=False)
            else:
                # Close a reconnect socket that opened but never received Begin,
                # so it is not left open when the final reconnect replaces it.
                await self._close_socket()
                await self._final_reconnect_and_flush()
        elif pending_bytes > 0:
            print(
                f"{track_label(self.track)} session failed; lost {pending_bytes} bytes "
                f"({pending_bytes / BYTES_PER_MS:.0f} ms) of buffered audio"
            )
            self._down_buffer.clear()
            self._live_buffer.clear()
        elif self.ws is not None:
            await self._terminate_open_session(read_until_termination=False)

        if self.dropped_bytes > 0:
            print(
                f"{track_label(self.track)} total audio dropped due to buffer cap: "
                f"{self.dropped_bytes} bytes ({self.dropped_bytes / BYTES_PER_MS:.0f} ms)"
            )

        await self._cancel_reader_task()
        await self._close_socket()

    async def force_abort(self) -> None:
        """Immediately cancel background tasks and close the socket on timeout/error."""
        self._closing = True
        self._closing_event.set()
        self._ready_event.set()
        for task in (self._sender_task, self._reader_task):
            if task and not task.done():
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
        await self._close_socket()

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

    async def _wait_for_sender_event(
        self, *events: asyncio.Future[Any] | asyncio.Event
    ) -> tuple[set[asyncio.Task[Any]], list[asyncio.Task[Any]]]:
        """Wait until the queue or one of the events is ready.

        Returns the completed tasks and the waiter tasks in the same order as
        the arguments: the queue getter first, then each event. If the sender
        is cancelled while waiting (forced abort), every waiter task is
        cancelled and awaited here so none is left pending.
        """
        waiters: list[asyncio.Task[Any]] = [asyncio.create_task(self._queue.get())]
        waiters.extend(asyncio.create_task(event.wait()) for event in events)
        try:
            done, _ = await asyncio.wait(
                waiters, return_when=asyncio.FIRST_COMPLETED
            )
        finally:
            unfinished = [task for task in waiters if not task.done()]
            for task in unfinished:
                task.cancel()
            if unfinished:
                await asyncio.gather(*unfinished, return_exceptions=True)
        return done, waiters

    async def _sender(self) -> None:
        """Drain this track's queue independently without blocking other tracks."""
        while not self._closing and not self._fatal:
            if self._ready and self.ws is not None and self._down_buffer:
                await self._drain_down_buffer()
                continue

            if not self._ready or self.ws is None:
                done, (get_task, ready_task, close_task) = (
                    await self._wait_for_sender_event(
                        self._ready_event, self._closing_event
                    )
                )

                if close_task in done:
                    if get_task in done and not get_task.cancelled():
                        self._append_down_buffer(get_task.result())
                    return
                if get_task in done and not get_task.cancelled():
                    self._append_down_buffer(get_task.result())
                # Drain any other queued frames immediately into the down buffer.
                while not self._queue.empty() and (not self._ready or self.ws is None):
                    try:
                        self._append_down_buffer(self._queue.get_nowait())
                    except asyncio.QueueEmpty:
                        break
                continue

            # Connected and no down buffer remaining: wait for next frame or close.
            done, (get_task, close_task) = await self._wait_for_sender_event(
                self._closing_event
            )

            if close_task in done:
                if get_task in done and not get_task.cancelled():
                    self._live_buffer.extend(get_task.result())
                return

            if get_task in done and not get_task.cancelled():
                audio = get_task.result()
                if not self._ready or self.ws is None:
                    self._append_down_buffer(audio)
                else:
                    self._live_buffer.extend(audio)
                    await self._send_ready_chunks()

    async def _final_reconnect_and_flush(self) -> None:
        """Attempt one bounded reconnect on hangup to flush buffered audio."""
        pending = len(self._down_buffer) + len(self._live_buffer)
        print(
            f"{track_label(self.track)} hangup during outage with {pending} buffered bytes "
            f"({pending / BYTES_PER_MS:.0f} ms); attempting one final reconnect"
        )
        try:
            await asyncio.wait_for(
                self._connect_and_wait_for_begin(),
                timeout=self.final_reconnect_timeout,
            )
        except Exception as exc:
            lost = len(self._down_buffer) + len(self._live_buffer)
            print(
                f"{track_label(self.track)} final reconnect failed ({exc}); "
                f"lost {lost} bytes ({lost / BYTES_PER_MS:.0f} ms) of buffered audio"
            )
            self._down_buffer.clear()
            self._live_buffer.clear()
            await self._close_socket()
            return

        if not self._begin_event.is_set() or self.ws is None:
            lost = len(self._down_buffer) + len(self._live_buffer)
            print(
                f"{track_label(self.track)} final reconnect did not receive Begin; "
                f"lost {lost} bytes ({lost / BYTES_PER_MS:.0f} ms) of buffered audio"
            )
            self._down_buffer.clear()
            self._live_buffer.clear()
            await self._close_socket()
            return

        print(
            f"{track_label(self.track)} final reconnect succeeded; flushing "
            f"{pending} buffered bytes"
        )
        self._live_buffer[0:0] = self._down_buffer
        self._down_buffer.clear()
        await self._flush_all_buffered_audio()

        remaining_lost = len(self._down_buffer) + len(self._live_buffer)
        if remaining_lost > 0:
            print(
                f"{track_label(self.track)} connection closed during final flush; "
                f"lost {remaining_lost} bytes ({remaining_lost / BYTES_PER_MS:.0f} ms) "
                "of buffered audio"
            )
            self._down_buffer.clear()
            self._live_buffer.clear()

        await self._terminate_open_session(read_until_termination=True)

    async def _connect_and_wait_for_begin(self) -> None:
        await self._connect()
        await self._wait_for_begin(timeout=self.final_reconnect_timeout)

    async def _cancel_reader_task(self) -> None:
        if self._reader_task and not self._reader_task.done():
            try:
                await asyncio.wait_for(self._reader_task, timeout=2.0)
            except (TimeoutError, asyncio.CancelledError):
                self._reader_task.cancel()
                try:
                    await self._reader_task
                except asyncio.CancelledError:
                    pass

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
        self._ready_event.clear()

    async def _reader(self) -> None:
        while not self._fatal:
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
                self._ready_event.clear()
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
            self._ready_event.clear()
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
            self._ready_event.set()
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
            if isinstance(error_code, int):
                self.last_close_code = error_code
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
        delay = self.backoff_start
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
                    await self._close_socket()
                    return
                try:
                    await self._wait_for_begin(timeout=self.begin_timeout)
                except TimeoutError:
                    print(
                        f"{track_label(self.track)} reconnect timed out waiting for Begin"
                    )
                    await self._close_socket()
                    if self._closing:
                        return
                    delay = min(delay * 2, self.backoff_cap)
                    continue

                if self._fatal or is_credential_error(
                    self.last_close_code, self.last_error_text
                ):
                    self._fatal = True
                    await self._close_socket()
                    return

                if not self._begin_event.is_set():
                    print(
                        f"{track_label(self.track)} reconnect closed before Begin"
                    )
                    await self._close_socket()
                    if self._closing:
                        return
                    delay = min(delay * 2, self.backoff_cap)
                    continue

                if self._closing:
                    # Leave the fresh socket open so flush_and_terminate can flush and Terminate.
                    return

                print(f"{track_label(self.track)} reconnected")
                self._ready_event.set()
                return
            except InvalidStatus:
                if self._fatal:
                    return
                delay = min(delay * 2, self.backoff_cap)
            except Exception as exc:
                print(f"{track_label(self.track)} reconnect failed: {exc}")
                delay = min(delay * 2, self.backoff_cap)

    async def _wait_for_begin(self, *, timeout: float) -> None:
        """Read messages until Begin arrives."""
        ws = self.ws
        if ws is None:
            raise TimeoutError
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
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
            self._ready_event.clear()
            self.ws = None

    async def _drain_down_buffer(self) -> None:
        if not self._down_buffer or self.ws is None:
            return
        buffered = len(self._down_buffer)
        print(
            f"{track_label(self.track)} sending {buffered} "
            "buffered bytes after reconnect"
        )
        self._live_buffer[0:0] = self._down_buffer
        self._down_buffer.clear()

        while (
            len(self._live_buffer) >= TARGET_CHUNK_BYTES
            and self.ws is not None
            and self._ready
            and not self._closing
        ):
            chunk = bytes(self._live_buffer[:TARGET_CHUNK_BYTES])
            del self._live_buffer[:TARGET_CHUNK_BYTES]
            try:
                await self.ws.send(chunk)
            except ConnectionClosed:
                self._live_buffer[0:0] = chunk
                self._append_down_buffer(bytes(self._live_buffer))
                self._live_buffer.clear()
                self._ready = False
                self._ready_event.clear()
                return
            if self.catch_up_sleep > 0:
                await asyncio.sleep(self.catch_up_sleep)

    async def _send_ready_chunks(self) -> None:
        if self.ws is None:
            return
        while len(self._live_buffer) >= TARGET_CHUNK_BYTES and self.ws is not None:
            chunk = bytes(self._live_buffer[:TARGET_CHUNK_BYTES])
            del self._live_buffer[:TARGET_CHUNK_BYTES]
            try:
                await self.ws.send(chunk)
            except ConnectionClosed:
                self._live_buffer[0:0] = chunk
                self._append_down_buffer(bytes(self._live_buffer))
                self._live_buffer.clear()
                self._ready = False
                self._ready_event.clear()
                return

    async def _flush_all_buffered_audio(self) -> None:
        if self.ws is None or not self._live_buffer:
            return
        paced = len(self._live_buffer) > TARGET_CHUNK_BYTES * 2
        while len(self._live_buffer) >= TARGET_CHUNK_BYTES and self.ws is not None:
            chunk = bytes(self._live_buffer[:TARGET_CHUNK_BYTES])
            del self._live_buffer[:TARGET_CHUNK_BYTES]
            try:
                await self.ws.send(chunk)
            except ConnectionClosed:
                self._live_buffer[0:0] = chunk
                self._ready = False
                return
            if paced and self.catch_up_sleep > 0:
                await asyncio.sleep(self.catch_up_sleep)
        await self._flush_remainder()

    async def _flush_remainder(self) -> None:
        if not self._live_buffer or self.ws is None:
            return
        remainder = bytes(self._live_buffer)
        self._live_buffer.clear()
        if len(remainder) < MIN_CHUNK_BYTES:
            remainder = remainder + bytes(
                [MULAW_SILENCE] * (MIN_CHUNK_BYTES - len(remainder))
            )
        offset = 0
        while offset < len(remainder):
            end = min(offset + MAX_CHUNK_BYTES, len(remainder))
            piece = remainder[offset:end]
            if len(piece) < MIN_CHUNK_BYTES:
                piece = piece + bytes([MULAW_SILENCE] * (MIN_CHUNK_BYTES - len(piece)))
            try:
                await self.ws.send(piece)
            except ConnectionClosed:
                self._live_buffer[0:0] = remainder[offset:]
                self._ready = False
                return
            offset = end

    def _append_down_buffer(self, audio: bytes) -> None:
        self._down_buffer.extend(audio)
        overflow = len(self._down_buffer) - self.down_buffer_max_bytes
        if overflow > 0:
            del self._down_buffer[:overflow]
            self._record_dropped_bytes(overflow, source="buffer")

    def _record_dropped_bytes(self, count: int, *, source: str) -> None:
        self.dropped_bytes += count
        # Log the first drop and then once per second of dropped audio (8000 bytes).
        if (
            self._last_drop_log_bytes == 0
            or self.dropped_bytes - self._last_drop_log_bytes >= SAMPLE_RATE
        ):
            self._last_drop_log_bytes = self.dropped_bytes
            print(
                f"{track_label(self.track)} {source} full; dropped oldest audio "
                f"(total dropped={self.dropped_bytes} bytes, "
                f"{self.dropped_bytes / BYTES_PER_MS:.0f} ms)"
            )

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
            deadline = loop.time() + self.termination_timeout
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
                    timeout=self.termination_timeout,
                )
            except TimeoutError:
                print(f"{track_label(self.track)} timed out waiting for Termination")

        await self._close_socket()

    async def _close_socket(self) -> None:
        ws = self.ws
        self.ws = None
        self._ready = False
        self._ready_event.clear()
        if ws is not None:
            try:
                await ws.close()
            except Exception:
                pass


def speech_model_from_env() -> str:
    return os.getenv("ASSEMBLYAI_SPEECH_MODEL", DEFAULT_SPEECH_MODEL).strip() or (
        DEFAULT_SPEECH_MODEL
    )
