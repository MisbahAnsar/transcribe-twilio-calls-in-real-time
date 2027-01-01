"""Per-call state: two AssemblyAI sessions, one for each Twilio media track."""

from __future__ import annotations

import asyncio
import base64
from typing import Any, Callable

from app.assemblyai_session import (
    AssemblyAISession,
    AuthenticationError,
    speech_model_from_env,
    track_label,
)

VALID_TRACKS = ("inbound", "outbound")
# Log decoded payload sizes for the first few media messages of each track.
MEDIA_SIZE_LOG_LIMIT = 3
# Upper bound for closing one track. A hangup during an outage can spend up to
# about 4 s stopping tasks, 5 s on the final reconnect, about 24 s replaying a
# full 30 s buffer at 1.25x real time, and 10 s waiting for Termination.
SESSION_CLOSE_TIMEOUT_SECONDS = 60.0


class CallSession:
    def __init__(
        self,
        api_key: str,
        speech_model: str | None = None,
        *,
        session_factory: Callable[[str, str, str], AssemblyAISession] | None = None,
        close_timeout: float = SESSION_CLOSE_TIMEOUT_SECONDS,
    ) -> None:
        self.api_key = api_key
        self.speech_model = speech_model or speech_model_from_env()
        self._session_factory = session_factory or AssemblyAISession
        self.close_timeout = close_timeout
        self.call_sid = "unknown"
        self.stream_sid = "unknown"
        self.sessions: dict[str, AssemblyAISession] = {}
        self._media_size_logs: dict[str, int] = {track: 0 for track in VALID_TRACKS}
        self._closed = False

    async def start(self, start: dict[str, Any]) -> None:
        self.call_sid = start.get("callSid") or "unknown"
        self.stream_sid = start.get("streamSid") or "unknown"
        tracks = start.get("tracks") or list(VALID_TRACKS)
        expected = [track for track in tracks if track in VALID_TRACKS]
        if not expected:
            expected = list(VALID_TRACKS)
        print(f"[call {self.call_sid}] stream started, tracks={expected}")

        media_format = start.get("mediaFormat") or {}
        print(
            f"[call {self.call_sid}] mediaFormat encoding={media_format.get('encoding')} "
            f"sampleRate={media_format.get('sampleRate')} "
            f"channels={media_format.get('channels')}"
        )

        # Open all track sessions concurrently.
        for track in expected:
            if track not in self.sessions:
                self.sessions[track] = self._session_factory(
                    track, self.api_key, self.speech_model
                )

        results = await asyncio.gather(
            *(self.sessions[track].start() for track in expected),
            return_exceptions=True,
        )

        errors: list[BaseException] = [
            result for result in results if isinstance(result, BaseException)
        ]
        if errors:
            # Close any session that did open so it does not keep billing.
            await self.stop()
            for err in errors:
                if isinstance(err, AuthenticationError):
                    raise err
            raise errors[0]

    async def on_media(self, media: dict[str, Any]) -> None:
        if self._closed:
            return
        track = media.get("track")
        payload = media.get("payload")
        if track not in VALID_TRACKS or not payload:
            return
        try:
            audio = base64.b64decode(payload)
        except (ValueError, TypeError):
            print(f"{track_label(track)} ignored media payload that is not valid base64")
            return
        logged = self._media_size_logs.get(track, 0)
        if logged < MEDIA_SIZE_LOG_LIMIT:
            print(
                f"{track_label(track)} media payload decoded to {len(audio)} bytes "
                f"({len(audio) / 8:.1f} ms)"
            )
            self._media_size_logs[track] = logged + 1
        session = self.sessions.get(track)
        if session is None:
            return
        # Non-blocking enqueue: each track has its own queue and sender task.
        session.enqueue_audio(audio)

    async def stop(self) -> None:
        if self._closed:
            return
        self._closed = True
        print(f"[call {self.call_sid}] stream stopped, terminating sessions")
        await asyncio.gather(
            *(
                self._close_track(track, session)
                for track, session in list(self.sessions.items())
            ),
            return_exceptions=True,
        )

    async def _close_track(self, track: str, session: AssemblyAISession) -> None:
        try:
            await asyncio.wait_for(
                session.flush_and_terminate(),
                timeout=self.close_timeout,
            )
        except TimeoutError:
            print(
                f"{track_label(track)} timed out closing after "
                f"{self.close_timeout:.1f}s; forcing socket closed"
            )
            await session.force_abort()
        except Exception as exc:
            print(f"{track_label(track)} error while closing session: {exc}")
            await session.force_abort()

    async def force_close_track(self, track: str) -> bool:
        session = self.sessions.get(track)
        if session is None:
            return False
        await session.force_close()
        return True
