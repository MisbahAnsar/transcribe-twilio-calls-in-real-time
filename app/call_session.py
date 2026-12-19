"""Per-call state: two AssemblyAI sessions, one for each Twilio media track."""

from __future__ import annotations

import base64
from typing import Any

from app.assemblyai_session import AssemblyAISession, speech_model_from_env, track_label

VALID_TRACKS = ("inbound", "outbound")
# Log decoded payload sizes for the first few media messages of each track.
MEDIA_SIZE_LOG_LIMIT = 3


class CallSession:
    def __init__(self, api_key: str, speech_model: str | None = None) -> None:
        self.api_key = api_key
        self.speech_model = speech_model or speech_model_from_env()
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

        for track in expected:
            await self._ensure_session(track)

    async def on_media(self, media: dict[str, Any]) -> None:
        if self._closed:
            return
        track = media.get("track")
        payload = media.get("payload")
        if track not in VALID_TRACKS or not payload:
            return
        audio = base64.b64decode(payload)
        logged = self._media_size_logs.get(track, 0)
        if logged < MEDIA_SIZE_LOG_LIMIT:
            print(
                f"{track_label(track)} media payload decoded to {len(audio)} bytes "
                f"({len(audio) / 8:.1f} ms)"
            )
            self._media_size_logs[track] = logged + 1
        session = await self._ensure_session(track)
        await session.send_audio(audio)

    async def stop(self) -> None:
        if self._closed:
            return
        self._closed = True
        print(f"[call {self.call_sid}] stream stopped, terminating sessions")
        for session in list(self.sessions.values()):
            await session.flush_and_terminate()

    async def force_close_track(self, track: str) -> bool:
        session = self.sessions.get(track)
        if session is None:
            return False
        await session.force_close()
        return True

    async def _ensure_session(self, track: str) -> AssemblyAISession:
        session = self.sessions.get(track)
        if session is not None:
            return session
        session = AssemblyAISession(track, self.api_key, self.speech_model)
        self.sessions[track] = session
        await session.start()
        return session
