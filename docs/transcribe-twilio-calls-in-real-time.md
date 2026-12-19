---
title: "Transcribe Twilio calls in real time"
description: "Stream a live Twilio call with Media Streams to AssemblyAI's streaming API and get real-time transcripts for both sides of the call in Python."
---

# Transcribe Twilio calls in real time

To transcribe Twilio calls in real time, stream the call audio with Twilio Media Streams to AssemblyAI's streaming API, using the `assemblyai-stt-3-7-realtime` model with `pcm_mulaw` encoding at 8000 Hz. Open one AssemblyAI session for the `inbound` track and one for the `outbound` track so the two sides of the call stay separate. Print each `Turn` transcript as it arrives, then send `{"type": "Terminate"}` when the call ends.

- Model ID: `assemblyai-stt-3-7-realtime`
- Auth header: `Authorization: <YOUR_ASSEMBLYAI_API_KEY>` (raw key, no `Bearer` prefix)
- Endpoint: `wss://streaming.assemblyai.com/v3/ws`
- Connection URL: `wss://streaming.assemblyai.com/v3/ws?speech_model=assemblyai-stt-3-7-realtime&encoding=pcm_mulaw&sample_rate=8000`

Minimal working example:

```xml
<?xml version="1.0" encoding="UTF-8"?>
<Response>
  <Start>
    <Stream url="wss://YOUR-NGROK-DOMAIN/media" track="both_tracks" />
  </Start>
  <Pause length="600" />
</Response>
```

```python
import asyncio
import base64
import json
import os

import websockets
from dotenv import load_dotenv
from fastapi import FastAPI, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import Response

load_dotenv()
app = FastAPI()
API_KEY = os.environ["ASSEMBLYAI_API_KEY"]
ASSEMBLYAI_URL = (
    "wss://streaming.assemblyai.com/v3/ws"
    "?speech_model=assemblyai-stt-3-7-realtime"
    "&encoding=pcm_mulaw"
    "&sample_rate=8000"
)

@app.post("/voice")
async def voice(request: Request):
    host = request.headers["host"]
    twiml = f"""<?xml version="1.0" encoding="UTF-8"?>
<Response>
  <Start>
    <Stream url="wss://{host}/media" track="both_tracks" />
  </Start>
  <Pause length="600" />
</Response>"""
    return Response(content=twiml, media_type="application/xml")

@app.websocket("/media")
async def media(ws: WebSocket):
    await ws.accept()
    sessions, terminated = {}, {}
    buffers = {"inbound": bytearray(), "outbound": bytearray()}

    async def open_session(track):
        assembly = await websockets.connect(
            ASSEMBLYAI_URL,
            additional_headers={"Authorization": API_KEY},
        )
        sessions[track] = assembly
        terminated[track] = asyncio.Event()

        async def read_turns():
            async for raw in assembly:
                message = json.loads(raw)
                if message.get("type") == "Begin":
                    model = message.get("configuration", {}).get("model")
                    print(f"[{track}] Begin model={model}")
                elif message.get("type") == "Turn" and message.get("transcript"):
                    kind = "final" if message.get("end_of_turn") else "partial"
                    print(f"[{track}] ({kind}) {message['transcript']}")
                elif message.get("type") == "Termination":
                    terminated[track].set()

        asyncio.create_task(read_turns())

    async def close_sessions():
        for track, assembly in sessions.items():
            remainder = bytes(buffers[track])
            if 0 < len(remainder) < 160:
                remainder += bytes([0xFF] * (160 - len(remainder)))
            if remainder:
                await assembly.send(remainder)
            await assembly.send(json.dumps({"type": "Terminate"}))
            await terminated[track].wait()
            await assembly.close()

    try:
        while True:
            event = json.loads(await ws.receive_text())
            if event["event"] == "start":
                await open_session("inbound")
                await open_session("outbound")
            elif event["event"] == "media":
                track = event["media"]["track"]
                buffers[track].extend(base64.b64decode(event["media"]["payload"]))
                # 8 kHz mu-law: 800 bytes is 100 ms.
                if len(buffers[track]) >= 800:
                    await sessions[track].send(bytes(buffers[track][:800]))
                    del buffers[track][:800]
            elif event["event"] == "stop":
                await close_sessions()
                break
    except WebSocketDisconnect:
        await close_sessions()
```

The companion repo is a complete version of this relay, including reconnects and a clean wait for `Termination`. See [How do I run the companion repo?](#how-do-i-run-the-companion-repo).

## What do I need before I start?

- An AssemblyAI API key
- A Twilio phone number on an upgraded account (trial accounts block `<Stream>`)
- Python 3.11 or newer
- ngrok, or another public `https://` URL that can forward to your machine

Set `speech_model=assemblyai-stt-3-7-realtime` on the WebSocket URL. If you omit `speech_model`, AssemblyAI uses the default model `assemblyai-stt-3-7-realtime-agent`. Unrecognized query parameters are ignored, so check `configuration.model` on the `Begin` message.

## How do I stream a Twilio call to a speech-to-text API?

Point the Twilio number's "A call comes in" webhook at `POST /voice`. Return TwiML that starts a unidirectional Media Stream and then keeps the call open:

```xml
<?xml version="1.0" encoding="UTF-8"?>
<Response>
  <Start>
    <Stream url="wss://YOUR-NGROK-DOMAIN/media" track="both_tracks" />
  </Start>
  <Pause length="600" />
</Response>
```

`<Start><Stream>` is unidirectional: Twilio forks the call audio to your WebSocket and continues with the next TwiML verb. If no verb follows `<Start><Stream>`, Twilio disconnects the call. `<Pause length="600">` keeps the call open for up to 600 seconds.

Set `track="both_tracks"`. The default `track` value is `inbound_track`, which sends only the inbound side.

Twilio then opens `wss://YOUR-NGROK-DOMAIN/media` and sends JSON events: `connected`, `start`, `media`, and `stop`. The `url` must be `wss://` and cannot include query string parameters.

Twilio documents this flow in [Media Streams](https://www.twilio.com/docs/voice/media-streams), the [`<Stream>` TwiML reference](https://www.twilio.com/docs/voice/twiml/stream), and [Media Streams WebSocket messages](https://www.twilio.com/docs/voice/media-streams/websocket-messages).

## What audio format does Twilio Media Streams send?

Twilio sends 8 kHz mu-law, mono, with each `media.payload` base64-encoded. The `start` event reports:

```json
{
  "mediaFormat": {
    "encoding": "audio/x-mulaw",
    "sampleRate": 8000,
    "channels": 1
  }
}
```

Decode `media.payload` with `base64.b64decode` and send the raw bytes to AssemblyAI as binary WebSocket frames. Do not convert the audio, and do not wrap it in JSON.

| Setting | Twilio Media Streams | AssemblyAI streaming parameter |
| --- | --- | --- |
| Sample rate | `start.mediaFormat.sampleRate`: `8000` | `sample_rate=8000` |
| Encoding | `start.mediaFormat.encoding`: `audio/x-mulaw` | `encoding=pcm_mulaw` |
| Channels | `start.mediaFormat.channels`: `1` per track | One mono session per track (no channel parameter needed) |
| Tracks | `track="both_tracks"` on `<Stream>`; `media.track` is `inbound` or `outbound` | Two sessions, one per `media.track` |
| Payload | `media.payload`, base64 | Decode, send raw bytes as binary frames |

From Twilio's point of view, `inbound` is audio Twilio receives from the other party. `outbound` is audio Twilio generates to the call, such as `<Say>`, `<Play>`, or audio from a child call.

## How do I transcribe both sides of the call?

Open two independent AssemblyAI sessions per call, one for `media.track` `inbound` and one for `media.track` `outbound`. Route each decoded payload by `media.track`. Never mix the two tracks into one byte stream.

AssemblyAI recommends creating a separate session for each channel when you transcribe phone calls.

On a plain inbound call where only the caller talks, Twilio may generate little or no outbound audio, so the outbound transcript can be empty. To capture both sides, place an outbound call that starts the stream, plays a sentence with `<Say>`, then pauses while the other person talks. `<Say>` audio is outbound. The other person's voice is inbound.

Connect each session with the same URL and header:

```python
assembly = await websockets.connect(
    "wss://streaming.assemblyai.com/v3/ws"
    "?speech_model=assemblyai-stt-3-7-realtime"
    "&encoding=pcm_mulaw"
    "&sample_rate=8000",
    additional_headers={"Authorization": ASSEMBLYAI_API_KEY},
)
```

The `Authorization` header is the raw API key. Do not add a `Bearer` prefix.

When the session opens, AssemblyAI sends a `Begin` message. Log `configuration.model` and confirm it is `assemblyai-stt-3-7-realtime`.

`Turn` messages carry the transcript in `transcript`. A partial has `end_of_turn: false`. A final has `end_of_turn: true`. Each `Turn` replaces the previous one for the same `turn_order`. Do not append partials.

## How do I buffer Twilio audio for AssemblyAI?

Each AssemblyAI binary frame must hold 20 ms to 1000 ms of audio. Frames of 50 ms to 100 ms are recommended. A frame outside 20 ms to 1000 ms closes the session with code `3007`.

Twilio's Media Streams docs do not state how much audio each `media` message carries. Buffer decoded bytes per track and send about 100 ms at a time. At 8000 Hz mu-law, 1 ms is 8 bytes, so 20 ms is 160 bytes and 100 ms is 800 bytes.

```python
buffers[track].extend(base64.b64decode(media["payload"]))
if len(buffers[track]) >= 800:
    await sessions[track].send(bytes(buffers[track][:800]))
    del buffers[track][:800]
```

Send audio at about real time. AssemblyAI throttles faster audio at about 1.25x real time.

See [Network requirements](https://www.assemblyai.com/docs/streaming/network-requirements) and [Message Sequence](https://www.assemblyai.com/docs/streaming/message-sequence).

## How do I close the AssemblyAI session when the call ends?

When Twilio sends `stop`, or when the Twilio WebSocket disconnects:

1. Flush each track buffer. If a remainder is shorter than 20 ms, pad it with mu-law silence (`0xFF`) up to 160 bytes.
2. Send `{"type": "Terminate"}` to both AssemblyAI sessions.
3. Keep reading until each session sends `Termination`.
4. Then close the sockets.

Closing the socket right after `Terminate` loses the last transcript. `Termination` is always the last message. After it, AssemblyAI closes with code `1000`.

Streaming is billed on how long the WebSocket stays open. Always terminate both sessions. Sessions that are not terminated stay open and are billed until they auto-close after 3 hours.

```python
await assembly.send(json.dumps({"type": "Terminate"}))
# Keep reading until a message with type "Termination" arrives.
```

## How do I handle a dropped connection?

If an AssemblyAI session closes while the call is still active:

1. Log the close code and any `Error` text. AssemblyAI sends `{ "type": "Error", "error_code": ..., "error": "..." }` immediately before it closes on failure.
2. If the close is retryable, open a new session with the same URL and `Authorization` header. Wait longer after each failure (for example 0.5 s, 1 s, 2 s, 4 s, capped).
3. While that track is disconnected, keep appending its audio to a short buffer. Cap the buffer, for example at 30 seconds, and drop the oldest bytes if it fills.
4. After reconnect, send the buffered audio first, then continue with live audio.

Do not retry a credential or account error. Close code `1008` with text other than the rate-limit message (`Too many concurrent sessions`) means you should fix the API key, token, or account first. Retry `1008` only for the rate limit. Codes `1011`, `3005`, `3006`, `3007`, and `3008` can be followed by a new session after you fix the cause when the docs say to.

If the Twilio socket drops, treat it like `stop`: flush, `Terminate`, wait for `Termination`, then close.

To test recovery, force-close one AssemblyAI session mid-call and confirm that the log shows a reconnect and that transcripts resume. The companion repo exposes `POST /debug/drop-session?track=inbound` for that check.

See [Common session errors and closures](https://www.assemblyai.com/docs/streaming/common-session-errors-and-closures).

## Troubleshooting

**No `start` event, and the caller hears that Stream is not available on trial accounts.** Twilio trial accounts block `<Stream>`. Upgrade the Twilio account, then place the call again.

**The stream never connects.** The `<Stream url>` must use `wss://` and must not include query parameters. Put the public host in the URL path only, for example `wss://YOUR-NGROK-DOMAIN/media`.

**The log warns that `Begin` reported a different model than requested.** Check the spelling of `speech_model`. Unrecognized query parameters are ignored, so a typo can leave the session on the default model. Confirm `configuration.model` is `assemblyai-stt-3-7-realtime`.

**There are inbound transcripts and no outbound transcripts.** On a plain inbound call where only the caller speaks, the outbound track can be silent. Play audio on the call with `<Say>`, or run `scripts/make_test_call.py`, so both tracks carry speech.

**The AssemblyAI session closes with code `3007`.** Each binary frame must hold 20 ms to 1000 ms of audio. At 8000 Hz mu-law that is 160 to 8000 bytes. Send about 800-byte frames, and pad a short remainder to at least 160 bytes before `Terminate`.

## How do I run the companion repo?

Clone [transcribe-twilio-calls-in-real-time](https://github.com/MisbahAnsar/transcribe-twilio-calls-in-real-time), install the pinned requirements, copy `.env.example` to `.env`, and set `ASSEMBLYAI_API_KEY`. Then:

```bash
uvicorn app.main:app --port 8000
ngrok http 8000
```

Set the Twilio number webhook to `https://<your-ngrok-host>/voice` with HTTP POST, then call the number. Transcripts print in the terminal, prefixed with the track.

The README lists the same steps in order: clone, install, add keys, run, expose with ngrok, point the Twilio number at the server, then make a call.

## Next steps

- [Streaming quickstart](https://www.assemblyai.com/docs/streaming/getting-started/transcribe-streaming-audio)
- [Streaming WebSocket API reference](https://www.assemblyai.com/docs/streaming/api-spec/streaming-websocket)
- [Select the speech model](https://www.assemblyai.com/docs/streaming/select-the-speech-model)
- [Twilio Media Streams](https://www.twilio.com/docs/voice/media-streams)

Last tested: pending the live-call run. Library versions: Python 3.14.7, fastapi 0.168.3, uvicorn 0.58.0, websockets 17.4, python-dotenv 1.2.4, twilio 9.14.1
