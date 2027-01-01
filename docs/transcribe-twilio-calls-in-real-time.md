---
title: "Transcribe Twilio calls in real time"
description: "Stream a live Twilio call with Media Streams to AssemblyAI's streaming API and get real-time transcripts for both sides of the call in Python."
---

# Transcribe Twilio calls in real time

This guide and companion repo are for Python developers who need live transcripts from phone calls over Twilio Media Streams using AssemblyAI's v3 streaming API. AssemblyAI's streaming quickstart covers a single microphone or file stream, whereas real phone calls require verifying Twilio webhook and WebSocket signatures, decoding 8 kHz mu-law frames, keeping inbound and outbound speakers on separate sessions and queues so one reconnect never stalls the other, and terminating every session cleanly so nothing keeps billing. Use this repo when you want a working, tested Twilio-to-AssemblyAI relay instead of wiring those pieces together from scratch.

- Model ID: `assemblyai-stt-3-7-realtime`
- Auth header: `Authorization: <YOUR_ASSEMBLYAI_API_KEY>` (raw key, no `Bearer` prefix)
- Endpoint: `wss://streaming.assemblyai.com/v3/ws`
- Connection URL: `wss://streaming.assemblyai.com/v3/ws?speech_model=assemblyai-stt-3-7-realtime&encoding=pcm_mulaw&sample_rate=8000`

## What do I need before I start?

- An AssemblyAI API key
- A Twilio phone number and Auth Token on an upgraded account (trial accounts block `<Stream>`)
- Python 3.11 or newer
- ngrok, or another public `https://` URL that can forward to your machine

Set `speech_model=assemblyai-stt-3-7-realtime` on the WebSocket URL. If you omit `speech_model`, AssemblyAI uses the default model `assemblyai-stt-3-7-realtime-agent`. Unrecognized query parameters are ignored, so check `configuration.model` on the `Begin` message.

## How do I set up and run the companion repo?

1. Clone [transcribe-twilio-calls-in-real-time](https://github.com/MisbahAnsar/transcribe-twilio-calls-in-real-time) and install the pinned dependencies:

```bash
git clone https://github.com/MisbahAnsar/transcribe-twilio-calls-in-real-time.git
cd transcribe-twilio-calls-in-real-time
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

If your system `python3` is older than 3.11, use a newer interpreter such as `python3.14 -m venv .venv`.

2. Create `.env` from `.env.example` and set `ASSEMBLYAI_API_KEY` and `TWILIO_AUTH_TOKEN`:

```bash
cp .env.example .env
```

`TWILIO_AUTH_TOKEN` is required because `/voice` and `/media` validate `X-Twilio-Signature` on every request by default.

3. Start the server in **Terminal 1**:

```bash
uvicorn app.main:app --port 8000
```

4. Start ngrok in **Terminal 2**:

```bash
ngrok http 8000
```

Copy the `https://` forwarding URL from Terminal 2, set `PUBLIC_URL` in `.env` to that exact URL, and restart `uvicorn` in Terminal 1. Setting `PUBLIC_URL` ensures Twilio signature validation uses the exact public URL behind ngrok.

5. Point your Twilio number at `/voice`:

In the Twilio Console, open Phone Numbers, Manage, Active numbers, then your number. Under Voice Configuration, set "A call comes in" to Webhook, URL `https://<your-ngrok-host>/voice`, HTTP POST, and save.

6. Place a test call:

Dial your Twilio number from your phone and speak to test an inbound call through `/voice`. Transcripts print in Terminal 1 prefixed with `[inbound ]` or `[outbound]`. To test both tracks with speech on the outbound side too, run `python scripts/make_test_call.py` after setting `TWILIO_ACCOUNT_SID`, `TWILIO_PHONE_NUMBER`, and `TEST_TO_NUMBER` in `.env`.

## What does a minimal single-track example look like?

To see the core Twilio-to-AssemblyAI flow in one file, the minimal example below transcribes a single track (`inbound`). The full [companion repo](https://github.com/MisbahAnsar/transcribe-twilio-calls-in-real-time) extends this pattern to both tracks concurrently, isolates each track in its own queue and sender task, and handles mid-call reconnects with buffered audio replay.

```xml
<?xml version="1.0" encoding="UTF-8"?>
<Response>
  <Start>
    <Stream url="wss://YOUR-NGROK-DOMAIN/media" />
  </Start>
  <Pause length="600" />
</Response>
```

```python
import asyncio
import base64
import json
import os
from urllib.parse import parse_qsl

import websockets
from dotenv import load_dotenv
from fastapi import FastAPI, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import Response
from twilio.request_validator import RequestValidator

load_dotenv()
app = FastAPI()
API_KEY = os.environ["ASSEMBLYAI_API_KEY"]
PUBLIC_URL = os.environ["PUBLIC_URL"].rstrip("/")  # https://your-ngrok-host
validator = RequestValidator(os.environ["TWILIO_AUTH_TOKEN"])
ASSEMBLYAI_URL = (
    "wss://streaming.assemblyai.com/v3/ws"
    "?speech_model=assemblyai-stt-3-7-realtime"
    "&encoding=pcm_mulaw"
    "&sample_rate=8000"
)


@app.post("/voice")
async def voice(request: Request):
    form = dict(parse_qsl((await request.body()).decode()))
    url = PUBLIC_URL + "/voice" + (f"?{request.url.query}" if request.url.query else "")
    if not validator.validate(url, form, request.headers.get("x-twilio-signature", "")):
        return Response("Forbidden", status_code=403)
    host = PUBLIC_URL.removeprefix("https://")
    twiml = f"""<?xml version="1.0" encoding="UTF-8"?>
<Response>
  <Start>
    <Stream url="wss://{host}/media" />
  </Start>
  <Pause length="600" />
</Response>"""
    return Response(content=twiml, media_type="application/xml")


@app.websocket("/media")
async def media(ws: WebSocket):
    wss = PUBLIC_URL.replace("https://", "wss://", 1) + "/media"
    sig = ws.headers.get("x-twilio-signature", "")
    if not (validator.validate(wss, {}, sig) or validator.validate(wss + "/", {}, sig)):
        await ws.close(code=1008)  # Rejected with HTTP 403 before any AssemblyAI session opens.
        return
    await ws.accept()
    assembly = None
    terminated = asyncio.Event()
    buf = bytearray()

    async def read_turns(sock):
        async for raw in sock:
            msg = json.loads(raw)
            if msg.get("type") == "Turn" and msg.get("transcript"):
                kind = "final" if msg.get("end_of_turn") else "partial"
                print(f"[inbound] ({kind}) {msg['transcript']}", flush=True)
            elif msg.get("type") == "Termination":
                terminated.set()

    async def close_session():
        nonlocal assembly
        if assembly is None:
            return
        sock, assembly = assembly, None
        try:
            if 0 < len(buf) < 160:
                buf.extend(bytes([0xFF] * (160 - len(buf))))
            if buf:
                await sock.send(bytes(buf))
                buf.clear()
            await sock.send(json.dumps({"type": "Terminate"}))
            await asyncio.wait_for(terminated.wait(), timeout=10)
        except Exception as exc:
            print(f"[inbound] close error: {exc}", flush=True)
        finally:
            await sock.close()

    try:
        while True:
            event = json.loads(await ws.receive_text())
            if event["event"] == "start":
                assembly = await websockets.connect(
                    ASSEMBLYAI_URL,
                    additional_headers={"Authorization": API_KEY},
                )
                asyncio.create_task(read_turns(assembly))
            elif event["event"] == "media" and assembly is not None:
                buf.extend(base64.b64decode(event["media"]["payload"]))
                # 8 kHz mu-law: 800 bytes is 100 ms.
                if len(buf) >= 800:
                    await assembly.send(bytes(buf[:800]))
                    del buf[:800]
            elif event["event"] == "stop":
                break
    except WebSocketDisconnect:
        pass
    finally:
        await close_session()
```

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

Set `track="both_tracks"` when you want both sides of the call. The default `track` value is `inbound_track`, which sends only the inbound side.

Twilio then opens `wss://YOUR-NGROK-DOMAIN/media` and sends JSON events: `connected`, `start`, `media`, and `stop`. The `url` must be `wss://` and cannot include query string parameters.

Validate Twilio's `X-Twilio-Signature` header on both `POST /voice` and `WS /media` using `twilio.request_validator.RequestValidator` before returning TwiML or accepting the WebSocket. Because the server sits behind ngrok, build the signed URL from `PUBLIC_URL`: `https://<your-ngrok-host>/voice` (plus the POST form parameters) for `/voice`, and `wss://<your-ngrok-host>/media` (with empty parameters) for `/media`. Reject missing or invalid signatures before opening any AssemblyAI session so unauthorized callers cannot bill your API key.

Twilio documents this flow in [Media Streams](https://www.twilio.com/docs/voice/media-streams), the [`<Stream>` TwiML reference](https://www.twilio.com/docs/voice/twiml/stream), [Media Streams WebSocket messages](https://www.twilio.com/docs/voice/media-streams/websocket-messages), and [Secure webhooks](https://www.twilio.com/docs/usage/webhooks/webhooks-security).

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

Open two independent AssemblyAI sessions concurrently per call, one for `media.track` `inbound` and one for `media.track` `outbound`. Route each decoded payload by `media.track` into that track's own bounded queue, and let a dedicated sender task per track drain and send frames to AssemblyAI. Never mix the two tracks into one byte stream, and never block the Twilio WebSocket read loop on an AssemblyAI send or reconnect.

AssemblyAI recommends creating a separate session for each channel when you transcribe phone calls.

On startup, open both sessions concurrently with `asyncio.gather`, retry transient network or 5xx errors with short backoff, and fail fast with no retries if AssemblyAI rejects the API key (HTTP 401/403 on the handshake, or close code `1008` with an error other than `Too many concurrent sessions`). If one track fails to open, close the other track immediately so it does not stay open.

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
2. If a track is disconnected during an outage and still has buffered audio, make one final bounded reconnect attempt to flush that audio, or log the exact byte and millisecond count lost if the reconnect fails.
3. Send `{"type": "Terminate"}` to each AssemblyAI session.
4. Keep reading until each session sends `Termination`, bounded by a timeout.
5. Close every socket independently.

Closing the socket right after `Terminate` loses the last transcript. `Termination` is always the last message. After it, AssemblyAI closes with code `1000`.

Streaming is billed on how long the WebSocket stays open. Always close every track independently with a timeout so a failed or hanging session on one track never skips terminating the other:

```python
async def close_track(track, session):
    try:
        await asyncio.wait_for(session.flush_and_terminate(), timeout=60.0)
    except Exception as exc:
        print(f"[{track}] close failed or timed out: {exc}")
        await session.force_abort()

await asyncio.gather(
    *(close_track(track, session) for track, session in sessions.items()),
    return_exceptions=True,
)
```

## How do I handle a dropped connection?

If an AssemblyAI session closes while the call is still active:

1. Log the close code and any `Error` text. AssemblyAI sends `{ "type": "Error", "error_code": ..., "error": "..." }` immediately before it closes on failure.
2. Keep the Twilio WebSocket read loop non-blocking: enqueue each decoded frame with `put_nowait` into that track's own bounded queue (for example 1500 frames / 30 seconds). If a long outage fills the queue or down buffer, drop the oldest audio and log the dropped byte count. That way a reconnect and catch-up replay on one track never stalls the other track.
3. If the close is retryable, open a new session with the same URL and `Authorization` header. Wait longer after each failure (for example 0.5 s, 1 s, 2 s, 4 s, capped at 8 s).
4. After reconnect, the track's sender task replays the buffered audio at about 1.25x real time, then continues with live audio.

Do not retry a credential or account error. Close code `1008` with text other than the rate-limit message (`Too many concurrent sessions`) means you should fix the API key, token, or account first. Retry `1008` only for the rate limit. Codes `1011`, `3005`, `3006`, `3007`, and `3008` can be followed by a new session after you fix the cause when the docs say to.

If the Twilio socket drops, treat it like `stop`: flush (with one bounded final reconnect if a track is down with buffered audio), `Terminate`, wait for `Termination`, then close.

To test recovery locally, set `ENABLE_DEBUG_ROUTES=true` in `.env` (it is `false` by default so the route returns 404 in normal use), restart the server, and force-close one AssemblyAI session mid-call with `POST /debug/drop-session?track=inbound`. Confirm that the log shows a reconnect, that the other track keeps transcribing without stalling, and that transcripts resume.

See [Common session errors and closures](https://www.assemblyai.com/docs/streaming/common-session-errors-and-closures).

## Troubleshooting

**`POST /voice` or `WS /media` returns 403.** Check that `TWILIO_AUTH_TOKEN` in `.env` matches your Twilio account and that `PUBLIC_URL` matches the exact `https://` ngrok URL configured on your Twilio number.

**No `start` event, and the caller hears that Stream is not available on trial accounts.** Twilio trial accounts block `<Stream>`. Upgrade the Twilio account, then place the call again.

**The stream never connects.** The `<Stream url>` must use `wss://` and must not include query parameters. Put the public host in the URL path only, for example `wss://YOUR-NGROK-DOMAIN/media`.

**The log warns that `Begin` reported a different model than requested.** Check the spelling of `speech_model`. Unrecognized query parameters are ignored, so a typo can leave the session on the default model. Confirm `configuration.model` is `assemblyai-stt-3-7-realtime`.

**There are inbound transcripts and no outbound transcripts.** On a plain inbound call where only the caller speaks, the outbound track can be silent. Play audio on the call with `<Say>`, or run `scripts/make_test_call.py`, so both tracks carry speech.

**The AssemblyAI session closes with code `3007`.** Each binary frame must hold 20 ms to 1000 ms of audio. At 8000 Hz mu-law that is 160 to 8000 bytes. Send about 800-byte frames, and pad a short remainder to at least 160 bytes before `Terminate`.

## Next steps

- [Streaming quickstart](https://www.assemblyai.com/docs/streaming/getting-started/transcribe-streaming-audio)
- [Streaming WebSocket API reference](https://www.assemblyai.com/docs/streaming/api-spec/streaming-websocket)
- [Select the speech model](https://www.assemblyai.com/docs/streaming/select-the-speech-model)
- [Twilio Media Streams](https://www.twilio.com/docs/voice/media-streams)

Last tested: December 21, 2026. Library versions: Python 3.14.7, fastapi 0.168.3, uvicorn 0.58.0, websockets 17.4, python-dotenv 1.2.4, twilio 9.14.1
