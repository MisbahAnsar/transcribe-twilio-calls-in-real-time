# Transcribe Twilio calls in real time

This repo is for Python developers who need live transcripts from Twilio phone calls using AssemblyAI's v3 streaming API. AssemblyAI's streaming quickstart covers a single local audio stream, whereas real phone calls require verifying Twilio webhook and WebSocket signatures, decoding 8 kHz mu-law frames, keeping inbound and outbound speakers on separate sessions and queues so a reconnect never stalls the other track, and closing every session safely so nothing keeps billing. Use this companion repo for the guide [Transcribe Twilio calls in real time](docs/transcribe-twilio-calls-in-real-time.md) when you want a complete, tested Twilio-to-AssemblyAI relay instead of wiring those parts together from scratch.

Twilio trial accounts block the `<Stream>` verb. Upgrade the Twilio account before you place a real call. If `<Stream>` is blocked, the caller hears that the Stream verb is not available on trial accounts, and this server never receives a `start` event.

## Quick start

1. Clone the repo:

```bash
git clone https://github.com/MisbahAnsar/transcribe-twilio-calls-in-real-time.git
cd transcribe-twilio-calls-in-real-time
```

2. Install dependencies. Use Python 3.11 or newer:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

If your system `python3` is older than 3.11, use a newer interpreter instead, for example `python3.14 -m venv .venv`.

3. Add keys:

```bash
cp .env.example .env
```

Edit `.env` and set `ASSEMBLYAI_API_KEY` and `TWILIO_AUTH_TOKEN`. `TWILIO_AUTH_TOKEN` is required because `/voice` and `/media` verify `X-Twilio-Signature` by default. Leave `PUBLIC_URL` empty until ngrok is running, then paste the ngrok `https://` URL in step 5.

4. Run the server in **Terminal 1**:

```bash
uvicorn app.main:app --port 8000
```

Check that it is up:

```bash
curl http://127.0.0.1:8000/health
```

5. Expose the server with ngrok in **Terminal 2**:

```bash
ngrok http 8000
```

Copy the `https://` forwarding URL from Terminal 2, set `PUBLIC_URL` in `.env` to that exact value, and restart `uvicorn` in Terminal 1 so signature validation matches the public URL Twilio signs.

6. Point your Twilio number at the server:

In the Twilio Console, open Phone Numbers, Manage, Active numbers, then your number. Under Voice Configuration, set "A call comes in" to Webhook, URL `https://<your-ngrok-host>/voice`, HTTP POST, and save.

7. Make a call:

**Inbound call through `/voice`:** Dial your Twilio number from your phone and speak. Twilio sends a signed `POST /voice`, receives the `<Stream>` TwiML, and opens a signed `WS /media` connection. Transcripts print in Terminal 1 prefixed with `[inbound ]` or `[outbound]`. On a plain inbound call where only the caller speaks, the outbound track can be silent.

**Outbound test call (both tracks speaking):** Set `TWILIO_ACCOUNT_SID`, `TWILIO_PHONE_NUMBER`, and `TEST_TO_NUMBER` in `.env` (in addition to `TWILIO_AUTH_TOKEN` and `PUBLIC_URL`), then run:

```bash
python scripts/make_test_call.py
```

That call starts a `both_tracks` stream, plays a short `<Say>` sentence on the outbound track, then pauses so you can speak on the inbound track.

## What the server does

- `POST /voice` verifies `X-Twilio-Signature` with Twilio's `RequestValidator` and returns TwiML with `<Start><Stream track="both_tracks">` and a `<Pause>`.
- `WS /media` verifies `X-Twilio-Signature` against the public `wss://` URL before accepting the socket or opening any AssemblyAI session, then receives Twilio `connected`, `start`, `media`, and `stop` events.
- Each call opens two AssemblyAI sessions concurrently at `wss://streaming.assemblyai.com/v3/ws` with `speech_model=assemblyai-stt-3-7-realtime`, `encoding=pcm_mulaw`, and `sample_rate=8000`, retrying transient startup errors and failing fast on bad credentials.
- Audio is base64-decoded and enqueued per track into independent bounded queues with dedicated sender tasks so a reconnect or replay on one track never blocks the other track. If a long outage fills the 30-second buffer, the oldest audio is dropped and logged.
- On `stop` or disconnect, each track closes independently with a timeout. If a track is down with buffered audio at hangup, it makes one bounded final reconnect attempt to flush the audio or logs the exact bytes and milliseconds lost, then sends `{"type": "Terminate"}` and waits for `Termination`.

## Test a dropped AssemblyAI connection

`POST /debug/drop-session` is disabled by default (returns 404). To test mid-call reconnects, set `ENABLE_DEBUG_ROUTES=true` in `.env`, restart `uvicorn`, and during a live call run:

```bash
curl -X POST "http://127.0.0.1:8000/debug/drop-session?track=inbound"
```

The server logs the close, reconnects with backoff, sends audio buffered while the session was down without stalling the outbound track, and transcripts resume.

## Environment variables

| Variable | Default | Purpose |
| --- | --- | --- |
| `ASSEMBLYAI_API_KEY` | required | AssemblyAI API key, sent as the raw `Authorization` header. |
| `TWILIO_AUTH_TOKEN` | required | Validates `X-Twilio-Signature` on `/voice` and `/media`. If it is missing, both routes reject every request. |
| `PUBLIC_URL` | empty | Public `https://` tunnel URL. Set it so signature validation uses the exact URL Twilio signs. |
| `ASSEMBLYAI_SPEECH_MODEL` | `assemblyai-stt-3-7-realtime` | Streaming model sent on the AssemblyAI WebSocket URL. |
| `VALIDATE_TWILIO_SIGNATURE` | `true` | Signature validation is strict by default. Set it to `false` only for local testing with unsigned requests, and never on a public URL, because anyone could then open AssemblyAI sessions on your API key. |
| `ENABLE_DEBUG_ROUTES` | `false` | `POST /debug/drop-session` returns 404 unless this is `true`. Enable it only while testing reconnects. |
| `TWILIO_ACCOUNT_SID`, `TWILIO_PHONE_NUMBER`, `TEST_TO_NUMBER` | empty | Only used by `scripts/make_test_call.py` to place an outbound test call. |

## Running tests

Install the dev dependencies and run pytest:

```bash
pip install -r requirements-dev.txt
pytest -v
```

## Verification

- [docs/run-log.txt](docs/run-log.txt): server logs from two real Twilio calls. The outbound call section, recorded from a fresh clone on December 21, 2026, shows live transcripts for the inbound and outbound tracks, a forced AssemblyAI disconnect mid-call with automatic reconnect and replay of buffered audio, and Terminate followed by Termination for both sessions when the call ended. The inbound call section, recorded on January 1, 2027, shows a call placed by dialing the Twilio number, a manual unsigned `POST /voice` check rejected with 403, the signed `POST /voice` from Twilio accepted with 200, the signed `/media` WebSocket accepted, inbound transcripts, and Terminate followed by Termination for both sessions when the caller hung up.
- [docs/feedback.md](docs/feedback.md): trade-offs and notes on what was confusing in the AssemblyAI and Twilio docs while building and testing this sample.

## Troubleshooting

See [Troubleshooting](docs/transcribe-twilio-calls-in-real-time.md#troubleshooting) in the guide for 403 signature errors, trial-account `<Stream>` blocks, `wss://` URL rules, model mismatch warnings, silent outbound tracks, and close code `3007`.
