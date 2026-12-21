# Transcribe Twilio calls in real time

Companion repo for the guide [Transcribe Twilio calls in real time](docs/transcribe-twilio-calls-in-real-time.md). The server accepts a Twilio Media Streams WebSocket, opens one AssemblyAI streaming session per call track, and prints partial and final transcripts as the call happens.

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

Edit `.env` and set `ASSEMBLYAI_API_KEY`. Leave `PUBLIC_URL` empty until ngrok is running, or paste the ngrok `https://` URL after step 5.

4. Run the server:

```bash
uvicorn app.main:app --port 8000
```

Check that it is up:

```bash
curl http://127.0.0.1:8000/health
```

5. Expose the server with ngrok:

```bash
ngrok http 8000
```

Copy the `https://` forwarding URL. Set `PUBLIC_URL` in `.env` to that value and restart the server, or leave `PUBLIC_URL` empty so the server builds the `wss://` URL from the request `Host` header.

6. Point your Twilio number at the server:

In the Twilio Console, open Phone Numbers, Manage, Active numbers, then your number. Under Voice Configuration, set "A call comes in" to Webhook, URL `https://<your-ngrok-host>/voice`, HTTP POST.

7. Make a call:

Call the Twilio number and speak. Transcripts print in the server terminal, prefixed with `inbound` or `outbound`. On a plain inbound call where only the caller speaks, the outbound track can be silent; `scripts/make_test_call.py` plays a `<Say>` sentence so both tracks carry speech.

To place an outbound test call instead, set `TWILIO_ACCOUNT_SID`, `TWILIO_AUTH_TOKEN`, `TWILIO_PHONE_NUMBER`, `TEST_TO_NUMBER`, and `PUBLIC_URL` in `.env`, then run:

```bash
python scripts/make_test_call.py
```

That call starts a `both_tracks` stream, plays a short `<Say>` sentence on the outbound track, then pauses so you can speak on the inbound track.

## What the server does

- `POST /voice` returns TwiML with `<Start><Stream track="both_tracks">` and a `<Pause>`.
- `WS /media` receives Twilio `connected`, `start`, `media`, and `stop` events.
- Each call opens two AssemblyAI sessions at `wss://streaming.assemblyai.com/v3/ws` with `speech_model=assemblyai-stt-3-7-realtime`, `encoding=pcm_mulaw`, and `sample_rate=8000`.
- Audio is base64-decoded and sent as raw binary frames. The tracks are never mixed.
- On `stop` or disconnect, the server flushes each buffer, sends `{"type": "Terminate"}`, and waits for `Termination`.

## Test a dropped AssemblyAI connection

During a live call, force-close one AssemblyAI session:

```bash
curl -X POST "http://127.0.0.1:8000/debug/drop-session?track=inbound"
```

The server logs the close, reconnects with backoff, sends audio buffered while the session was down, and transcripts resume.

## Verification

- [docs/run-log.txt](docs/run-log.txt): server log from a real Twilio call made from a fresh clone on December 21, 2026. It shows live transcripts for the inbound and outbound tracks, a forced AssemblyAI disconnect mid-call with automatic reconnect and replay of buffered audio, and Terminate followed by Termination for both sessions when the call ended.
- [docs/feedback.md](docs/feedback.md): trade-offs and notes on what was confusing in the AssemblyAI and Twilio docs while building and testing this sample.

## Troubleshooting

See [Troubleshooting](docs/transcribe-twilio-calls-in-real-time.md#troubleshooting) in the guide for trial-account `<Stream>` blocks, `wss://` URL rules, model mismatch warnings, silent outbound tracks, and close code `3007`.
