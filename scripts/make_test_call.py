"""Place a test call that streams both tracks to this server."""

from __future__ import annotations

import os
import sys
from xml.sax.saxutils import escape

from dotenv import load_dotenv
from twilio.rest import Client

load_dotenv()


def require_env(name: str) -> str:
    value = (os.getenv(name) or "").strip()
    if not value:
        print(f"Missing {name}. Set it in .env before running this script.")
        sys.exit(1)
    return value


def to_wss_url(base_url: str) -> str:
    base = base_url.strip().rstrip("/")
    if base.startswith("https://"):
        return "wss://" + base[len("https://") :]
    if base.startswith("http://"):
        return "wss://" + base[len("http://") :]
    if base.startswith("wss://"):
        return base
    return "wss://" + base


def main() -> None:
    account_sid = require_env("TWILIO_ACCOUNT_SID")
    auth_token = require_env("TWILIO_AUTH_TOKEN")
    from_number = require_env("TWILIO_PHONE_NUMBER")
    to_number = require_env("TEST_TO_NUMBER")
    public_url = require_env("PUBLIC_URL")

    stream_url = f"{to_wss_url(public_url)}/media"
    safe_url = escape(stream_url, {'"': "&quot;"})
    twiml = (
        "<Response>"
        "<Start>"
        f'<Stream url="{safe_url}" track="both_tracks" />'
        "</Start>"
        "<Say>This is a test call for real time transcription. "
        "Please speak after the tone.</Say>"
        '<Pause length="60" />'
        "</Response>"
    )

    client = Client(account_sid, auth_token)
    call = client.calls.create(to=to_number, from_=from_number, twiml=twiml)
    print(f"Started call {call.sid} from {from_number} to {to_number}")
    print(f"Streaming both tracks to {stream_url}")
    print("Answer the phone, then speak. Watch the server terminal for transcripts.")


if __name__ == "__main__":
    main()
