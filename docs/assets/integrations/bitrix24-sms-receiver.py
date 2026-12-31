#!/usr/bin/env python3
"""Tiny receiver for the Bitrix24 <-> msgswitch SMS integration.

Bitrix24 cannot call the msgswitch Client API directly: stock workflow
elements and outbound webhooks cannot set custom HTTP headers, and
``POST /api/v1/sms/send`` requires ``X-API-Key``. This script is the
missing hop: it accepts Bitrix24 requests (workflow GET with query
parameters, or an outbound webhook event POST) and forwards the send to
the Client API. The msgswitch API key never enters Bitrix24.

Python 3.8+, standard library only.

Modes (both can be served at once):

* Workflow mode  ``GET /b24-sms/<RECEIVER_TOKEN>?phone=...&text=...``
  Called from a business process "Webhook" element (or anywhere else).
  Forwards {source, destination, text} to ``POST /api/v1/sms/send``.

* Event mode     ``POST /b24-event/<RECEIVER_TOKEN>``
  Target of a Bitrix24 *outbound webhook*. Verifies
  ``auth[application_token]`` (constant-time) and sends the template
  text to a fixed recipient. The Bitrix24 payload carries only the
  object ID - not the phone - so per-customer SMS belongs in workflow
  mode; fetching it would require a Bitrix24 REST call this sample
  deliberately leaves out.

Configuration is environment-only (secrets must not live in files):

  MSGSWITCH_URL          Client API base (default http://localhost:8080)
  MSGSWITCH_API_KEY      msgswitch API key (required)
  MSGSWITCH_SOURCE       sender name, <= 21 chars (default "Bitrix24")
  LISTEN_ADDR            host:port (default 127.0.0.1:8088)
  RECEIVER_TOKEN         secret path token of this receiver (required)
  B24_APPLICATION_TOKEN  outbound-webhook token; unset = event mode 403
  B24_EVENT_PHONE        event mode recipient (international format)
  B24_EVENT_TEXT         event mode template, {event} and {id} expand
  MSGSWITCH_TIMEOUT_MS   upstream timeout, default 5000

Run:  put a TLS reverse proxy in front (Bitrix24 requires a public URL
with valid TLS for outbound webhooks), then:

    MSGSWITCH_API_KEY=... RECEIVER_TOKEN=... python3 bitrix24-sms-receiver.py
"""

import hashlib
import hmac
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

MSG_BASE = os.environ.get("MSGSWITCH_URL", "http://localhost:8080").rstrip("/")
MSG_API_KEY = os.environ.get("MSGSWITCH_API_KEY", "")
MSG_SOURCE = os.environ.get("MSGSWITCH_SOURCE", "Bitrix24")[:21]
MSG_TIMEOUT = float(os.environ.get("MSGSWITCH_TIMEOUT_MS", "5000")) / 1000.0
LISTEN_ADDR = os.environ.get("LISTEN_ADDR", "127.0.0.1:8088")
RECEIVER_TOKEN = os.environ.get("RECEIVER_TOKEN", "")
B24_APPLICATION_TOKEN = os.environ.get("B24_APPLICATION_TOKEN", "")
B24_EVENT_PHONE = os.environ.get("B24_EVENT_PHONE", "")
B24_EVENT_TEXT = os.environ.get(
    "B24_EVENT_TEXT", "Bitrix24: {event} #{id}")


def log(msg):
    print(msg, flush=True)


def send_sms(destination, text):
    """POST /api/v1/sms/send and return (http_code, parsed_body)."""
    payload = json.dumps(
        {"source": MSG_SOURCE, "destination": destination, "text": text}
    ).encode("utf-8")
    req = urllib.request.Request(
        MSG_BASE + "/api/v1/sms/send",
        data=payload,
        method="POST",
        headers={
            "Content-Type": "application/json",
            "X-API-Key": MSG_API_KEY,
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=MSG_TIMEOUT) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as err:
        body = err.read().decode("utf-8", "replace")
        try:
            return err.code, json.loads(body)
        except ValueError:
            return err.code, {"raw": body}


def token_ok(supplied):
    return bool(RECEIVER_TOKEN) and hmac.compare_digest(
        hashlib.sha256(RECEIVER_TOKEN.encode()).digest(),
        hashlib.sha256(supplied.encode()).digest())


class Handler(BaseHTTPRequestHandler):
    server_version = "b24-sms-receiver/1.0"

    def _reply(self, code, obj):
        body = json.dumps(obj).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _authorized(self):
        return token_ok(self.path.split("/")[2].split("?")[0])

    # -- workflow mode: GET /b24-sms/<token>?phone=..&text=.. ------------
    def do_GET(self):
        if not self.path.startswith("/b24-sms/") or not self._authorized():
            self._reply(404, {"error": "not found"})
            return
        query = urllib.parse.parse_qs(
            urllib.parse.urlsplit(self.path).query)
        phone = (query.get("phone") or [""])[0].strip()
        text = (query.get("text") or [""])[0]
        if not phone or not text:
            self._reply(400, {"error": "phone and text are required"})
            return
        log(f"[workflow] {phone} <- {text[:60]!r}")
        code, body = send_sms(phone, text)
        self._reply(code, body)

    # -- event mode: POST /b24-event/<token>, form-encoded B24 webhook ---
    def do_POST(self):
        if not self.path.startswith("/b24-event/") or not self._authorized():
            self._reply(404, {"error": "not found"})
            return
        length = int(self.headers.get("Content-Length") or 0)
        form = urllib.parse.parse_qs(
            self.rfile.read(length).decode("utf-8", "replace"))
        supplied = (form.get("auth[application_token]") or [""])[0]
        if not B24_APPLICATION_TOKEN or not hmac.compare_digest(
                B24_APPLICATION_TOKEN, supplied):
            log("[event] rejected: application_token mismatch")
            self._reply(403, {"error": "untrusted source"})
            return
        event = (form.get("event") or ["UNKNOWN"])[0]
        # Official docs send the object id as data[FIELDS][ID]; some
        # portals/versions use data[ID] - accept both.
        entity_id = ((form.get("data[FIELDS][ID]") or form.get("data[ID]")
                      or ["?"])[0])
        text = B24_EVENT_TEXT.format(event=event, id=entity_id)
        log(f"[event] {event} id={entity_id}")
        code, body = send_sms(B24_EVENT_PHONE, text)
        # Bitrix24 only watches the HTTP code of this response: reply 200
        # once accepted, and surface upstream errors in the log.
        if code in (200, 202):
            self._reply(200, {"ok": True})
        else:
            log(f"[event] msgswitch send failed: HTTP {code} {body}")
            self._reply(200, {"ok": False})

    def log_message(self, fmt, *args):
        log("[http] " + fmt % args)


def main():
    missing = [name for name in ("MSGSWITCH_API_KEY", "RECEIVER_TOKEN")
               if not os.environ.get(name)]
    if missing:
        sys.exit("missing required env vars: " + ", ".join(missing))
    if B24_APPLICATION_TOKEN and not B24_EVENT_PHONE:
        sys.exit("B24_APPLICATION_TOKEN set: B24_EVENT_PHONE is required")
    host, port = LISTEN_ADDR.rsplit(":", 1)
    server = ThreadingHTTPServer((host, int(port)), Handler)
    log(f"listening on {LISTEN_ADDR}, msgswitch at {MSG_BASE}")
    server.serve_forever()


if __name__ == "__main__":
    main()
