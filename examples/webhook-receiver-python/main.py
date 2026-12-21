#!/usr/bin/env python3
"""Example TxWatch webhook receiver.

Verifies the ``X-TxWatch-Signature`` header (HMAC-SHA256 over the *uncompressed*
UTF-8 JSON body) and prints the decoded event.

Signing contract
----------------
The signature is always computed over the uncompressed JSON body bytes. When
the sender has ``webhook_compress = true`` it sends the gzip-compressed bytes
with ``Content-Encoding: gzip``. Receivers MUST decompress the request body
*before* verifying the signature; verifying the compressed bytes will always
fail.

Run with::

    python3 main.py

The server listens on ``0.0.0.0:8080`` by default. Configure the shared secret
with the ``TXWATCH_WEBHOOK_SECRET`` environment variable.
"""

from __future__ import annotations

import gzip
import hashlib
import hmac
import json
import os
from http.server import BaseHTTPRequestHandler, HTTPServer

HOST = os.environ.get("TXWATCH_WEBHOOK_HOST", "0.0.0.0")
PORT = int(os.environ.get("TXWATCH_WEBHOOK_PORT", "8080"))
SECRET = os.environ.get("TXWATCH_WEBHOOK_SECRET", "change-me")


def verify_signature(raw_body: bytes, signature_header: str | None) -> bool:
    """Verify ``X-TxWatch-Signature`` against the uncompressed body bytes.

    ``raw_body`` must already be decompressed (see :func:`decode_body`).
    """
    if not signature_header:
        return False
    expected = hmac.new(SECRET.encode("utf-8"), raw_body, hashlib.sha256).hexdigest()
    # Accept an optional "sha256=" prefix for compatibility with common senders.
    provided = signature_header.strip()
    if provided.lower().startswith("sha256="):
        provided = provided[len("sha256=") :]
    return hmac.compare_digest(expected, provided.lower())


def decode_body(raw_body: bytes, content_encoding: str | None) -> bytes:
    """Return the uncompressed body bytes.

    Handles ``Content-Encoding: gzip`` (and comma-separated encodings such as
    ``gzip, identity``). Unknown encodings raise ``ValueError``.
    """
    encodings = [
        part.strip().lower()
        for part in (content_encoding or "").split(",")
        if part.strip()
    ]
    body = raw_body
    # Encodings are applied in order by the sender, so decode in reverse.
    for encoding in reversed(encodings):
        if encoding in ("identity", ""):
            continue
        if encoding in ("gzip", "x-gzip"):
            body = gzip.decompress(body)
        else:
            raise ValueError(f"unsupported Content-Encoding: {encoding!r}")
    return body


class WebhookHandler(BaseHTTPRequestHandler):
    server_version = "TxWatchWebhookReceiver/1.0"

    def do_POST(self) -> None:  # noqa: N802 (stdlib naming)
        length = int(self.headers.get("Content-Length", "0") or "0")
        raw_body = self.rfile.read(length) if length > 0 else b""

        try:
            body = decode_body(raw_body, self.headers.get("Content-Encoding"))
        except (ValueError, OSError) as exc:
            self._respond(400, {"error": f"invalid body encoding: {exc}"})
            return

        signature = self.headers.get("X-TxWatch-Signature")
        if not verify_signature(body, signature):
            self._respond(401, {"error": "invalid signature"})
            return

        try:
            event = json.loads(body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            self._respond(400, {"error": f"invalid JSON: {exc}"})
            return

        print("Received verified event:", json.dumps(event, indent=2))
        self._respond(200, {"status": "ok"})

    def _respond(self, status: int, payload: dict) -> None:
        encoded = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(encoded)))
        self.end_headers()
        self.wfile.write(encoded)

    def log_message(self, format: str, *args) -> None:  # noqa: A002
        # Keep the default access log but prefix it for clarity.
        super().log_message("txwatch-webhook: " + format, *args)


def main() -> None:
    server = HTTPServer((HOST, PORT), WebhookHandler)
    print(f"Listening on http://{HOST}:{PORT}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()