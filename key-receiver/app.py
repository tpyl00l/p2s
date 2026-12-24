#!/usr/bin/env python3
"""Write-only receiver: POST to a secret path -> private Backblaze B2.

No read/list/download/delete endpoints exist. All other requests get 404.
Secrets come only from environment variables.
"""
import base64
import hashlib
import hmac
import json
import os
import secrets
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

MAX_BODY = 10 * 1024
MAGIC = b"KR1\n"  # encrypted object: MAGIC + nonce(12) + AES-256-GCM(ciphertext+tag)


def env(name):
    return os.environ.get(name, "").strip()


def encrypt(data: bytes) -> tuple[bytes, bool]:
    key_b64 = env("DATA_KEY")
    if not key_b64:
        return data, False
    key = base64.b64decode(key_b64, validate=True)
    if len(key) != 32:
        raise ValueError("DATA_KEY must be base64 of 32 bytes")
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM
    nonce = secrets.token_bytes(12)
    return MAGIC + nonce + AESGCM(key).encrypt(nonce, data, None), True


def _sign(key: bytes, msg: str) -> bytes:
    return hmac.new(key, msg.encode(), hashlib.sha256).digest()


def sigv4_headers(method, host, path, payload, region, access_key, secret_key, now=None):
    now = now or datetime.now(timezone.utc)
    amz_date = now.strftime("%Y%m%dT%H%M%SZ")
    date_stamp = now.strftime("%Y%m%d")
    payload_hash = hashlib.sha256(payload).hexdigest()
    canonical_headers = (
        f"content-type:application/octet-stream\nhost:{host}\n"
        f"x-amz-content-sha256:{payload_hash}\nx-amz-date:{amz_date}\n"
    )
    signed_headers = "content-type;host;x-amz-content-sha256;x-amz-date"
    canonical_request = "\n".join([
        method, path, "", canonical_headers, signed_headers, payload_hash])
    scope = f"{date_stamp}/{region}/s3/aws4_request"
    string_to_sign = "\n".join([
        "AWS4-HMAC-SHA256", amz_date, scope,
        hashlib.sha256(canonical_request.encode()).hexdigest()])
    k = _sign(("AWS4" + secret_key).encode(), date_stamp)
    k = _sign(k, region)
    k = _sign(k, "s3")
    k = _sign(k, "aws4_request")
    signature = hmac.new(k, string_to_sign.encode(), hashlib.sha256).hexdigest()
    return {
        "Content-Type": "application/octet-stream",
        "x-amz-content-sha256": payload_hash,
        "x-amz-date": amz_date,
        "Authorization": (
            f"AWS4-HMAC-SHA256 Credential={access_key}/{scope}, "
            f"SignedHeaders={signed_headers}, Signature={signature}"),
    }


def put_to_b2(payload: bytes) -> str:
    key_id, app_key = env("B2_KEY_ID"), env("B2_APP_KEY")
    bucket, endpoint = env("B2_BUCKET"), env("B2_ENDPOINT")
    if not all([key_id, app_key, bucket, endpoint]):
        raise RuntimeError("b2 not configured")
    endpoint = endpoint.replace("https://", "").replace("http://", "").strip("/")
    region = env("B2_REGION")
    if not region:
        parts = endpoint.split(".")
        region = parts[1] if len(parts) > 2 and parts[0] == "s3" else "us-west-004"
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    name = f"{stamp}-{secrets.token_hex(8)}.bin"
    host = f"{bucket}.{endpoint}"
    path = "/" + urllib.parse.quote(name)
    headers = sigv4_headers("PUT", host, path, payload, region, key_id, app_key)
    req = urllib.request.Request(
        f"https://{host}{path}", data=payload, headers=headers, method="PUT")
    with urllib.request.urlopen(req, timeout=30) as resp:
        if resp.status not in (200, 201):
            raise RuntimeError(f"b2 status {resp.status}")
    return name


class Handler(BaseHTTPRequestHandler):
    server_version = "key-receiver"
    sys_version = ""

    def log_message(self, fmt, *args):  # never log the secret path
        pass

    def _send(self, code, body=b"error\n", ctype="text/plain; charset=utf-8"):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _not_found(self):
        self._send(404)

    def do_GET(self): self._not_found()
    def do_HEAD(self): self._not_found()
    def do_PUT(self): self._not_found()
    def do_DELETE(self): self._not_found()
    def do_PATCH(self): self._not_found()
    def do_OPTIONS(self): self._not_found()

    def do_POST(self):
        upload_path = env("UPLOAD_PATH")
        path = urllib.parse.unquote(urllib.parse.urlsplit(self.path).path)
        if not upload_path or not secrets.compare_digest(path, upload_path):
            return self._not_found()
        length = self.headers.get("Content-Length")
        if length is None:
            return self._send(411)
        try:
            length = int(length)
        except ValueError:
            return self._send(400)
        if length < 0:
            return self._send(400)
        if length > MAX_BODY:
            return self._send(413)
        data = self.rfile.read(length)
        if len(data) != length:
            return self._send(400)
        try:
            payload, encrypted = encrypt(data)
            name = put_to_b2(payload)
        except RuntimeError:
            return self._send(503)
        except Exception:
            return self._send(502)
        body = json.dumps(
            {"ok": True, "name": name, "size": len(data), "encrypted": encrypted}
        ).encode() + b"\n"
        self._send(201, body, "application/json")


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "10000"))
    ThreadingHTTPServer(("0.0.0.0", port), Handler).serve_forever()
