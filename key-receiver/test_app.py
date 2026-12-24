import base64
import os
import sys
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(__file__))
import app


def test_sigv4_fixture():
    h = app.sigv4_headers(
        "PUT", "bucket.s3.us-west-004.backblazeb2.com", "/x.bin", b"hello",
        "us-west-004", "AKID", "SECRET",
        now=datetime(2026, 12, 24, tzinfo=timezone.utc))
    assert h["x-amz-date"] == "20261224T000000Z"
    assert "Credential=AKID/20261224/us-west-004/s3/aws4_request" in h["Authorization"]
    assert "Signature=" in h["Authorization"]


def test_encrypt_roundtrip():
    os.environ["DATA_KEY"] = base64.b64encode(b"k" * 32).decode()
    payload, encrypted = app.encrypt(b"hello world")
    assert encrypted and payload.startswith(app.MAGIC) and b"hello" not in payload
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM
    nonce = payload[len(app.MAGIC):len(app.MAGIC) + 12]
    assert AESGCM(b"k" * 32).decrypt(nonce, payload[len(app.MAGIC) + 12:], None) == b"hello world"


def test_no_key_plain():
    os.environ.pop("DATA_KEY", None)
    assert app.encrypt(b"x") == (b"x", False)
