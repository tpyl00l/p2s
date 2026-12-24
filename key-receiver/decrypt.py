#!/usr/bin/env python3
"""Decrypt an object downloaded from B2. Usage:
  DATA_KEY=<base64> python3 decrypt.py object.bin > original.txt
Needs: pip install cryptography
Objects without the KR1 magic were stored unencrypted and are printed as-is.
"""
import base64
import os
import sys

MAGIC = b"KR1\n"


def main():
    if len(sys.argv) != 2:
        sys.exit("usage: decrypt.py <object.bin> > original")
    data = open(sys.argv[1], "rb").read()
    if not data.startswith(MAGIC):
        sys.stdout.buffer.write(data)
        return
    key = base64.b64decode(os.environ["DATA_KEY"], validate=True)
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM
    nonce, ciphertext = data[len(MAGIC):len(MAGIC) + 12], data[len(MAGIC) + 12:]
    sys.stdout.buffer.write(AESGCM(key).decrypt(nonce, ciphertext, None))


if __name__ == "__main__":
    main()
