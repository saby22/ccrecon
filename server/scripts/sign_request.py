#!/usr/bin/env python3
"""
Generate a signed curl command for the /webhook/ingestion endpoint.

Usage:
  .venv/bin/python scripts/sign_request.py '<json_body>'

Example:
  .venv/bin/python scripts/sign_request.py \
    '{"source_type":"sms","sender":"HDFCBK","body":"INR 1500.00 spent on HDFC Bank Credit Card xx1234 at SWIGGY on 03-Jun-26.","received_at":"2026-06-03T10:00:00Z","device_id":"test-device-signed"}'
"""
import base64
import hashlib
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric.ec import ECDSA

KEY_FILE = Path(__file__).parent / "test_device_private.pem"
DEVICE_ID = "test-device-signed"
BASE_URL = "http://localhost:8000"
TOKEN = "local-dev-secret"

if not KEY_FILE.exists():
    print(f"No key found at {KEY_FILE}. Run test_signed_webhook.py first to generate one.")
    sys.exit(1)

body_str = sys.argv[1] if len(sys.argv) > 1 else sys.stdin.read().strip()
body_bytes = body_str.encode()

key = serialization.load_pem_private_key(KEY_FILE.read_bytes(), password=None)
timestamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
body_hash = hashlib.sha256(body_bytes).hexdigest()
msg = f"DEVICE_AUTH_V1\n{timestamp}\n{body_hash}".encode()
sig = key.sign(msg, ECDSA(hashes.SHA256()))
sig_b64 = base64.urlsafe_b64encode(sig).decode().rstrip("=")

print(f"""curl -s -X POST {BASE_URL}/webhook/ingestion \\
  -H "Content-Type: application/json" \\
  -H "Authorization: Bearer {TOKEN}" \\
  -H "X-Timestamp: {timestamp}" \\
  -H "X-Device-Id: {DEVICE_ID}" \\
  -H "X-Signature: {sig_b64}" \\
  -d '{body_str}' | jq""")
