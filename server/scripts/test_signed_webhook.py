#!/usr/bin/env python3
"""
Test script for signed webhook requests.

Workflow:
  1. Generate P-256 keypair (or load existing from test_device.pem)
  2. Create a registration token for a person
  3. Register the device with the public key
  4. Send a signed webhook request

Usage:
  cd server
  python scripts/test_signed_webhook.py --person-id <uuid> [--base-url http://localhost:8000]
"""
import argparse
import base64
import hashlib
import json
import subprocess
import sys
import urllib.request
import urllib.error
from datetime import datetime, timezone
from pathlib import Path

from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.asymmetric.ec import ECDSA

BASE_URL = "http://localhost:8000"
TOKEN = "local-dev-secret"
DEVICE_ID = "test-device-signed"
KEY_FILE = Path(__file__).parent / "test_device_private.pem"


def _post(url: str, data: dict, headers: dict | None = None) -> dict:
    body = json.dumps(data).encode()
    req = urllib.request.Request(
        url, data=body,
        headers={"Content-Type": "application/json", **(headers or {})},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req) as resp:
            return json.loads(resp.read())
    except urllib.error.HTTPError as e:
        print(f"HTTP {e.code}: {e.read().decode()}")
        sys.exit(1)


def load_or_generate_key() -> ec.EllipticCurvePrivateKey:
    if KEY_FILE.exists():
        print(f"Loading existing key from {KEY_FILE}")
        pem = KEY_FILE.read_bytes()
        return serialization.load_pem_private_key(pem, password=None)
    print("Generating new P-256 keypair...")
    key = ec.generate_private_key(ec.SECP256R1())
    KEY_FILE.write_bytes(key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    ))
    print(f"Saved private key to {KEY_FILE} (keep this secret)")
    return key


def public_key_pem(private_key: ec.EllipticCurvePrivateKey) -> str:
    return private_key.public_key().public_bytes(
        serialization.Encoding.PEM,
        serialization.PublicFormat.SubjectPublicKeyInfo,
    ).decode()


def sign_request(private_key: ec.EllipticCurvePrivateKey, timestamp: str, body: bytes) -> str:
    body_hash = hashlib.sha256(body).hexdigest()
    msg = f"DEVICE_AUTH_V1\n{timestamp}\n{body_hash}".encode()
    sig = private_key.sign(msg, ECDSA(hashes.SHA256()))
    return base64.urlsafe_b64encode(sig).decode().rstrip("=")


def step_create_token(person_id: str) -> str:
    print(f"\n[1] Creating registration token for person {person_id}...")
    url = f"{BASE_URL}/api/setup/registration-tokens?person_id={person_id}"
    req = urllib.request.Request(url, data=b"{}", headers={"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req) as resp:
        result = json.loads(resp.read())
    token_id = result["token_id"]
    print(f"    token_id: {token_id}")
    print(f"    qr_data:  {result['qr_data']}")
    return token_id


def step_register_device(token_id: str, private_key: ec.EllipticCurvePrivateKey) -> None:
    print(f"\n[2] Registering device '{DEVICE_ID}'...")
    result = _post(f"{BASE_URL}/api/setup/devices", {
        "token_id": token_id,
        "device_id": DEVICE_ID,
        "public_key": public_key_pem(private_key),
        "label": "Test device (scripts/test_signed_webhook.py)",
    })
    print(f"    registered: device_id={result['device_id']} person_id={result['person_id']}")


def step_send_signed_webhook(private_key: ec.EllipticCurvePrivateKey) -> None:
    print(f"\n[3] Sending signed webhook request...")
    timestamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    payload = {
        "source_type": "sms",
        "sender": "HDFCBK",
        "body": "INR 1500.00 spent on HDFC Bank Credit Card xx1234 at SWIGGY on 03-Jun-26.",
        "received_at": "2026-06-03T10:00:00Z",
        "device_id": DEVICE_ID,
    }
    body_bytes = json.dumps(payload).encode()
    signature = sign_request(private_key, timestamp, body_bytes)

    req = urllib.request.Request(
        f"{BASE_URL}/webhook/ingestion",
        data=body_bytes,
        headers={
            "Content-Type": "application/json",
            "Authorization": f"Bearer {TOKEN}",
            "X-Timestamp": timestamp,
            "X-Device-Id": DEVICE_ID,
            "X-Signature": signature,
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(req) as resp:
            result = json.loads(resp.read())
        print(f"    status: {result['status']}")
        print(f"    inbox_id: {result['inbox_id']}")
    except urllib.error.HTTPError as e:
        print(f"    FAILED HTTP {e.code}: {e.read().decode()}")


def main():
    global BASE_URL
    parser = argparse.ArgumentParser()
    parser.add_argument("--person-id", required=True, help="UUID of the person to register device for")
    parser.add_argument("--base-url", default=BASE_URL)
    parser.add_argument("--skip-registration", action="store_true",
                        help="Skip steps 1+2, just send a signed webhook (device already registered)")
    args = parser.parse_args()

    BASE_URL = args.base_url

    private_key = load_or_generate_key()

    if not args.skip_registration:
        token_id = step_create_token(args.person_id)
        step_register_device(token_id, private_key)

    step_send_signed_webhook(private_key)
    print("\nDone. Check Temporal UI for the workflow.")


if __name__ == "__main__":
    main()
