#!/usr/bin/env python3
"""
Pull protobuf schemas from Schema Registry and regenerate pb2.py files.

Usage:
    python scripts/sync_proto_from_sr.py [--sr-url http://localhost:8081]

Debezium registers schemas under subject "<topic>-value" when the first CDC
event is published. This script fetches those schemas and writes them to
proto/ so the local pb2.py classes stay in sync with the wire format.
"""
import argparse
import json
import subprocess
import sys
import urllib.error
import urllib.request
from pathlib import Path

# subject → output .proto filename (relative to proto/)
SUBJECT_MAP = {
    "ccrecon.public.processing_inbox-value": "processing_inbox.proto",
    "ccrecon.public.transactions-value":     "transaction_staged_event.proto",
}

ROOT = Path(__file__).parent.parent
PROTO_DIR = ROOT / "proto"
GENERATED_DIR = PROTO_DIR / "generated"


def fetch_schema(sr_url: str, subject: str) -> str | None:
    url = f"{sr_url}/subjects/{subject}/versions/latest"
    try:
        with urllib.request.urlopen(url, timeout=5) as resp:
            data = json.loads(resp.read())
            return data["schema"]
    except urllib.error.HTTPError as e:
        if e.code == 404:
            print(f"  [SKIP] {subject} not registered yet (no CDC events published?)")
            return None
        raise
    except Exception as e:
        print(f"  [ERROR] {subject}: {e}")
        return None


def regenerate_pb2(proto_files: list[Path]) -> None:
    if not proto_files:
        return
    cmd = [
        sys.executable, "-m", "grpc_tools.protoc",
        f"-I{PROTO_DIR}",
        f"--python_out={GENERATED_DIR}",
        *[str(p) for p in proto_files],
    ]
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        print(f"  [ERROR] protoc failed:\n{result.stderr}")
        sys.exit(1)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--sr-url", default="http://localhost:8081")
    args = parser.parse_args()

    GENERATED_DIR.mkdir(parents=True, exist_ok=True)

    updated: list[Path] = []
    for subject, filename in SUBJECT_MAP.items():
        print(f"Fetching {subject}...")
        schema = fetch_schema(args.sr_url, subject)
        if schema is None:
            continue

        proto_path = PROTO_DIR / filename
        proto_path.write_text(schema)
        print(f"  → wrote {proto_path.relative_to(ROOT)}")
        updated.append(proto_path)

    if updated:
        print(f"\nRegenerating pb2 for {len(updated)} file(s)...")
        regenerate_pb2(updated)
        print("Done. Commit the updated proto/ and proto/generated/ files.")
    else:
        print("\nNothing updated.")


if __name__ == "__main__":
    main()
