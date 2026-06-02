.PHONY: proto sync-proto test lint infra infra-down api worker consumer migrate install replay-dlq

# ── Setup ─────────────────────────────────────────────────────────────────────
install:
	.venv/bin/pip install -e ".[dev]"

# ── Infra ─────────────────────────────────────────────────────────────────────
infra:
	docker compose up -d

infra-down:
	docker compose down

# ── Run locally (hot reload) ───────────────────────────────────────────────────
api:
	.venv/bin/uvicorn app.api.main:app --reload --port 8000

worker:
	.venv/bin/python cmd/worker/main.py

consumer:
	.venv/bin/python cmd/kafka_consumer/main.py

# Replay messages from DLQ topics (run after fixing the underlying bug)
replay-dlq:
	.venv/bin/python scripts/replay_dlq.py

# ── DB ────────────────────────────────────────────────────────────────────────
migrate:
	.venv/bin/alembic upgrade head

# ── Proto ─────────────────────────────────────────────────────────────────────
# Pull schemas from Schema Registry (source of truth) and regenerate pb2.py.
# Run this after any Postgres migration that adds/removes columns on CDC tables.
# Requires infra to be up and at least one CDC event to have been published.
sync-proto:
	.venv/bin/python scripts/sync_proto_from_sr.py

# Regenerate pb2.py from local .proto files (use only if SR is unavailable)
proto:
	.venv/bin/python -m grpc_tools.protoc \
		-I proto \
		--python_out=proto/generated \
		proto/processing_inbox.proto \
		proto/transaction_staged_event.proto

# Run all tests that don't need infrastructure
test:
	.venv/bin/python -m pytest tests/domain/ tests/integrations/ tests/temporal/ tests/api/ -v

# Run domain tests only (no venv, no infra)
test-domain:
	.venv/bin/python -m pytest tests/domain/ -v

# Run integration tests (requires Postgres)
test-integration:
	.venv/bin/python -m pytest tests/commands/ tests/queries/ -v
