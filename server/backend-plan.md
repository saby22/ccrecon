# Credit Card Reconciliation — Complete Backend Plan

## System overview

A credit card reconciliation system that ingests transaction alerts (SMS, email), parses bank statements (PDF), reconciles using AI, attributes ownership across family members, and produces per-card payment summaries.

### Data flow

```
Android app → POST /webhook/sms → FastAPI saves raw row to processing_inbox → returns 202
                                                    ↓
                                        Debezium captures INSERT via CDC
                                                    ↓
                                        Kafka topic: inbox.events
                                                    ↓
                                        Kafka consumer reads event
                                                    ↓
                                        Starts Temporal workflow
                                                    ↓
                                        Temporal worker executes activities:
                                        keyword filter → Haiku parse → normalize →
                                        attribute ownership → save transaction
```

The webhook is dumb — validate and save. Debezium watches Postgres WAL for new rows in `processing_inbox` and publishes change events to Kafka. A Kafka consumer process reads events and starts the appropriate Temporal workflow. Temporal orchestrates the multi-step processing with per-step retry and observability.

### Three isolated processes in one repo

```
┌─────────────────────────────────────────────────┐
│  cc-recon monorepo                              │
│                                                 │
│  Shared: app/ (models, schemas, commands,       │
│          queries, domain, integrations,         │
│          observability)                          │
│                                                 │
│  ┌─────────────┐ ┌──────────────┐ ┌───────────┐│
│  │ cmd/api     │ │ cmd/worker   │ │ cmd/kafka ││
│  │ FastAPI     │ │ Temporal     │ │ Consumer  ││
│  │ server      │ │ worker       │ │ process   ││
│  │             │ │              │ │           ││
│  │ Handles:    │ │ Handles:     │ │ Handles:  ││
│  │ - webhooks  │ │ - parsing    │ │ - CDC     ││
│  │ - API       │ │ - reconcile  │ │   events  ││
│  │ - dashboard │ │ - ownership  │ │ - starts  ││
│  │             │ │ - summaries  │ │   workflows│
│  └─────────────┘ └──────────────┘ └───────────┘│
│  Each has its own Dockerfile entrypoint         │
└─────────────────────────────────────────────────┘
```

---

## Part 1: Monorepo structure

```
cc-recon/
├── CLAUDE.md
├── README.md
├── Makefile
├── docker-compose.yml                  # local dev: all services
├── requirements.txt                    # shared dependencies
├── requirements-dev.txt                # test/lint dependencies
├── alembic.ini
│
├── cmd/                                # Entrypoints — thin, no business logic
│   ├── api/
│   │   ├── Dockerfile
│   │   └── main.py                     # uvicorn app.api.main:app
│   ├── worker/
│   │   ├── Dockerfile
│   │   └── main.py                     # temporal worker startup
│   └── kafka_consumer/
│       ├── Dockerfile
│       └── main.py                     # kafka consumer loop
│
├── app/                                # Shared application code
│   ├── __init__.py
│   ├── config.py                       # Pydantic Settings
│   │
│   ├── models/                         # SQLAlchemy ORM
│   │   ├── bank.py
│   │   ├── card.py
│   │   ├── family_member.py
│   │   ├── transaction.py
│   │   ├── ownership_rule.py
│   │   ├── merchant_alias.py
│   │   ├── monthly_summary.py
│   │   ├── statement_import.py
│   │   ├── processing_inbox.py
│   │   └── processed_email.py
│   │
│   ├── schemas/                        # Pydantic request/response
│   │   ├── webhook.py
│   │   ├── transaction.py
│   │   ├── card.py
│   │   ├── summary.py
│   │   └── reconciliation.py
│   │
│   ├── commands/                       # Write operations (mutate state)
│   │   ├── __init__.py
│   │   ├── transaction_commands.py    # create, match, unmatch, dispute, mark_recurring
│   │   ├── ownership_commands.py      # update_ownership, update_split, save_rule, increment_rule
│   │   ├── card_commands.py           # create_card, link_orphans
│   │   ├── summary_commands.py        # upsert_summary, close_month, reopen_month
│   │   ├── inbox_commands.py          # save_raw_sms, save_raw_email_alert, update_inbox_status
│   │   └── merchant_commands.py       # save_alias, auto_learn_sender_id
│   │
│   ├── queries/                       # Read operations (no side effects)
│   │   ├── __init__.py
│   │   ├── transaction_queries.py     # by_card, unmatched, orphaned, needs_review, dedup_check, cross_source_dedup
│   │   ├── ownership_queries.py       # get_rule, check_recurring_applied
│   │   ├── card_queries.py            # by_last4, with_summaries, all_active
│   │   ├── summary_queries.py         # monthly_summary, month_status
│   │   ├── merchant_queries.py        # get_alias, lookup_bank_by_sender
│   │   └── inbox_queries.py           # get_message
│   │
│   ├── domain/                        # Pure business logic (no DB, no external calls, no side effects)
│   │   ├── __init__.py
│   │   ├── matching.py                # exact_match(), fuzzy_date_match(), score_confidence()
│   │   ├── refund_linking.py          # find_refund_matches()
│   │   ├── ownership.py               # evaluate_chain() → returns decision, doesn't execute it
│   │   ├── keyword_filter.py          # is_likely_transaction() — regex-based
│   │   └── summary_math.py            # compute_totals(), compute_ownership_breakdown()
│   │
│   ├── integrations/                  # External systems (not your DB)
│   │   ├── __init__.py
│   │   ├── llm.py                     # LiteLLMClient: parse_sms(), parse_statement(), normalize_merchant(), match_merchants()
│   │   └── pdf.py                     # extract_text() — pdfplumber wrapper
│   │
│   ├── temporal/
│   │   ├── workflows/
│   │   │   ├── sms_ingestion.py
│   │   │   ├── email_alert_ingestion.py
│   │   │   ├── statement_processing.py
│   │   │   ├── reconciliation.py
│   │   │   └── summary_computation.py
│   │   └── activities/
│   │       ├── parsing.py
│   │       ├── normalization.py
│   │       ├── reconciliation.py
│   │       ├── ownership.py
│   │       └── summary.py
│   │
│   ├── kafka/
│   │   ├── consumer.py                # Kafka consumer loop
│   │   └── event_router.py            # Routes CDC events to workflows
│   │
│   ├── api/                           # FastAPI app
│   │   ├── main.py                    # App factory, middleware
│   │   ├── routers/
│   │   │   ├── webhook.py
│   │   │   ├── cards.py
│   │   │   ├── transactions.py
│   │   │   ├── summary.py
│   │   │   └── reconciliation.py
│   │   ├── middleware/
│   │   │   ├── auth.py
│   │   │   └── request_id.py
│   │   ├── dependencies.py
│   │   └── exceptions.py
│   │
│   ├── observability/
│   │   ├── metrics.py                 # Prometheus counters/histograms/gauges
│   │   ├── tracing.py                 # OpenTelemetry setup + helpers
│   │   └── logging.py                 # structlog config
│   │
│   └── database.py                    # async engine + session factory
│
├── alembic/
│   └── versions/
│
├── tests/
│   ├── commands/
│   ├── queries/
│   ├── domain/
│   ├── integrations/
│   ├── temporal/
│   ├── api/
│   └── fixtures/
│       ├── sms_samples.py
│       ├── statement_samples.py
│       └── factories.py
│
├── scripts/
│   ├── seed_banks.py
│   ├── seed_merchant_aliases.py
│   └── seed_email_configs.py
│
├── helm/
│   └── cc-recon/
│
├── infra/
│   ├── terraform/
│   └── ansible/
│
└── .github/
    └── workflows/
```

### Docker isolation

Three Dockerfiles share the same base image and app/ code but have different entrypoints:

```dockerfile
# cmd/api/Dockerfile
FROM python:3.12.4-slim-bookworm AS base
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app/ app/
COPY alembic/ alembic/
COPY alembic.ini .

# API server
COPY cmd/api/main.py .
EXPOSE 8000
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]
```

```dockerfile
# cmd/worker/Dockerfile
FROM python:3.12.4-slim-bookworm AS base
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app/ app/

# Temporal worker
COPY cmd/worker/main.py .
CMD ["python", "main.py"]
```

```dockerfile
# cmd/kafka_consumer/Dockerfile
FROM python:3.12.4-slim-bookworm AS base
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app/ app/

# Kafka consumer
COPY cmd/kafka_consumer/main.py .
CMD ["python", "main.py"]
```

Each builds independently. Helm chart deploys each as a separate Deployment/StatefulSet. They share the `app/` directory — same models, same commands, same queries — but run different entrypoints.

### docker-compose.yml (local dev)

```yaml
services:
  postgres:
    image: postgres:16-bookworm
    environment:
      POSTGRES_DB: ccrecon
      POSTGRES_USER: ccrecon
      POSTGRES_PASSWORD: localdev
    ports: ["5432:5432"]
    volumes: [pgdata:/var/lib/postgresql/data]

  kafka:
    image: bitnami/kafka:3.9
    environment:
      KAFKA_CFG_NODE_ID: 0
      KAFKA_CFG_PROCESS_ROLES: controller,broker
      KAFKA_CFG_CONTROLLER_QUORUM_VOTERS: 0@kafka:9093
      KAFKA_CFG_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093
      KAFKA_CFG_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092
      KAFKA_CFG_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_CFG_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
    ports: ["9092:9092"]

  debezium:
    image: debezium/connect:2.7
    environment:
      BOOTSTRAP_SERVERS: kafka:9092
      GROUP_ID: cc-recon-cdc
      CONFIG_STORAGE_TOPIC: cdc_configs
      OFFSET_STORAGE_TOPIC: cdc_offsets
      STATUS_STORAGE_TOPIC: cdc_status
    ports: ["8083:8083"]
    depends_on: [kafka, postgres]

  temporal:
    image: temporalio/auto-setup:1.26
    environment:
      DB: postgresql
      DB_PORT: 5432
      POSTGRES_USER: ccrecon
      POSTGRES_PWD: localdev
      POSTGRES_SEEDS: postgres
    ports: ["7233:7233"]
    depends_on: [postgres]

  temporal-ui:
    image: temporalio/ui:2.36
    environment:
      TEMPORAL_ADDRESS: temporal:7233
    ports: ["8233:8080"]

  api:
    build: { context: ., dockerfile: cmd/api/Dockerfile }
    environment: &app-env
      DATABASE_URL: postgresql+asyncpg://ccrecon:localdev@postgres:5432/ccrecon
      TEMPORAL_ADDRESS: temporal:7233
      KAFKA_BOOTSTRAP_SERVERS: kafka:9092
      LLM_MODEL: anthropic/claude-haiku-4-5-20251001
      LLM_FALLBACK_MODEL: ""
      ANTHROPIC_API_KEY: ${ANTHROPIC_API_KEY}
      WEBHOOK_SECRET: local-dev-secret
      OTEL_EXPORTER_OTLP_ENDPOINT: http://localhost:4317
      OTEL_SERVICE_NAME: ccrecon-api
    ports: ["8000:8000"]
    depends_on: [postgres, temporal]

  worker:
    build: { context: ., dockerfile: cmd/worker/Dockerfile }
    environment:
      <<: *app-env
      OTEL_SERVICE_NAME: ccrecon-worker
    depends_on: [postgres, temporal]

  kafka-consumer:
    build: { context: ., dockerfile: cmd/kafka_consumer/Dockerfile }
    environment:
      <<: *app-env
      OTEL_SERVICE_NAME: ccrecon-kafka-consumer
    depends_on: [kafka, temporal]

volumes:
  pgdata:
```

---

## Part 2: Command/Query pattern + Domain/Integrations layers

### Principle

Code is organized into four layers, each with a clear responsibility:

- **Commands** — write operations. Each method mutates database state. Grouped by entity.
- **Queries** — read operations. Each method returns data, never modifies it. Grouped by entity.
- **Domain** — pure business logic. No DB, no external API, no side effects. Takes data in, returns decisions/results out. The easiest code to test.
- **Integrations** — external system wrappers. LLM calls (via LiteLLM), pdfplumber. Mockable in tests.

Temporal activities are the glue: call a query → pass data to a domain function → call a command with the result.

### Commands (app/commands/)

Each file is a class grouping related write operations for one entity:

```python
# app/commands/transaction_commands.py
from decimal import Decimal
from uuid import UUID
from datetime import date
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.exc import IntegrityError
from sqlalchemy import delete
from pydantic import BaseModel

from app.models.transaction import Transaction, TransactionSplit

class CreateTransactionInput(BaseModel):
    card_id: UUID | None
    card_last4_raw: str | None
    bank_id_raw: UUID | None
    amount: Decimal
    merchant_raw: str
    merchant_clean: str | None
    category: str | None
    transaction_date: date
    transaction_type: str
    source: str
    raw_text: str
    confidence_score: float
    needs_review: bool
    is_bank_charge: bool
    inbox_id: UUID | None

class CreateTransactionResult(BaseModel):
    transaction_id: UUID
    was_duplicate: bool

class MatchInput(BaseModel):
    statement_id: UUID
    alert_id: UUID
    confidence: float

class SplitEntry(BaseModel):
    family_member_id: UUID
    ratio: Decimal

class TransactionCommands:
    def __init__(self, session: AsyncSession):
        self.session = session

    async def create(self, input: CreateTransactionInput) -> CreateTransactionResult:
        """Insert a new transaction. Handles dedup via unique index conflict."""
        txn = Transaction(**input.model_dump())
        self.session.add(txn)
        try:
            await self.session.flush()
        except IntegrityError:
            await self.session.rollback()
            return CreateTransactionResult(transaction_id=UUID(int=0), was_duplicate=True)
        return CreateTransactionResult(transaction_id=txn.id, was_duplicate=False)

    async def match(self, input: MatchInput) -> None:
        """Link two transactions as a matched pair. Updates both rows."""
        stmt_txn = await self.session.get(Transaction, input.statement_id)
        alert_txn = await self.session.get(Transaction, input.alert_id)
        stmt_txn.matched_transaction_id = input.alert_id
        alert_txn.matched_transaction_id = input.statement_id
        stmt_txn.reconciliation_status = "matched"
        alert_txn.reconciliation_status = "matched"
        stmt_txn.confidence_score = input.confidence
        alert_txn.confidence_score = input.confidence

    async def unmatch(self, transaction_id: UUID) -> None:
        """Break a matched pair. Resets both rows to unmatched."""
        txn = await self.session.get(Transaction, transaction_id)
        other = await self.session.get(Transaction, txn.matched_transaction_id)
        txn.matched_transaction_id = None
        other.matched_transaction_id = None
        txn.reconciliation_status = "statement_only" if txn.source == "statement" else "sms_only"
        other.reconciliation_status = "statement_only" if other.source == "statement" else "sms_only"

    async def dispute(self, transaction_id: UUID, notes: str | None = None) -> None:
        """Mark as disputed."""
        txn = await self.session.get(Transaction, transaction_id)
        txn.reconciliation_status = "disputed"
        txn.needs_review = True
        if notes:
            txn.notes = notes

    async def mark_recurring(self, transaction_id: UUID) -> None:
        """Accept a statement-only transaction as a known recurring charge."""
        txn = await self.session.get(Transaction, transaction_id)
        txn.reconciliation_status = "matched"
```

```python
# app/commands/ownership_commands.py

class UpdateOwnershipInput(BaseModel):
    transaction_id: UUID
    owner_id: UUID
    split_type: str
    splits: list[SplitEntry] | None = None

class OwnershipCommands:
    def __init__(self, session: AsyncSession):
        self.session = session

    async def update_ownership(self, input: UpdateOwnershipInput) -> None:
        """Set owner on a transaction. Replaces splits if shared."""
        txn = await self.session.get(Transaction, input.transaction_id)
        txn.owner_id = input.owner_id
        txn.split_type = input.split_type
        txn.needs_review = False
        await self.session.execute(
            delete(TransactionSplit).where(TransactionSplit.transaction_id == input.transaction_id))
        if input.split_type == "shared" and input.splits:
            for s in input.splits:
                self.session.add(TransactionSplit(
                    transaction_id=input.transaction_id,
                    family_member_id=s.family_member_id,
                    ratio=s.ratio, amount=txn.amount * s.ratio))

    async def save_rule(self, merchant: str, owner_id: UUID, split_type: str,
                        splits: list[SplitEntry] | None = None, is_recurring: bool = False,
                        expected_amount: Decimal | None = None) -> None:
        """Create or update an ownership rule."""
        ...

    async def increment_rule(self, rule_id: UUID) -> None:
        """Increment match count. Confirm at >= 3."""
        ...
```

```python
# app/commands/summary_commands.py

class SummaryCommands:
    def __init__(self, session: AsyncSession):
        self.session = session

    async def upsert(self, card_id: UUID, month: date, totals: dict) -> None:
        """Insert or update monthly summary. Sets last_computed_at."""
        ...

    async def close_month(self, card_id: UUID, month: date, force: bool = False) -> CloseMonthResult:
        """Close a month. Warns if unreviewed transactions exist."""
        ...

    async def reopen_month(self, card_id: UUID, month: date) -> None:
        """Reopen a closed month. Logs the event."""
        ...
```

### Queries (app/queries/)

Same pattern — grouped by entity, read-only:

```python
# app/queries/transaction_queries.py

class TransactionQueries:
    def __init__(self, session: AsyncSession):
        self.session = session

    async def by_card(self, card_id: UUID, month: date,
                      status_filter: str | None = None) -> list[TransactionRow]:
        """All transactions for a card/month with optional status filter."""
        ...

    async def unmatched_by_card(self, card_id: UUID, month: date,
                                 source: str | None = None) -> list[Transaction]:
        """Unmatched + sms_only/statement_only rows for reconciliation."""
        ...

    async def orphaned(self, card_last4: str, bank_id: UUID) -> list[Transaction]:
        """Transactions with null card_id matching last4 + bank."""
        ...

    async def check_dedup(self, card_id: UUID | None, amount: Decimal,
                           txn_date: date, merchant_raw: str, source: str) -> bool:
        """True if a duplicate exists for this source."""
        ...

    async def check_cross_source(self, card_id: UUID, amount: Decimal,
                                   txn_date: date) -> bool:
        """True if matching SMS exists within ±1 day (for email alert dedup)."""
        ...

    async def needs_review_count(self, card_id: UUID, month: date) -> int:
        """Count of needs_review transactions."""
        ...
```

```python
# app/queries/ownership_queries.py

class OwnershipQueries:
    def __init__(self, session: AsyncSession):
        self.session = session

    async def get_rule(self, merchant_clean: str) -> OwnershipRule | None:
        """Find rule by exact match, then ILIKE. Prefer confirmed, highest count."""
        ...

    async def check_recurring_applied(self, card_id: UUID, month: date,
                                        merchant_clean: str) -> bool:
        """True if this recurring merchant was already auto-accepted this month."""
        ...
```

### Domain (app/domain/)

Pure functions. No session, no external calls. Input → output. Trivially testable.

```python
# app/domain/matching.py
from dataclasses import dataclass

@dataclass
class MatchCandidate:
    statement_id: UUID
    alert_id: UUID
    confidence: float

def exact_match(alerts: list, statements: list) -> list[MatchCandidate]:
    """Find pairs with identical amount + date. Returns candidates."""
    matches = []
    alert_index = {}
    for a in alerts:
        key = (a.amount, a.transaction_date)
        alert_index.setdefault(key, []).append(a)
    for s in statements:
        key = (s.amount, s.transaction_date)
        candidates = alert_index.get(key, [])
        if len(candidates) == 1:
            matches.append(MatchCandidate(s.id, candidates[0].id, 1.0))
            candidates.clear()
    return matches

def fuzzy_date_match(alerts: list, statements: list, max_days: int = 3) -> list[MatchCandidate]:
    """Find pairs with same amount, date within ±max_days."""
    ...

def score_confidence(date_diff_days: int) -> float:
    """±1=0.9, ±2=0.8, ±3=0.7"""
    return max(0.5, 1.0 - (date_diff_days * 0.1))
```

```python
# app/domain/ownership.py
from dataclasses import dataclass

@dataclass
class OwnershipDecision:
    method: str           # "bank_charge", "refund_inherit", "rule", "recurring", "needs_review"
    owner_id: UUID | None
    split_type: str | None
    needs_review: bool
    reason: str | None    # "rule expects 130, charge is 2500"

def evaluate_chain(txn, card, linked_purchase, rule, recurring_applied: bool) -> OwnershipDecision:
    """Pure decision function. No DB. Returns what SHOULD happen."""
    if txn.is_bank_charge:
        return OwnershipDecision("bank_charge", card.owner_id, "full", False, None)
    if txn.linked_transaction_id and linked_purchase and linked_purchase.owner_id:
        return OwnershipDecision("refund_inherit", linked_purchase.owner_id,
                                 linked_purchase.split_type, False, None)
    if rule:
        if rule.is_recurring and rule.expected_amount:
            tolerance = rule.expected_amount * rule.amount_tolerance
            if abs(txn.amount - rule.expected_amount) > tolerance:
                return OwnershipDecision("needs_review", None, None, True,
                    f"Rule expects {rule.expected_amount}, charge is {txn.amount}")
            if recurring_applied:
                return OwnershipDecision("needs_review", None, None, True,
                    "Duplicate recurring charge this month")
        return OwnershipDecision("rule", rule.default_owner_id,
                                 rule.default_split_type, False, None)
    return OwnershipDecision("needs_review", None, None, True, None)
```

### Integrations (app/integrations/)

External system wrappers. LLM calls go through **Instructor + LiteLLM**: LiteLLM handles provider routing (switch Haiku → Gemini by changing a config string), Instructor enforces structured output via Pydantic models (no raw json.loads, no hoping the model returns valid JSON).

```python
# app/integrations/llm.py
import instructor
import litellm
from typing import Protocol
from pydantic import BaseModel
from decimal import Decimal
from datetime import date
from typing import Literal

from app.config import settings
from app.observability.metrics import (
    llm_api_calls_total, llm_api_duration_seconds, llm_tokens_total)
from app.observability.tracing import tracer

# ── Response models (Pydantic — enforced by Instructor) ──

class ParsedSMS(BaseModel):
    amount: Decimal
    card_last4: str
    merchant_name: str
    transaction_type: Literal["debit", "credit", "refund", "emi"]
    transaction_date: date
    currency: str = "INR"
    confidence: float
    is_transaction: bool

class NormalizedMerchant(BaseModel):
    merchant_clean: str
    category: str
    sub_category: str | None = None
    is_recurring: bool = False

class MerchantMatchResult(BaseModel):
    pair_index: int
    match: bool
    confidence: float
    merchant_name: str | None = None

class MerchantMatchResponse(BaseModel):
    results: list[MerchantMatchResult]

class ParsedStatementLine(BaseModel):
    transaction_date: date
    posting_date: date | None = None
    merchant_raw: str
    amount: Decimal
    transaction_type: str
    is_bank_charge: bool
    confidence: float

class StatementParseResult(BaseModel):
    transactions: list[ParsedStatementLine]
    payment_due_date: date | None = None
    total_amount_due: Decimal | None = None
    minimum_amount_due: Decimal | None = None
    billing_period_start: date | None = None
    billing_period_end: date | None = None

# ── Protocol ──

class LLMClientProtocol(Protocol):
    async def parse_sms(self, raw_text: str, bank: str) -> ParsedSMS | None: ...
    async def parse_statement(self, text: str, bank_format: str) -> StatementParseResult: ...
    async def normalize_merchant(self, merchant_raw: str) -> NormalizedMerchant: ...
    async def match_merchants(self, pairs: list) -> list[MerchantMatchResult]: ...

# ── Implementation ──

class LiteLLMClient:
    """
    All LLM calls go through Instructor (structured output) + LiteLLM (provider routing).

    Switch providers by changing config.LLM_MODEL:
      "anthropic/claude-haiku-4-5-20251001"  → Claude Haiku
      "gemini/gemini-2.0-flash"              → Gemini Flash
      "ollama/llama3.2"                      → local Ollama
      "openai/gpt-4o-mini"                   → OpenAI

    Instructor handles:
      - Converts Pydantic model → JSON schema → injected into prompt/tool call
      - Parses LLM response → validates against Pydantic model
      - Auto-retries with validation error feedback if model returns bad output
      - Returns typed Pydantic instances, never raw strings

    LiteLLM handles:
      - Unified API across all providers
      - Fallback chains (Haiku down? try Gemini)
      - Normalized token counting and cost tracking
    """
    def __init__(self):
        self.model = settings.LLM_MODEL
        self.fallback_model = settings.LLM_FALLBACK_MODEL
        # Wrap litellm.acompletion with Instructor
        self.client = instructor.from_litellm(litellm.acompletion)
        litellm.set_verbose = False

    async def _call(self, messages: list[dict], response_model: type[BaseModel],
                    operation: str, model_override: str | None = None):
        """Core call: Instructor enforces response_model, LiteLLM routes to provider."""
        model = model_override or self.model
        with tracer.start_as_current_span(f"llm_{operation}") as span:
            span.set_attribute("ccrecon.model", model)
            span.set_attribute("ccrecon.operation", operation)
            llm_api_calls_total.labels(operation=operation, status="started").inc()

            try:
                with llm_api_duration_seconds.labels(operation=operation).time():
                    result, completion = await self.client(
                        model=model,
                        messages=messages,
                        response_model=response_model,
                        max_retries=2,
                        fallbacks=[self.fallback_model] if self.fallback_model else None,
                    ), None
                    # Note: instructor returns the Pydantic model directly.
                    # To get token usage, use litellm callbacks or instructor hooks.

                llm_api_calls_total.labels(operation=operation, status="success").inc()
                span.set_status(StatusCode.OK)
                return result

            except Exception as e:
                llm_api_calls_total.labels(operation=operation, status="error").inc()
                span.set_status(StatusCode.ERROR, str(e))
                span.record_exception(e)
                raise

    async def parse_sms(self, raw_text: str, bank: str) -> ParsedSMS | None:
        """Parse an SMS into structured transaction data. Returns None if not a transaction."""
        result = await self._call(
            messages=[
                {"role": "system", "content": SMS_PARSER_SYSTEM_PROMPT},
                {"role": "user", "content": f"Bank: {bank}\nSMS: {raw_text}"},
            ],
            response_model=ParsedSMS,
            operation="sms_parse",
        )
        if not result.is_transaction:
            return None
        return result

    async def parse_statement(self, text: str, bank_format: str) -> StatementParseResult:
        """Parse statement text into structured transactions + metadata."""
        return await self._call(
            messages=[
                {"role": "system", "content": STATEMENT_PARSER_SYSTEM_PROMPT},
                {"role": "user", "content": f"Bank: {bank_format}\n\n{text}"},
            ],
            response_model=StatementParseResult,
            operation="statement_parse",
        )

    async def normalize_merchant(self, merchant_raw: str) -> NormalizedMerchant:
        """Map a raw merchant string to a clean name + category."""
        return await self._call(
            messages=[
                {"role": "system", "content": MERCHANT_NORMALIZE_PROMPT},
                {"role": "user", "content": merchant_raw},
            ],
            response_model=NormalizedMerchant,
            operation="merchant_normalize",
        )

    async def match_merchants(self, pairs: list) -> list[MerchantMatchResult]:
        """Given pairs of merchant names, determine if they're the same business."""
        pairs_text = "\n".join(
            f"Pair {i+1}: A=\"{p.a}\" B=\"{p.b}\"" for i, p in enumerate(pairs))
        response = await self._call(
            messages=[
                {"role": "system", "content": MERCHANT_MATCH_PROMPT},
                {"role": "user", "content": pairs_text},
            ],
            response_model=MerchantMatchResponse,
            operation="merchant_match",
        )
        return response.results
```

**Token tracking with Instructor + LiteLLM:**

Instructor returns the Pydantic model directly, not the raw completion. To track tokens and cost, use LiteLLM's callback system:

```python
# In __init__:
litellm.success_callback = [self._on_success]

def _on_success(self, kwargs, completion_response, start_time, end_time):
    usage = completion_response.usage
    llm_tokens_total.labels(direction="input").inc(usage.prompt_tokens)
    llm_tokens_total.labels(direction="output").inc(usage.completion_tokens)
    # LiteLLM provides cost per call
    cost = litellm.completion_cost(completion_response=completion_response)
    # Store in span or metric
```

**Per-operation model routing (optional):**

```python
# app/config.py
class Settings(BaseSettings):
    LLM_MODEL: str = "anthropic/claude-haiku-4-5-20251001"       # default
    LLM_MODEL_STATEMENT: str | None = None                        # override for statements
    LLM_FALLBACK_MODEL: str | None = None

    # Provider API keys — LiteLLM reads from env:
    # ANTHROPIC_API_KEY, GEMINI_API_KEY, OPENAI_API_KEY
    # No key needed for ollama/*

# In LiteLLMClient:
async def parse_statement(self, text, bank_format):
    return await self._call(
        ...,
        model_override=settings.LLM_MODEL_STATEMENT,  # uses Sonnet if configured, else default
    )
```

```python
# app/integrations/pdf.py
class PDFExtractor:
    """pdfplumber wrapper for statement text extraction."""

    @traced("pdf_extract")
    def extract_text(self, file_path: str, password: str | None = None) -> str:
        ...
```

**The dependency chain:**
```
Your code → Instructor (structured Pydantic output) → LiteLLM (provider routing) → Anthropic/Gemini/OpenAI/Ollama
```

**Why this stack:**
- **Instructor** eliminates all json.loads() fragility. You define a Pydantic model, you get a Pydantic model back. If the LLM returns garbage, Instructor auto-retries with the validation error in the prompt. Works across every provider.
- **LiteLLM** eliminates vendor lock-in. Switch providers by changing one config string. Fallback chains are built in. Token counting is normalized.
- **Together** they give you typed, validated, provider-agnostic LLM outputs with zero parsing code in your application layer.
```

### How Temporal activities wire it all together

```python
# app/temporal/activities/reconciliation.py
from app.queries.transaction_queries import TransactionQueries
from app.commands.transaction_commands import TransactionCommands
from app.domain.matching import exact_match

@activity.defn
async def pass1_exact_match(card_id: UUID, month: date) -> int:
    async with get_session() as session:
        queries = TransactionQueries(session)
        commands = TransactionCommands(session)

        # Query: load data
        alerts = await queries.unmatched_by_card(card_id, month, source="alert")
        statements = await queries.unmatched_by_card(card_id, month, source="statement")

        # Domain: pure algorithm
        matches = exact_match(alerts, statements)

        # Command: persist results
        for m in matches:
            await commands.match(MatchInput(
                statement_id=m.statement_id, alert_id=m.alert_id, confidence=m.confidence))

        await session.commit()
        reconciliation_matches_total.labels(pass_name="exact").inc(len(matches))
        return len(matches)
```

### Rules

- Commands: class per entity. Methods are verbs: `create`, `match`, `unmatch`, `dispute`, `close`.
- Queries: class per entity. Methods describe what they return: `by_card`, `unmatched`, `check_dedup`.
- Domain: pure functions grouped by concern. No classes needed — just functions in a module.
- Integrations: class per external system with a Protocol for mocking.
- A command method NEVER calls another command class. The Temporal activity (or router) orchestrates multiple commands in a single session/transaction.
- A query method NEVER modifies data.
- Domain functions NEVER access the database or external APIs.
- Commands and queries receive a session via `__init__`. The caller manages session lifecycle.
- Temporal activities are the glue: query → domain → command. Each activity is 5-15 lines.

### Testing each layer

- **Domain tests**: no mocks, no DB. Pass data in, assert output. Fastest tests.
- **Command tests**: real test DB (testcontainers). Call method, query DB to verify write.
- **Query tests**: real test DB seeded with fixtures. Call method, assert returned rows.
- **Integration tests**: mock the HTTP client. Verify prompt construction and response parsing.
- **Activity tests**: mock commands/queries/domain. Verify wiring.
- **Workflow tests**: Temporal test environment. Verify activity ordering and error handling.

---

## Part 3: Coding guidelines

### Python standards
- Python 3.12+, type hints on all function signatures, no `Any`
- async/await for all I/O
- Pydantic v2 for all inputs/outputs
- SQLAlchemy 2.0 async
- Alembic for migrations
- Decimal for money, never float
- UUID7 for PKs (time-sortable)
- Timestamps UTC, convert to IST at API layer only

### Interfaces
- Every integration has a Protocol. `LLMClientProtocol`, etc. Tests inject mocks.
- Commands and queries don't need Protocols — they operate on a session passed via __init__.
- Domain functions don't need Protocols — they're pure functions, tested directly.

### Error handling
- Hierarchy: `AppError` → `ValidationError`, `NotFoundError`, `ConflictError`, `ExternalServiceError`, `MonthLockedError`
- Services raise domain exceptions. Routers catch and map to HTTP codes.
- Haiku: max 2 retries, exponential backoff 1s/2s.
- Temporal activities: retry per activity type (parse: 3, reconcile: 2, save: 1).
- DB: explicit transactions, savepoints for bulk.

### Testing
- Domain: unit tests, no mocks, no DB. Pure input/output assertions. Fastest.
- Commands: integration tests with real test DB (testcontainers). Verify writes.
- Queries: integration tests with seeded test DB. Verify returned data.
- Integrations: unit tests with mocked HTTP client. Verify prompt construction and response parsing.
- Temporal workflows: test with WorkflowEnvironment. Verify activity ordering.
- Temporal activities: mock commands/queries/domain. Verify wiring.
- API endpoints: happy path + error path per endpoint.
- Fixtures via factory_boy.
- Naming: `test_{class}_{method}_{scenario}_{outcome}`
- 80% coverage on commands/, queries/, domain/, integrations/.

---

## Part 4: Observability instrumentation

### 4.1 Prometheus metrics (app/observability/metrics.py)

```python
from prometheus_client import Counter, Histogram, Gauge

# ── Ingestion ──
sms_received_total = Counter(
    'ccrecon_sms_received_total', 'Raw SMS saved to inbox',
    ['status'])  # status: accepted, rejected_auth, rejected_timestamp

email_alerts_received_total = Counter(
    'ccrecon_email_alerts_received_total', 'Email alerts ingested',
    ['status'])  # status: queued, skipped_duplicate, skipped_sms_exists

keyword_filter_total = Counter(
    'ccrecon_keyword_filter_total', 'Keyword filter results',
    ['result'])  # result: passed, rejected

# ── LLM API ──
llm_api_calls_total = Counter(
    'ccrecon_llm_api_calls_total', 'LLM API calls',
    ['operation', 'status'])
    # operation: sms_parse, statement_parse, merchant_normalize, merchant_match
    # status: success, error, timeout, retry

llm_api_duration_seconds = Histogram(
    'ccrecon_llm_api_duration_seconds', 'LLM call duration',
    ['operation'],
    buckets=[0.1, 0.25, 0.5, 1.0, 2.0, 5.0, 10.0])

llm_tokens_total = Counter(
    'ccrecon_llm_tokens_total', 'Tokens consumed',
    ['direction'])  # input, output

# ── Transactions ──
transactions_created_total = Counter(
    'ccrecon_transactions_created_total', 'Transactions created',
    ['source', 'transaction_type'])

transactions_deduplicated_total = Counter(
    'ccrecon_transactions_deduplicated_total', 'Duplicate transactions skipped',
    ['source'])

# ── Reconciliation ──
reconciliation_runs_total = Counter(
    'ccrecon_reconciliation_runs_total', 'Reconciliation runs',
    ['trigger'])  # statement_upload, manual, orphan_link

reconciliation_matches_total = Counter(
    'ccrecon_reconciliation_matches_total', 'Matches by pass',
    ['pass_name'])  # exact, fuzzy_date, ai_merchant, alias_cache

reconciliation_duration_seconds = Histogram(
    'ccrecon_reconciliation_duration_seconds', 'Full reconciliation duration',
    buckets=[0.5, 1, 2, 5, 10, 30])

# ── Ownership ──
ownership_auto_assigned_total = Counter(
    'ccrecon_ownership_auto_total', 'Auto-assigned by rule',
    ['method'])  # bank_charge, refund_inherit, rule, recurring

ownership_manual_labeled_total = Counter(
    'ccrecon_ownership_manual_total', 'Manual labels by user')

ownership_rule_coverage = Gauge(
    'ccrecon_ownership_rule_coverage_ratio', 'Fraction of txns auto-labeled',
    ['card_last4'])

# ── Review ──
transactions_needing_review = Gauge(
    'ccrecon_txns_needing_review', 'Txns needing review',
    ['card_last4'])

# ── Summary ──
summary_computations_total = Counter(
    'ccrecon_summary_computations_total', 'Summary computations',
    ['trigger'])  # cron, manual, reconciliation

months_closed_total = Counter('ccrecon_months_closed_total', 'Months closed')
months_reopened_total = Counter('ccrecon_months_reopened_total', 'Months reopened')

# ── Merchant normalization ──
merchant_cache_hits_total = Counter('ccrecon_merchant_cache_hits', 'Alias cache hits')
merchant_cache_misses_total = Counter('ccrecon_merchant_cache_misses', 'Alias cache misses')

# ── CDC / Kafka ──
kafka_events_consumed_total = Counter(
    'ccrecon_kafka_events_consumed_total', 'CDC events consumed',
    ['table', 'operation'])  # table: processing_inbox, operation: INSERT

kafka_consumer_lag = Gauge(
    'ccrecon_kafka_consumer_lag', 'Consumer lag (messages behind)')

kafka_event_processing_duration = Histogram(
    'ccrecon_kafka_event_processing_seconds', 'Event to workflow start duration',
    buckets=[0.01, 0.05, 0.1, 0.5, 1.0])
```

### 4.2 OpenTelemetry tracing (app/observability/tracing.py)

```python
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.instrumentation.sqlalchemy import SQLAlchemyInstrumentor
from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor

def setup_tracing(service_name: str):
    """Call once at startup in each process (api, worker, consumer)."""
    provider = TracerProvider(resource=Resource.create({"service.name": service_name}))
    provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter()))
    trace.set_tracer_provider(provider)

# Auto-instrumentation: adds spans for every FastAPI request, every SQL query,
# every outbound HTTP call (to Haiku API)
def instrument_app(app):
    FastAPIInstrumentor.instrument_app(app)
    SQLAlchemyInstrumentor().instrument(engine=engine.sync_engine)
    HTTPXClientInstrumentor().instrument()

tracer = trace.get_tracer("ccrecon")

# ── Decorator for traced operations ──
def traced(operation_name: str):
    """Decorator that wraps a function in a trace span with attributes."""
    def decorator(func):
        @functools.wraps(func)
        async def wrapper(*args, **kwargs):
            with tracer.start_as_current_span(operation_name) as span:
                for key, value in kwargs.items():
                    if isinstance(value, (str, int, float, bool)):
                        span.set_attribute(f"ccrecon.{key}", value)
                try:
                    result = await func(*args, **kwargs)
                    span.set_status(StatusCode.OK)
                    return result
                except Exception as e:
                    span.set_status(StatusCode.ERROR, str(e))
                    span.record_exception(e)
                    raise
        return wrapper
    return decorator

# Usage in integrations:
class LiteLLMClient:
    @traced("llm_parse_sms")
    async def parse_sms(self, raw_text: str, bank: str) -> ParsedSMS | None:
        span = trace.get_current_span()
        span.set_attribute("ccrecon.bank", bank)
        span.set_attribute("ccrecon.sms_length", len(raw_text))

        result = await self._call(...)

        span.set_attribute("ccrecon.confidence", result.confidence)
        span.set_attribute("ccrecon.merchant_raw", result.merchant_name)
        # Token tracking handled by LiteLLM callback (see integrations/llm.py)
        return result
```

**What gets auto-instrumented (zero code):**
- Every FastAPI HTTP request (path, method, status, duration)
- Every SQLAlchemy query (statement, duration)
- Every outbound HTTP call to LLM provider (URL, status, duration)
- Every Temporal workflow and activity (via TracingInterceptor)

**What needs manual spans (the `@traced` decorator or explicit `with tracer.start_as_current_span`):**
- Business logic decisions (keyword filter result, ownership chain decision, reconciliation pass results)
- Attributes that add business context (bank name, merchant, confidence score, match count)

### 4.3 Structured logging (app/observability/logging.py)

```python
import structlog
from opentelemetry import trace

def add_trace_context(logger, method_name, event_dict):
    """Inject trace_id and span_id into every log line."""
    span = trace.get_current_span()
    ctx = span.get_span_context()
    if ctx.is_valid:
        event_dict["trace_id"] = format(ctx.trace_id, "032x")
        event_dict["span_id"] = format(ctx.span_id, "016x")
    return event_dict

def setup_logging():
    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,  # picks up request_id
            add_trace_context,                         # adds trace_id, span_id
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso"),
            structlog.processors.JSONRenderer(),
        ]
    )

logger = structlog.get_logger()

# Usage throughout the codebase:

# In webhook:
logger.info("sms_received", sender=sender, body_length=len(body), inbox_id=str(inbox_id))

# In keyword filter:
logger.info("keyword_filter", result="passed", keywords_found=["spent", "Rs"],
            has_amount=True, has_card=True)

# In Haiku parser:
logger.info("sms_parsed", bank="HDFC", card_last4="4521", amount="486.00",
            merchant_raw="SWIGGY", confidence=0.95, duration_ms=340,
            input_tokens=270, output_tokens=100)

# In reconciliation:
logger.info("reconciliation_complete", card_id=str(card_id), month="2026-05",
            exact_matches=12, fuzzy_matches=3, ai_matches=1,
            statement_only=2, sms_only=1, duration_ms=890)

# In ownership:
logger.info("ownership_attributed", transaction_id=str(txn_id),
            method="rule", merchant="Swiggy", owner="self",
            rule_confirmed=True, match_count=5)

# In Kafka consumer:
logger.info("cdc_event_received", table="processing_inbox", operation="INSERT",
            inbox_id=str(inbox_id), lag_ms=45)
```

**Every log line includes** (via processors):
- `timestamp` (ISO 8601 UTC)
- `level` (info, warning, error)
- `trace_id` and `span_id` (from OpenTelemetry — click a log line in Grafana → jump to its trace)
- `request_id` (from contextvars, set by middleware)
- All business context fields passed explicitly

**Correlation:** trace_id links logs → traces → metrics. In Grafana: see a spike in `llm_api_duration_seconds` → exemplar links to a trace → trace shows which activity was slow → logs for that trace_id show the exact SMS that caused it.

---

## Part 5: CDC with Debezium and Kafka

### How it works

1. Webhook saves raw data to `processing_inbox` table (a simple INSERT).
2. Debezium is configured as a Postgres source connector watching the `processing_inbox` table.
3. Debezium reads Postgres WAL (logical replication) and publishes INSERT events to Kafka topic `ccrecon.public.processing_inbox`.
4. Kafka consumer process reads from the topic.
5. Consumer inspects the event, determines the source_type (sms or email_alert), and starts the appropriate Temporal workflow.

### Debezium connector config

```json
{
  "name": "ccrecon-inbox-connector",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "database.hostname": "postgres",
    "database.port": "5432",
    "database.user": "ccrecon",
    "database.password": "${POSTGRES_PASSWORD}",
    "database.dbname": "ccrecon",
    "topic.prefix": "ccrecon",
    "table.include.list": "public.processing_inbox",
    "plugin.name": "pgoutput",
    "slot.name": "ccrecon_inbox_slot",
    "publication.name": "ccrecon_inbox_pub",
    "transforms": "unwrap",
    "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
    "transforms.unwrap.drop.tombstones": "true"
  }
}
```

Only watches `processing_inbox`. Minimal overhead — one table, INSERT-only events.

### Kafka consumer (app/kafka/consumer.py)

```python
# Simplified structure
async def consume():
    consumer = AIOKafkaConsumer(
        "ccrecon.public.processing_inbox",
        bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
        group_id="ccrecon-workflow-starter",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
    )
    await consumer.start()
    try:
        async for msg in consumer:
            event = json.loads(msg.value)
            await route_event(event)
            await consumer.commit()
    finally:
        await consumer.stop()
```

### Event router (app/kafka/event_router.py)

```python
async def route_event(event: dict):
    inbox_id = event["id"]
    source_type = event["source_type"]

    with tracer.start_as_current_span("route_cdc_event") as span:
        span.set_attribute("inbox_id", inbox_id)
        span.set_attribute("source_type", source_type)

        kafka_events_consumed_total.labels(
            table="processing_inbox", operation="INSERT").inc()

        if source_type == "sms":
            await temporal_client.start_workflow(
                SMSIngestionWorkflow.run, inbox_id,
                id=f"sms-{inbox_id}", task_queue="cc-recon")
        elif source_type == "email_alert":
            await temporal_client.start_workflow(
                EmailAlertIngestionWorkflow.run, inbox_id,
                id=f"email-{inbox_id}", task_queue="cc-recon")

        logger.info("workflow_started", inbox_id=inbox_id, source_type=source_type)
```

### Why CDC instead of starting workflows directly from the webhook

- **Decoupling.** The webhook doesn't know Temporal exists. It saves data. Period.
- **Reliability.** If Temporal is down, the data is safely in Postgres. When Temporal recovers, the Kafka consumer replays unprocessed events.
- **Auditability.** Every raw message is persisted before any processing. You can replay from Kafka or from the database.
- **Extensibility.** Need to add another consumer later (analytics, archival)? Add another Kafka consumer group. No webhook changes.

---

## Part 6: Database schema

### Table: banks

```sql
CREATE TABLE banks (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name TEXT NOT NULL,
    short_name TEXT NOT NULL UNIQUE,
    statement_format TEXT,
    alert_from_email TEXT,
    statement_from_email TEXT,
    statement_subject_pattern TEXT,
    statement_password_pattern TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

### Table: bank_sender_ids

```sql
CREATE TABLE bank_sender_ids (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    bank_id UUID NOT NULL REFERENCES banks(id),
    sender_id TEXT NOT NULL,
    is_active BOOLEAN NOT NULL DEFAULT true,
    auto_learned BOOLEAN NOT NULL DEFAULT false,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE(sender_id)
);
CREATE INDEX idx_bank_sender_active ON bank_sender_ids (sender_id) WHERE is_active = true;
```

### Table: family_members

```sql
CREATE TABLE family_members (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name TEXT NOT NULL,
    relationship TEXT NOT NULL,
    is_active BOOLEAN NOT NULL DEFAULT true,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

### Table: cards

```sql
CREATE TABLE cards (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    card_name TEXT NOT NULL,
    bank_id UUID NOT NULL REFERENCES banks(id),
    last4 CHAR(4) NOT NULL,
    card_network TEXT NOT NULL,
    billing_cycle_day INT NOT NULL CHECK (billing_cycle_day BETWEEN 1 AND 31),
    payment_due_day INT NOT NULL CHECK (payment_due_day BETWEEN 1 AND 31),
    owner_id UUID NOT NULL REFERENCES family_members(id),
    card_color TEXT NOT NULL DEFAULT '#2563EB',
    is_active BOOLEAN NOT NULL DEFAULT true,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE(bank_id, last4)
);
```

### Table: processing_inbox

```sql
CREATE TABLE processing_inbox (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    source_type TEXT NOT NULL,
    sender TEXT NOT NULL,
    body TEXT NOT NULL,
    received_at TIMESTAMPTZ NOT NULL,
    device_id TEXT,
    workflow_id TEXT,
    status TEXT NOT NULL DEFAULT 'received',
    error_message TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_inbox_status ON processing_inbox (status) WHERE status IN ('received', 'processing');
```

### Table: transactions

```sql
CREATE TYPE transaction_type AS ENUM (
    'debit', 'credit', 'refund', 'fee', 'interest',
    'annual_fee', 'reward_redemption', 'gst', 'emi', 'reversal');
CREATE TYPE transaction_source AS ENUM ('sms', 'statement', 'email_alert', 'manual');
CREATE TYPE reconciliation_status AS ENUM (
    'unmatched', 'matched', 'statement_only', 'sms_only', 'disputed', 'orphaned');
CREATE TYPE split_type_enum AS ENUM ('full', 'shared');

CREATE TABLE transactions (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    card_id UUID REFERENCES cards(id),
    card_last4_raw CHAR(4),
    bank_id_raw UUID REFERENCES banks(id),
    amount DECIMAL(10,2) NOT NULL,
    merchant_raw TEXT NOT NULL,
    merchant_clean TEXT,
    category TEXT,
    transaction_date DATE NOT NULL,
    transaction_type transaction_type NOT NULL,
    source transaction_source NOT NULL,
    owner_id UUID REFERENCES family_members(id),
    split_type split_type_enum,
    reconciliation_status reconciliation_status NOT NULL DEFAULT 'unmatched',
    matched_transaction_id UUID REFERENCES transactions(id),
    linked_transaction_id UUID REFERENCES transactions(id),
    raw_text TEXT NOT NULL,
    confidence_score FLOAT DEFAULT 1.0,
    needs_review BOOLEAN NOT NULL DEFAULT false,
    is_bank_charge BOOLEAN NOT NULL DEFAULT false,
    inbox_id UUID REFERENCES processing_inbox(id),
    notes TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_txn_card_date ON transactions (card_id, transaction_date);
CREATE INDEX idx_txn_card_status_source ON transactions (card_id, reconciliation_status, source);
CREATE INDEX idx_txn_needs_review ON transactions (needs_review, card_id) WHERE needs_review = true;
CREATE INDEX idx_txn_orphaned ON transactions (card_last4_raw, bank_id_raw) WHERE card_id IS NULL;
CREATE UNIQUE INDEX idx_txn_dedup_sms ON transactions (card_id, amount, transaction_date, merchant_raw) WHERE source = 'sms';
CREATE UNIQUE INDEX idx_txn_dedup_statement ON transactions (card_id, amount, transaction_date, merchant_raw) WHERE source = 'statement';
CREATE UNIQUE INDEX idx_txn_dedup_email_alert ON transactions (card_id, amount, transaction_date, merchant_raw) WHERE source = 'email_alert';
```

### Table: transaction_splits

```sql
CREATE TABLE transaction_splits (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    transaction_id UUID NOT NULL REFERENCES transactions(id) ON DELETE CASCADE,
    family_member_id UUID NOT NULL REFERENCES family_members(id),
    ratio DECIMAL(3,2) NOT NULL CHECK (ratio > 0 AND ratio <= 1),
    amount DECIMAL(10,2) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE(transaction_id, family_member_id)
);
CREATE INDEX idx_splits_member ON transaction_splits (family_member_id);
```

### Table: ownership_rules

```sql
CREATE TABLE ownership_rules (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    merchant_pattern TEXT NOT NULL UNIQUE,
    default_owner_id UUID NOT NULL REFERENCES family_members(id),
    default_split_type split_type_enum NOT NULL DEFAULT 'full',
    is_recurring BOOLEAN NOT NULL DEFAULT false,
    expected_amount DECIMAL(10,2),
    amount_tolerance DECIMAL(3,2) DEFAULT 0.10,
    match_count INT NOT NULL DEFAULT 0,
    confirmed BOOLEAN NOT NULL DEFAULT false,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

### Table: ownership_rule_splits

```sql
CREATE TABLE ownership_rule_splits (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    rule_id UUID NOT NULL REFERENCES ownership_rules(id) ON DELETE CASCADE,
    family_member_id UUID NOT NULL REFERENCES family_members(id),
    ratio DECIMAL(3,2) NOT NULL CHECK (ratio > 0 AND ratio <= 1),
    UNIQUE(rule_id, family_member_id)
);
```

### Table: merchant_aliases

```sql
CREATE TABLE merchant_aliases (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    merchant_raw TEXT NOT NULL UNIQUE,
    merchant_clean TEXT NOT NULL,
    category TEXT NOT NULL,
    sub_category TEXT,
    is_recurring BOOLEAN NOT NULL DEFAULT false,
    hit_count INT NOT NULL DEFAULT 0,
    confirmed BOOLEAN NOT NULL DEFAULT false,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_merchant_aliases_clean ON merchant_aliases (merchant_clean);
```

### Table: monthly_summaries

```sql
CREATE TYPE summary_status AS ENUM ('draft', 'complete');
CREATE TABLE monthly_summaries (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    card_id UUID NOT NULL REFERENCES cards(id),
    month DATE NOT NULL,
    total_billed DECIMAL(10,2) NOT NULL DEFAULT 0,
    total_purchases DECIMAL(10,2) NOT NULL DEFAULT 0,
    total_refunds DECIMAL(10,2) NOT NULL DEFAULT 0,
    total_bank_charges DECIMAL(10,2) NOT NULL DEFAULT 0,
    total_rewards DECIMAL(10,2) NOT NULL DEFAULT 0,
    amount_self DECIMAL(10,2) NOT NULL DEFAULT 0,
    amount_others DECIMAL(10,2) NOT NULL DEFAULT 0,
    amount_shared_self_portion DECIMAL(10,2) NOT NULL DEFAULT 0,
    you_pay DECIMAL(10,2) NOT NULL DEFAULT 0,
    status summary_status NOT NULL DEFAULT 'draft',
    last_computed_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE(card_id, month)
);
```

### Table: statement_imports

```sql
CREATE TABLE statement_imports (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    card_id UUID NOT NULL REFERENCES cards(id),
    month DATE NOT NULL,
    file_path TEXT,
    payment_due_date DATE,
    total_amount_due DECIMAL(10,2),
    minimum_amount_due DECIMAL(10,2),
    billing_period_start DATE,
    billing_period_end DATE,
    transactions_parsed INT,
    imported_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE(card_id, month)
);
```

### Table: email_configs

```sql
CREATE TYPE email_config_type AS ENUM ('statement', 'transaction_alert');
CREATE TABLE email_configs (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    card_id UUID NOT NULL REFERENCES cards(id),
    config_type email_config_type NOT NULL,
    from_address TEXT NOT NULL,
    subject_pattern TEXT NOT NULL,
    gmail_label TEXT,
    attachment_pattern TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE(card_id, config_type)
);
```

### Table: processed_emails

```sql
CREATE TABLE processed_emails (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    message_id TEXT NOT NULL UNIQUE,
    email_config_id UUID NOT NULL REFERENCES email_configs(id),
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

### Transaction locking trigger

```sql
CREATE OR REPLACE FUNCTION prevent_locked_transaction_update()
RETURNS TRIGGER AS $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM monthly_summaries
        WHERE card_id = OLD.card_id
          AND month = date_trunc('month', OLD.transaction_date)::date
          AND status = 'complete'
    ) THEN
        RAISE EXCEPTION 'Cannot modify transaction in a closed month';
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_prevent_locked_txn
    BEFORE UPDATE ON transactions
    FOR EACH ROW EXECUTE FUNCTION prevent_locked_transaction_update();
```

---

## Part 7: Temporal workflows

Identical to previous plan. Five workflows, each defined with activities, retry policies, and timeouts. The only change is **how they start**: the Kafka consumer starts them (not the webhook directly).

**Workflow 1: SMSIngestionWorkflow** — 9 activities: load_raw → keyword_filter → parse_sms → lookup_card → dedup → cross_source_dedup → normalize_merchant → attribute_ownership → save_transaction

**Workflow 2: EmailAlertIngestionWorkflow** — same as SMS but source='email_alert' and cross-source dedup is active

**Workflow 3: StatementProcessingWorkflow** — 6 activities: extract_pdf → parse_with_haiku → extract_metadata → save_import → dedup_and_save_lines → trigger_reconciliation (child workflow)

**Workflow 4: ReconciliationWorkflow** — 9 activities: load_sets → separate_bank_charges → pass1_exact → pass2_fuzzy → pass3_ai → link_refunds → bucket_remaining → run_ownership → trigger_summary (child workflow)

**Workflow 5: SummaryComputationWorkflow** — 4 activities: check_month_status → aggregate → compute_ownership_breakdown → upsert_summary

Each activity wraps command/query calls:
- Read activities call queries
- Write activities call commands
- Orchestration activities call services (which call commands + queries)

Temporal TracingInterceptor auto-creates spans for every workflow + activity execution.

---

## Part 8: Keyword filter

```python
# app/domain/keyword_filter.py
import re
from app.observability.metrics import keyword_filter_total
from app.observability.tracing import traced

TRANSACTION_KEYWORDS = [
    r'\bspent\b', r'\bdebited\b', r'\bcredited\b', r'\bcharged\b',
    r'\btransaction\b', r'\bpurchase\b', r'\brefund\b', r'\breversed\b',
    r'\bEMI\b', r'\bpayment\b', r'\bwithdraw', r'\btransfer\b',
]
AMOUNT_PATTERNS = [r'Rs\.?\s*[\d,]+\.?\d*', r'INR\s*[\d,]+\.?\d*', r'₹\s*[\d,]+\.?\d*']
CARD_PATTERNS = [r'XX\d{4}', r'x{2}\d{4}', r'ending\s+\d{4}', r'\*{4}\d{4}']
EXCLUDE_PATTERNS = [r'\bOTP\b', r'\bpassword\b', r'\bPIN\b', r'\bCVV\b', r'\bverification\b']

@traced("keyword_filter")
def is_likely_transaction(text: str) -> bool:
    for pat in EXCLUDE_PATTERNS:
        if re.search(pat, text, re.IGNORECASE):
            keyword_filter_total.labels(result="rejected").inc()
            return False
    has_keyword = any(re.search(kw, text, re.IGNORECASE) for kw in TRANSACTION_KEYWORDS)
    has_amount = any(re.search(ap, text) for ap in AMOUNT_PATTERNS)
    has_card = any(re.search(cp, text, re.IGNORECASE) for cp in CARD_PATTERNS)
    if (has_keyword and has_amount) or (has_amount and has_card):
        keyword_filter_total.labels(result="passed").inc()
        return True
    keyword_filter_total.labels(result="rejected").inc()
    return False
```

---

## Part 9: All flows

### Flow overview

**Core flows (async, Temporal-managed):**
1. SMS ingestion (webhook → CDC → Temporal)
2. Email alert ingestion (IMAP → CDC → Temporal)
3. Statement processing (upload → Temporal)
4. Reconciliation (triggered by statement, manual, or orphan link)
5. Ownership attribution (called within flows 1-4 and UI flows)
6. Summary computation (triggered by reconciliation, cron, or manual)

**Recovery flows:**
7. Orphaned transaction recovery (user adds card)

**UI-driven flows (API → commands/queries → optional Temporal):**
8. Manual match
9. Un-match
10. Bulk ownership labeling
11. Split adjustment
12. Mark as recurring
13. Dispute / investigate
14. Month close
15. Reopen month
16. Add card with orphan resolution

---

### Flow 1: SMS ingestion

**Trigger:** Android app POSTs to POST /webhook/sms

**Webhook handler (thin — no business logic):**
1. Validate bearer token from Authorization header. Invalid → 401.
2. Validate X-Timestamp header is within 5 minutes. Stale → 400.
3. Command: `InboxCommands.save_raw_sms(sender, body, timestamp, device_id)` → inbox_id. One INSERT, nothing else.
4. Return 202 `{status: "accepted", inbox_id: uuid}`. Response in <50ms.
5. Debezium captures the INSERT on processing_inbox via Postgres WAL → publishes to Kafka topic → Kafka consumer reads event → starts SMSIngestionWorkflow with inbox_id.

**Temporal SMSIngestionWorkflow activities (in order):**

1. **load_raw_message** → query: `InboxQueries.get_message(inbox_id)` → raw_text, sender. Retry: 1. Failure → mark inbox 'failed'.

2. **keyword_filter** → domain: `keyword_filter.is_likely_transaction(raw_text)` → bool. Local regex, no DB, no API. Checks for transaction keywords (spent, debited, credited, charged, refund, EMI, etc.) + amount patterns (Rs, INR, ₹) + card patterns (XX1234, ending 1234). Also checks EXCLUDE patterns (OTP, password, PIN). If false → command: update inbox status to 'filtered', end workflow. No retry needed — deterministic.

3. **parse_sms** → integration: `LiteLLMClient.parse_sms(raw_text, bank)` → ParsedSMS | None. Instructor enforces Pydantic model. If result is None (not a transaction — Haiku determined it's a balance alert or promo) → command: update inbox to 'filtered', end workflow. If confidence < 0.5 → set needs_review flag. Retry: 3 attempts, 2s/4s/8s backoff. Timeout: 10s per attempt.

4. **lookup_card** → query: `CardQueries.by_last4(bank_id, card_last4)` → Card | None. If no match → transaction will be saved as orphaned (card_id=null, card_last4_raw and bank_id_raw preserved). Retry: 1.

5. **check_dedup** → query: `TransactionQueries.check_dedup(card_id, amount, date, merchant_raw, source='sms')` → bool. If true (duplicate) → command: update inbox to 'completed' with note 'duplicate', end workflow. Retry: 1.

6. **normalize_merchant** → query: `MerchantQueries.get_alias(merchant_raw)`. Cache hit → use cached merchant_clean + category (increment hit_count). Cache miss → integration: `LiteLLMClient.normalize_merchant(merchant_raw)` → NormalizedMerchant → command: `MerchantCommands.save_alias(merchant_raw, result)`. Retry: 2 (covers Haiku fallback).

7. **attribute_ownership** → query: load card, linked purchase (if refund), ownership rule. Domain: `ownership.evaluate_chain(txn_data, card, linked_purchase, rule, recurring_applied)` → OwnershipDecision. If decision says apply → command: `OwnershipCommands.update_ownership(...)`. If shared → also inserts transaction_splits with precomputed amounts. If needs_review → sets needs_review=true, owner_id=null. Retry: 1.

8. **save_transaction** → command: `TransactionCommands.create(...)` → CreateTransactionResult. If orphaned, sets card_id=null, card_last4_raw, bank_id_raw, reconciliation_status='orphaned'. Command: update inbox to 'completed'. Retry: 2.

9. **auto_learn_sender_id** → query: check if sender exists in bank_sender_ids. If not → command: `MerchantCommands.auto_learn_sender_id(sender, bank_id)` with auto_learned=true. No retry needed — best effort.

**Edge cases:**
- International currency SMS (e.g. "USD 49.99"): Haiku extracts currency. Amount stored as-is with currency in notes. Statement will show INR conversion — reconciliation matches on INR amount from statement.
- Truncated merchant (banks truncate at 20 chars): Haiku extracts what's available. Merchant normalization handles mapping of partial names.
- Duplicate SMS (network retry): dedup check in activity 5 catches it. Second POST returns 202 (webhook doesn't know it's a dup — that's detected async), workflow ends cleanly.
- SMS for a card you just got (not in system yet): saved as orphaned. Dashboard notification appears. When you add the card, orphans auto-link (Flow 16).
- Haiku timeout: Temporal retries activity 3 automatically (3 attempts). If all fail, workflow fails, inbox marked 'failed', Grafana alert fires.
- Two identical transactions same day (two ₹486 Swiggy orders): both pass dedup because timestamp differs in raw_text. Both saved as separate transactions.

**Test cases:**
- `test_webhook_sms_returns_202_accepted`
- `test_webhook_sms_invalid_token_returns_401`
- `test_webhook_sms_stale_timestamp_returns_400`
- `test_webhook_sms_saves_to_inbox`
- `test_workflow_sms_keyword_filter_passes_transaction`
- `test_workflow_sms_keyword_filter_rejects_otp`
- `test_workflow_sms_keyword_filter_rejects_promo`
- `test_workflow_sms_parse_success`
- `test_workflow_sms_parse_low_confidence_flags_review`
- `test_workflow_sms_parse_returns_null_for_non_transaction`
- `test_workflow_sms_unknown_card_creates_orphan`
- `test_workflow_sms_duplicate_skipped`
- `test_workflow_sms_merchant_cache_hit`
- `test_workflow_sms_merchant_cache_miss_calls_llm`
- `test_workflow_sms_ownership_rule_applied`
- `test_workflow_sms_no_rule_flags_review`
- `test_workflow_sms_auto_learns_sender_id`
- `test_workflow_sms_haiku_timeout_retries`

---

### Flow 2: Email alert ingestion

**Trigger:** IMAP fetcher (cron every 30 minutes) finds transaction alert emails.

**IMAP fetcher (separate scheduled Temporal workflow or cron):**
1. Connect to Gmail IMAP with app-specific password.
2. Search for emails matching email_configs with config_type='transaction_alert'.
3. For each matching email not in processed_emails:
   - Command: `InboxCommands.save_raw_email_alert(from_address, body, timestamp)` → inbox_id.
   - Command: save message_id to processed_emails.
   - Debezium captures INSERT → Kafka → consumer starts EmailAlertIngestionWorkflow.

**Temporal EmailAlertIngestionWorkflow — identical to SMS workflow except:**
- source = 'email_alert' instead of 'sms'
- Activity 5 includes **cross-source dedup**: query: `TransactionQueries.check_cross_source(card_id, amount, date)`. If matching SMS row exists within ±1 day → skip (SMS already captured this transaction). This prevents double-counting when banks send both SMS and email for the same transaction.
- Sender is email from_address, not SMS sender ID.

**Edge cases:**
- HDFC sends both SMS and email for every transaction: cross-source dedup in activity 5 catches the email alert and skips it.
- Email arrives before SMS (rare): email alert is processed first. When SMS arrives later, the SMS dedup check (same-source) passes (different source), but the transaction is already saved. The SMS workflow creates a second row, which reconciliation later matches to the same statement line — or same-source dedup catches it if card+amount+date+merchant match.
- Email already processed (IMAP re-delivers): processed_emails table prevents re-processing.

**Test cases:**
- `test_email_alert_ingestion_processes_new_email`
- `test_email_alert_skipped_when_sms_exists`
- `test_email_alert_already_processed_skipped`
- `test_email_alert_imap_connection_failure_retries`

---

### Flow 3: Statement processing

**Trigger:** User uploads PDF via POST /upload/statement, or IMAP fetcher finds statement email with PDF attachment.

**Upload handler (thin):**
1. Validate bearer token. Validate file type (PDF/CSV) and size (max 10MB). Accept card_id and month as form fields.
2. Store file to temp path.
3. Start StatementProcessingWorkflow directly via Temporal client (no CDC — this is a user-initiated action, not a raw message that needs CDC decoupling).
4. Return 202 `{status: "processing", workflow_id: id}`.

**Temporal StatementProcessingWorkflow activities:**

1. **extract_pdf_text** → integration: `PDFExtractor.extract_text(file_path, password)`. Password resolved from banks.statement_password_pattern template (e.g. "{dob_ddmmyyyy}" → "15061990", "{last4}{dob_ddmmyyyy}" → "452115061990"). If password fails → workflow ends with 'needs_manual_password' status — dashboard shows "enter PDF password for this statement." Identifies transaction table section — skips headers, T&Cs, contact info. Retry: 1.

2. **parse_statement** → integration: `LiteLLMClient.parse_statement(text, bank_format)` → StatementParseResult. Instructor enforces Pydantic model. Returns list of ParsedStatementLine + metadata (payment_due_date, total_amount_due, etc.). For large statements, chunks by page. Retry: 3 attempts, 2s/4s/8s. Timeout: 30s per attempt (statements are larger than SMS).

3. **save_statement_import** → command: `SummaryCommands.save_statement_import(card_id, month, metadata)`. Upserts into statement_imports table. If payment_due_day differs from card's stored value → command: update card.payment_due_day. Retry: 1.

4. **dedup_and_save_lines** → for each parsed line: query: `TransactionQueries.check_dedup(card_id, amount, date, merchant_raw, source='statement')`. Skip if duplicate (prevents double-upload). For non-duplicates: domain: normalize merchant (cache + LLM). Tag bank charges: if transaction_type in (fee, interest, annual_fee, gst, reward_redemption) → set is_bank_charge=true. Command: `TransactionCommands.create(...)` per line. Returns count of saved vs skipped. Retry: 2 (entire batch, with savepoints for partial rollback).

5. **trigger_reconciliation** → starts ReconciliationWorkflow as a child workflow for this card + month. No retry needed — Temporal handles child workflow lifecycle.

**Edge cases:**
- Password-protected PDF: password_template from banks table resolved with card.last4, stored DOB. If fails → workflow ends with status for manual password entry.
- Page-break split rows: Haiku instructed to merge incomplete rows at page boundaries.
- International transactions: extract INR billed amount (what you actually pay). Foreign amount stored in notes.
- EMI breakdown: Haiku identifies as transaction_type='emi', extracts installment amount, not original purchase amount.
- Double upload of same statement: same-source dedup index prevents duplicate rows. Second upload creates zero new transactions.
- CSV upload instead of PDF: skip pdfplumber, parse CSV directly (pandas or csv module), send to Haiku for structuring if format is non-standard.
- Statement with only bank charges (closing a card with just annual fee): all lines are is_bank_charge=true, reconciliation auto-matches them.

**Test cases:**
- `test_upload_statement_returns_202`
- `test_upload_statement_rejects_oversized_file`
- `test_upload_statement_rejects_invalid_type`
- `test_workflow_statement_extracts_text_from_pdf`
- `test_workflow_statement_handles_password_protected_pdf`
- `test_workflow_statement_password_failure_sets_status`
- `test_workflow_statement_parses_hdfc_format`
- `test_workflow_statement_parses_icici_format`
- `test_workflow_statement_detects_bank_charges`
- `test_workflow_statement_extracts_metadata`
- `test_workflow_statement_updates_payment_due_day`
- `test_workflow_statement_double_upload_deduped`
- `test_workflow_statement_triggers_reconciliation`
- `test_workflow_statement_handles_emi_rows`

---

### Flow 4: Reconciliation

**Trigger:** Child workflow from statement processing (automatic), manual trigger via API, after orphan linking.

**ReconciliationWorkflow activities:**

**Activity 1: load_transaction_sets(card_id, month)**
- Query: `TransactionQueries.unmatched_by_card(card_id, month, source='alert')` → alert set (source IN ('sms', 'email_alert'), status IN ('unmatched', 'sms_only'))
- Query: `TransactionQueries.unmatched_by_card(card_id, month, source='statement')` → statement set (source = 'statement', status IN ('unmatched', 'statement_only'))
- Why sms_only is loaded: on re-runs (after corrections), previously bucketed sms_only rows get another chance to match against updated statement data. Only 'matched' and 'disputed' are excluded.
- Retry: 1.

**Activity 2: separate_bank_charges(statement_set)**
- Removes is_bank_charge=true rows from statement set.
- Command: set their status='matched' (they're inherently valid, no SMS expected).
- Command: `OwnershipCommands.update_ownership(txn_id, card.owner_id, 'full')` — bank charges always belong to card owner.
- Returns: bank_charges_count, remaining_statement_set.
- Retry: 1.

**Activity 3: pass1_exact_match(alert_set, statement_set)**
- Domain: `matching.exact_match(alerts, statements)` → list[MatchCandidate]
- Match on: card_id + amount (exact Decimal) + transaction_date (exact).
- One match → candidate returned with confidence=1.0.
- Multiple matches (e.g. two ₹486 Swiggy orders same day): domain function compares merchant_raw substring. If one alert's merchant substring-matches the statement's merchant, prefer that. Still ambiguous → take earliest (by created_at), flag others needs_review=true.
- Command: `TransactionCommands.match(statement_id, alert_id, confidence)` for each candidate. Sets matched_transaction_id on both rows, status='matched'.
- Remove matched rows from pools.
- Retry: 1.

**Activity 4: pass2_fuzzy_date_match(remaining_alerts, remaining_statements)**
- Domain: `matching.fuzzy_date_match(alerts, statements, max_days=3)` → list[MatchCandidate]
- Same amount, date within ±3 days.
- Confidence: domain: `matching.score_confidence(date_diff)` → ±1=0.9, ±2=0.8, ±3=0.7.
- Multiple candidates at same date distance: prefer merchant substring match → closest date → earliest timestamp.
- Confidence < 0.85 → candidate also gets needs_review=true.
- Command: match each candidate.
- Retry: 1.

**Activity 5: pass3_ai_merchant_match(remaining_alerts, remaining_statements)**
- For remaining pairs with same amount (any date):
  - First: query: `MerchantQueries.get_alias(merchant_raw)` for both sides. If both map to the same merchant_clean → match with confidence=0.9 without calling LLM. Increment reconciliation_matches_total with label 'alias_cache'.
  - Remaining: batch integration: `LiteLLMClient.match_merchants(pairs)` → list[MerchantMatchResult]. Instructor enforces MerchantMatchResponse Pydantic model.
  - Confidence ≥ 0.85 → command: match. Command: `MerchantCommands.save_alias()` for the new mapping.
  - Confidence 0.5–0.85 → command: match but also set needs_review=true.
  - Confidence < 0.5 → no match.
- Retry: 2 (LLM call may fail).

**Activity 6: link_refunds(card_id, month)**
- Query: all rows with transaction_type IN ('refund', 'credit', 'reversal') for this card+month.
- For each refund, domain: `refund_linking.find_match(refund, purchases)`:
  - Same card + same/similar merchant_clean (exact match first, then substring).
  - Full refund: amounts match exactly.
  - Partial refund: refund amount < purchase amount + same merchant.
  - Refund date must be AFTER purchase date.
  - Multiple candidates: prefer exact amount match, then closest date.
  - Ambiguous: flag needs_review.
- Command: `TransactionCommands.link_refund(refund_id, purchase_id)` — sets linked_transaction_id.
- Linked refunds inherit purchase ownership (if purchase already has owner).
- Retry: 1.

**Activity 7: bucket_remaining(remaining_alerts, remaining_statements)**
- Command: remaining unmatched statement rows → status='statement_only'.
- Command: remaining unmatched alert rows → status='sms_only'.
- Retry: 1.

**Activity 8: run_ownership_on_new(card_id, month)**
- Query: all transactions for this card+month that are newly matched or statement_only and have owner_id=null.
- For each: run ownership attribution (domain decision → command apply). Same logic as Flow 5.
- Retry: 1.

**Activity 9: trigger_summary(card_id, month)**
- Start SummaryComputationWorkflow as child workflow.

**Edge cases:**
- Two identical amounts on same day (two ₹486 Swiggy orders): exact match finds two candidates. Merchant tiebreaker resolves if merchant names differ. If identical → first matched, second flagged needs_review.
- Posting delay (SMS says May 10, statement says May 12): fuzzy date match in pass 2 catches this with confidence 0.8.
- Corporate name vs brand name (BUNDL TECHNOLOGIES vs SWIGGY): alias cache or LLM match in pass 3.
- Refund with different amount than purchase (partial refund): refund_linking handles partial matches.
- Reconciliation run twice (idempotent): previously matched rows excluded. Re-running on unchanged data produces same result.
- Statement line with no matching SMS (subscription charge, no SMS sent): stays as statement_only for user review.

**Test cases:**
- `test_reconcile_exact_match_links_both_rows`
- `test_reconcile_exact_match_multiple_same_amount_resolves`
- `test_reconcile_fuzzy_date_plus_one_day_confidence_09`
- `test_reconcile_fuzzy_date_plus_three_days_confidence_07`
- `test_reconcile_fuzzy_date_low_confidence_flags_review`
- `test_reconcile_ai_match_via_alias_cache_no_llm`
- `test_reconcile_ai_match_via_llm_high_confidence`
- `test_reconcile_ai_match_low_confidence_flags_review`
- `test_reconcile_ai_match_below_threshold_no_match`
- `test_reconcile_bank_charges_separated_and_auto_owned`
- `test_reconcile_refund_linked_full`
- `test_reconcile_refund_linked_partial`
- `test_reconcile_refund_ambiguous_flags_review`
- `test_reconcile_statement_only_flagged`
- `test_reconcile_sms_only_flagged`
- `test_reconcile_idempotent_rerun`
- `test_reconcile_rerun_picks_up_sms_only_rows`
- `test_reconcile_triggers_summary_computation`

---

### Flow 5: Ownership attribution

**Trigger:** Called as an activity within ingestion workflows (Flow 1, 2) and reconciliation (Flow 4). Also called when user manually labels a transaction (UI flows).

**Decision chain (domain: `ownership.evaluate_chain()` — first match wins):**

1. **Bank charge?** → is_bank_charge=true → returns OwnershipDecision(method="bank_charge", owner=card.owner_id, split="full"). Command applies it. Done.

2. **Linked refund?** → linked_transaction_id not null → query: get linked purchase. If purchase has owner → returns OwnershipDecision(method="refund_inherit", owner=purchase.owner, split=purchase.split). Command copies ownership + splits (recalculated for refund amount). If purchase has NO owner (also needs_review) → returns OwnershipDecision(method="needs_review"). Both stay unattributed until purchase is labeled (then propagation in learning loop handles it). Done.

3. **Ownership rule exists?** → query: `OwnershipQueries.get_rule(merchant_clean)`. Exact match first, then case-insensitive ILIKE. Prefer confirmed=true, highest match_count. If rule found → returns OwnershipDecision(method="rule", owner=rule.default_owner_id, split=rule.default_split_type). Command applies + inserts transaction_splits if shared. Command: `OwnershipCommands.increment_rule(rule_id)`. If match_count reaches 3 → set confirmed=true. Done.

4. **Recurring rule with amount check?** → if rule.is_recurring=true AND rule.expected_amount is set:
   - Query: `OwnershipQueries.check_recurring_applied(card_id, month, merchant_clean)` — has this recurring rule already been applied this month?
   - Amount within tolerance (abs(txn.amount - expected) / expected <= tolerance) AND not already applied → returns OwnershipDecision(method="recurring", owner=rule.owner). Auto-accept.
   - Amount outside tolerance → returns OwnershipDecision(method="needs_review", reason="Rule expects ₹130, charge is ₹2,500").
   - Already applied once this month → returns OwnershipDecision(method="needs_review", reason="Possible duplicate recurring charge").
   Done.

5. **No rule → needs_review.** Returns OwnershipDecision(method="needs_review", owner=null). Command sets needs_review=true.

**Learning loop (triggered when user manually labels a transaction via PUT /api/transactions/{id}/owner):**

1. Command: `OwnershipCommands.update_ownership(transaction_id, owner_id, split_type, splits)`. Sets owner, clears needs_review. If shared → deletes old transaction_splits, inserts new with precomputed amounts.

2. Query: `OwnershipQueries.get_rule(merchant_clean)`:
   - Rule exists AND agrees (same owner, same split) → command: increment_rule. Confirm at ≥3.
   - Rule exists AND disagrees (different owner or split) → command: update rule to user's choice, reset match_count=1, confirmed=false.
   - No rule exists → command: `OwnershipCommands.save_rule(merchant, owner, split, splits_template)`. Creates rule + ownership_rule_splits if shared. match_count=1.

3. Propagate to same merchant: query: find all OTHER transactions in same month with same merchant_clean AND needs_review=true. For each → command: update_ownership with same owner/split. Does NOT touch already-labeled transactions with different ownership.

4. Propagate to linked refunds: query: find all transactions with linked_transaction_id pointing to this transaction AND owner_id=null. For each → command: copy ownership.

5. Start SummaryComputationWorkflow for this card+month.

**Edge cases:**
- Swiggy is usually "self" but spouse ordered once on your card: user overrides to "spouse" for that one transaction. Rule stays as "self" because the override only updates the rule if it's a pattern change. One-off overrides don't change rules (handled by the split adjustment flow, Flow 11, which explicitly does NOT update rules).
- BigBasket is shared 50/50 but parents visited and one order was 100% theirs: user changes that specific transaction to "parent/full". Rule stays 50/50. Next BigBasket order auto-assigns as shared 50/50.
- New merchant never seen before: no rule → needs_review. User labels it. Rule created. Next time auto-assigns.
- Refund for a purchase that hasn't been labeled yet: both stay needs_review. When user labels the purchase, propagation auto-labels the refund too.

**Test cases:**
- `test_ownership_bank_charge_auto_assigned`
- `test_ownership_linked_refund_inherits_owner`
- `test_ownership_linked_refund_unattributed_purchase_stays_null`
- `test_ownership_rule_applied_exact_match`
- `test_ownership_rule_applied_ilike_match`
- `test_ownership_rule_confirmed_at_3`
- `test_ownership_no_rule_flags_review`
- `test_ownership_recurring_within_tolerance_accepted`
- `test_ownership_recurring_outside_tolerance_flagged`
- `test_ownership_recurring_duplicate_same_month_flagged`
- `test_ownership_manual_creates_rule`
- `test_ownership_manual_updates_existing_rule`
- `test_ownership_manual_disagreement_resets_count`
- `test_ownership_manual_propagates_same_merchant`
- `test_ownership_manual_does_not_touch_existing_labels`
- `test_ownership_manual_propagates_to_linked_refunds`
- `test_ownership_shared_creates_splits_with_correct_amounts`
- `test_ownership_triggers_summary_recomputation`

---

### Flow 6: Summary computation

**Trigger:** Child workflow from reconciliation, daily cron (midnight IST), manual refresh from dashboard.

**SummaryComputationWorkflow activities:**

1. **check_month_status** → query: `SummaryQueries.month_status(card_id, month)`. If status='complete' → end workflow (don't recompute closed months). Retry: 1.

2. **aggregate_transactions** → query: SQL aggregation on transactions table for card+month:
   - total_purchases = SUM(amount) WHERE transaction_type = 'debit'
   - total_refunds = SUM(amount) WHERE transaction_type IN ('refund', 'credit', 'reversal')
   - total_bank_charges = SUM(amount) WHERE is_bank_charge = true AND transaction_type NOT IN ('reward_redemption')
   - total_rewards = SUM(amount) WHERE transaction_type = 'reward_redemption'
   - total_billed = total_purchases - total_refunds + total_bank_charges - total_rewards
   Retry: 1.

3. **compute_ownership_breakdown** → query: join transactions + transaction_splits for card+month:
   - amount_self = SUM(t.amount) WHERE owner=self AND split='full' + SUM(ts.amount) WHERE ts.member=self (from shared txns)
   - amount_others = SUM(t.amount) WHERE owner!=self AND split='full'
   - amount_shared_self_portion = SUM(ts.amount) WHERE ts.member=self (shared only)
   - you_pay = amount_self + amount_shared_self_portion + total_bank_charges - total_rewards
   Retry: 1.

4. **upsert_summary** → command: `SummaryCommands.upsert(card_id, month, totals, ownership)`. INSERT ON CONFLICT (card_id, month) DO UPDATE. Sets last_computed_at=now(). Retry: 1.

**Cron schedule:** A Temporal scheduled workflow runs daily at midnight IST. For each active card, starts a SummaryComputationWorkflow if the current month's status is 'draft'.

**Test cases:**
- `test_summary_correct_totals`
- `test_summary_handles_shared_splits`
- `test_summary_handles_refund_deduction`
- `test_summary_bank_charges_added_to_self`
- `test_summary_rewards_deducted`
- `test_summary_skips_closed_month`
- `test_summary_cron_triggers_for_all_active_cards`
- `test_summary_upsert_updates_existing`

---

### Flow 7: Orphaned transaction recovery

**Trigger:** User adds a new card via POST /api/cards.

1. Command: `CardCommands.create(card_name, bank_id, last4, ...)` → card_id.
2. Query: `TransactionQueries.orphaned(card_last4=last4, bank_id=bank_id)` → list of orphaned transactions.
3. If orphans found: return preview to UI `{card_id, orphans_found: 3, orphan_preview: [{amount, merchant, date}, ...]}`.
4. On user confirmation: command: `CardCommands.link_orphans(card_id, orphan_ids)` → UPDATE card_id on each orphaned transaction.
5. For each linked transaction: run ownership attribution (domain decision → command apply).
6. For each distinct month affected: start ReconciliationWorkflow.

**Test cases:**
- `test_orphan_recovery_links_transactions`
- `test_orphan_recovery_no_orphans`
- `test_orphan_recovery_triggers_reconciliation_per_month`
- `test_orphan_recovery_wrong_bank_not_linked`
- `test_orphan_recovery_preview_returned`

---

### Flow 8: Manual match (UI-driven)

**Trigger:** User clicks "match manually" on a statement-only transaction.

**Steps:**
1. Frontend: GET `/api/cards/{card_id}/transactions?month=YYYY-MM&status=sms_only` to fetch candidate SMS-only rows for the modal.
2. User selects one.
3. Frontend: PUT `/api/transactions/{statement_txn_id}/reconcile` with `{action: "match", match_with: sms_txn_id}`.
4. Router validates. Then:
   - Query: verify both transactions exist and are on the same card. Different cards → 400.
   - Query: verify neither is already matched. Already matched → 409.
   - Query: verify month is not closed. Closed → 403 MonthLockedError.
   - Command: `TransactionCommands.match(statement_id, alert_id, confidence=1.0)`. Sets matched_transaction_id on both, status='matched'.
   - If merchant names differ: command: `MerchantCommands.save_alias(statement_merchant_raw, alert_merchant_clean)`. Saves mapping for future reconciliation.
   - Run ownership attribution on the now-matched row if it was unattributed.
   - Start SummaryComputationWorkflow.

**Test cases:**
- `test_manual_match_links_rows`
- `test_manual_match_saves_alias_when_names_differ`
- `test_manual_match_rejects_different_cards`
- `test_manual_match_rejects_already_matched`
- `test_manual_match_rejects_closed_month`
- `test_manual_match_runs_ownership_attribution`

---

### Flow 9: Un-match (UI-driven)

**Trigger:** User clicks "unmatch" on a matched transaction pair.

**Steps:**
1. Frontend: PUT `/api/transactions/{txn_id}/reconcile` with `{action: "unmatch"}`.
2. Router validates:
   - Query: verify transaction exists and has matched_transaction_id. Not matched → 400.
   - Query: verify month not closed → 403 if closed.
3. Command: `TransactionCommands.unmatch(txn_id)`. Clears matched_transaction_id on BOTH rows. Statement-source row → status='statement_only'. Alert-source row → status='sms_only'.
4. Start SummaryComputationWorkflow.

**Test cases:**
- `test_unmatch_separates_pair`
- `test_unmatch_rejects_unmatched_row`
- `test_unmatch_rejects_closed_month`
- `test_unmatch_sets_correct_status_per_source`

---

### Flow 10: Bulk ownership labeling (UI-driven)

**Trigger:** User labels a transaction on the dashboard. System automatically propagates to same merchant.

**Steps:**
1. User updates ownership on one transaction via PUT `/api/transactions/{id}/owner`.
2. Backend runs the learning loop (Flow 5): updates transaction, creates/updates rule, propagates.
3. Query: count other transactions in same month with same merchant_clean + needs_review=true.
4. If count > 0: auto-applies same ownership to all of them via commands.
5. Response includes `{applied: true, propagated_count: N, merchant: "Swiggy"}`.
6. Frontend shows toast: "Applied to 4 other Swiggy transactions."
7. Does NOT touch already-labeled transactions with different ownership. If 3 Swiggy txns are labeled "spouse" and user labels a 4th as "self", only the unlabeled ones change.

**Test cases:**
- `test_bulk_label_propagates_to_same_merchant`
- `test_bulk_label_does_not_touch_already_labeled`
- `test_bulk_label_response_includes_count`
- `test_bulk_label_creates_rule`

---

### Flow 11: Split adjustment (UI-driven)

**Trigger:** User changes a transaction's split ratio or switches between full/shared.

**Steps:**
1. Frontend: PUT `/api/transactions/{id}/owner` with `{owner_id, split_type: "shared", splits: [{family_member_id, ratio}, ...]}`.
2. Router validates: query verify month not closed → 403. Validate ratios sum to 1.0 → 400 if not.
3. Command: `OwnershipCommands.update_ownership(txn_id, owner_id, split_type, splits)`. Deletes old transaction_splits, inserts new with precomputed amounts (ratio × transaction.amount).
4. This is a **ONE-OFF override** — does NOT update the ownership_rule for this merchant. The rule keeps its default split. Only the learning loop in Flow 5 (labeling a needs_review transaction) updates rules.
5. Start SummaryComputationWorkflow.

**Test cases:**
- `test_split_shared_to_full_deletes_splits`
- `test_split_full_to_shared_creates_splits`
- `test_split_ratio_validation_rejects_bad_sum`
- `test_split_does_not_change_ownership_rule`
- `test_split_recomputes_amounts_correctly`
- `test_split_rejects_closed_month`

---

### Flow 12: Mark as recurring (UI-driven)

**Trigger:** User clicks "known recurring" on a statement-only transaction.

**Steps:**
1. Frontend: PUT `/api/transactions/{id}/reconcile` with `{action: "mark_recurring"}`.
2. Command: `TransactionCommands.mark_recurring(txn_id)` — sets reconciliation_status='matched'.
3. Run ownership attribution (may auto-assign if rule exists).
4. Command: `OwnershipCommands.save_rule(merchant_clean, owner, split, is_recurring=true, expected_amount=txn.amount, amount_tolerance=0.10)`. Creates or updates rule.
5. **Next month auto-accept logic:** when a statement-only transaction arrives for this merchant:
   - Query: get_rule → is_recurring=true, expected_amount set.
   - Domain: check amount within tolerance (±10%).
   - Query: check_recurring_applied → has this rule already fired this month?
   - Within tolerance AND not applied → auto-accept (set status='matched', apply ownership).
   - Outside tolerance → flag needs_review ("Rule expects ₹130, charge is ₹2,500").
   - Already applied once this month → flag needs_review ("Possible duplicate recurring charge").

**Test cases:**
- `test_mark_recurring_creates_rule_with_amount`
- `test_mark_recurring_updates_existing_rule`
- `test_recurring_auto_accepts_next_month_within_tolerance`
- `test_recurring_flags_amount_outside_tolerance`
- `test_recurring_flags_duplicate_same_month`
- `test_recurring_tolerance_handles_minor_price_change`

---

### Flow 13: Dispute / investigate (UI-driven)

**Trigger:** User clicks "investigate" on an unrecognized transaction.

**Steps:**
1. Frontend: PUT `/api/transactions/{id}/reconcile` with `{action: "dispute"}`.
2. Command: `TransactionCommands.dispute(txn_id, notes="Flagged for investigation")`. Sets reconciliation_status='disputed', needs_review=true.
3. Dashboard shows disputed transactions in a separate "disputed" section.
4. Resolution options:
   - **"It's valid"**: PUT `/api/transactions/{id}/reconcile` with `{action: "resolve_valid"}`. User assigns owner via PUT /owner. Command: status back to 'matched', needs_review cleared.
   - **"Mark as reversed"**: PUT `/api/transactions/{id}/reconcile` with `{action: "resolve_reversed"}`. Command: transaction_type='reversal'. Amount excluded from totals in summary computation.
   - **"Still investigating"**: no action, stays in disputed.

**Test cases:**
- `test_dispute_sets_status`
- `test_dispute_resolve_valid_assigns_owner`
- `test_dispute_resolve_reversed_excludes_from_totals`
- `test_dispute_rejects_closed_month`

---

### Flow 14: Month close (UI-driven)

**Trigger:** User clicks "close month" on the dashboard.

**Steps:**
1. Frontend: POST `/api/summary/{card_id}/close?month=YYYY-MM`.
2. Query: `TransactionQueries.needs_review_count(card_id, month)`. If count > 0 → return `{warning: "5 transactions still need review", unreviewed_count: 5, can_override: true}`.
3. If user confirms (sends `force=true`) or no warnings: command: `SummaryCommands.close_month(card_id, month)`. Sets monthly_summaries.status='complete', completed_at=now().
4. Database trigger `trg_prevent_locked_txn` now blocks ALL UPDATEs on transactions in this card+month. Any attempt returns Postgres exception.
5. API layer catches the exception and returns 403 MonthLockedError.

**Test cases:**
- `test_close_succeeds_when_all_reviewed`
- `test_close_warns_on_unreviewed`
- `test_close_override_with_unreviewed`
- `test_closed_month_blocks_transaction_ownership_update`
- `test_closed_month_blocks_transaction_reconcile_update`
- `test_closed_month_blocks_split_adjustment`

---

### Flow 15: Reopen month (UI-driven)

**Trigger:** User clicks "reopen" on a closed month.

**Steps:**
1. Frontend: POST `/api/summary/{card_id}/reopen?month=YYYY-MM`.
2. Command: `SummaryCommands.reopen_month(card_id, month)`. Sets status='draft', completed_at=null.
3. Log the reopen event (who, when) for audit trail.
4. Transactions become editable again (trigger no longer blocks updates).

**Test cases:**
- `test_reopen_unlocks_transactions`
- `test_reopen_logs_audit_event`
- `test_reopen_allows_subsequent_edits`

---

### Flow 16: Add card with orphan resolution (UI-driven)

**Trigger:** User adds a new card via settings.

**Steps:**
1. Frontend: POST `/api/cards` with card details.
2. Command: create card (see Flow 7 step 1).
3. Query: check for orphans (see Flow 7 step 2).
4. If orphans found: API returns `{card_id, orphans_found: 3, orphan_preview: [{amount: 486, merchant: "SWIGGY", date: "2026-05-12"}, ...]}`.
5. Frontend shows confirmation dialog with orphan preview.
6. User confirms → POST `/api/cards/{card_id}/link-orphans` with `{orphan_ids: [...]}`.
7. Command: link orphans + run attribution + start ReconciliationWorkflow (see Flow 7 steps 4-6).
8. User declines → card created, orphans unchanged.
9. Frontend navigates to the new card's transaction view.

**Test cases:**
- `test_add_card_returns_orphan_preview`
- `test_add_card_confirms_linking_runs_attribution`
- `test_add_card_confirms_linking_triggers_reconciliation`
- `test_add_card_declines_linking_orphans_unchanged`
- `test_add_card_no_orphans_clean_creation`

---

## Part 10: API endpoints

```
PUBLIC (bearer token required):
  POST /webhook/sms            → command: save_raw_sms → 202
  POST /upload/statement       → start workflow → 202

PRIVATE (Twingate only):
  GET  /api/cards                                  → query
  POST /api/cards                                  → command + query orphans
  GET  /api/cards/{id}/transactions?month=YYYY-MM  → query
  PUT  /api/transactions/{id}/owner                → command
  PUT  /api/transactions/{id}/reconcile            → command
  GET  /api/summary?month=YYYY-MM                  → query
  POST /api/summary/{card_id}/close?month=YYYY-MM  → query + command
  POST /api/summary/{card_id}/reopen?month=YYYY-MM → command
  POST /api/reconcile/{card_id}?month=YYYY-MM      → start workflow
  GET  /health                                     → health check
  GET  /metrics                                    → Prometheus metrics
```

---

## Part 11: Infra additions for CDC

The infra plan (01-infrastructure-plan.md) needs these additions to the Helm chart:

**Kafka (KRaft mode, no Zookeeper):**
- Image: bitnami/kafka:3.9
- Single broker, KRaft mode (combined controller + broker)
- Resource limits: requests 384Mi/250m, limits 512Mi/500m
- PVC: 5Gi (log retention, minimal — only CDC events)
- Log retention: 7 days (events are processed quickly, retention is just safety)

**Debezium (Kafka Connect):**
- Image: debezium/connect:2.7
- Resource limits: requests 192Mi/100m, limits 384Mi/250m
- Single connector watching processing_inbox table only
- Connector config deployed via init job or ConfigMap

**Kafka consumer (Deployment):**
- Image: cc-recon:{{ tag }} with cmd/kafka_consumer entrypoint
- Resource limits: requests 64Mi/50m, limits 128Mi/100m
- Same env as worker

**Updated memory budget:**
```
Previous total:                    ~3,574 MB
+ Kafka (KRaft):                     ~512 MB
+ Debezium:                          ~384 MB
+ Kafka consumer:                    ~128 MB
──────────────────────────────────────────────
New total:                         ~4,598 MB
Remaining on 8 GB:                 ~3,402 MB free
```

Still comfortable on CX32.
