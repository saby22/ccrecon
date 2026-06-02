import os

# Set required env vars before any app module is imported.
# These are test-only values — never real credentials.
os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://ccrecon:localdev@localhost:5432/ccrecon_test")
os.environ.setdefault("DATABASE_SYNC_URL", "postgresql://ccrecon:localdev@localhost:5432/ccrecon_test")
os.environ.setdefault("ANTHROPIC_API_KEY", "test-key-not-real")
os.environ.setdefault("WEBHOOK_SECRET", "test-secret")

import asyncio
import uuid
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import AsyncGenerator

import pytest
import pytest_asyncio
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.models import Base
from app.models.bank import Bank, BankSenderId
from app.models.card import Card
from app.models.family_member import FamilyMember
from app.models.transaction import ReconciliationStatus, Transaction, TransactionSource, TransactionType

TEST_DB_URL = "postgresql+asyncpg://ccrecon:localdev@localhost:5432/ccrecon_test"


@pytest.fixture(scope="session")
def event_loop():
    loop = asyncio.new_event_loop()
    yield loop
    loop.close()


@pytest_asyncio.fixture(scope="session")
async def engine():
    e = create_async_engine(TEST_DB_URL, echo=False)
    async with e.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    yield e
    async with e.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
    await e.dispose()


@pytest_asyncio.fixture
async def session(engine) -> AsyncGenerator[AsyncSession, None]:
    factory = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    async with factory() as s:
        async with s.begin():
            yield s
        await s.rollback()


# ── Helpers ──

def make_bank(**kw) -> Bank:
    return Bank(id=uuid.uuid4(), name="HDFC Bank", short_name="HDFC", **kw)


def make_member(**kw) -> FamilyMember:
    return FamilyMember(id=uuid.uuid4(), name="Self", relationship="self", **kw)


def make_card(bank_id: uuid.UUID, owner_id: uuid.UUID, **kw) -> Card:
    return Card(
        id=uuid.uuid4(), card_name="HDFC Regalia", bank_id=bank_id,
        last4="1234", card_network="Visa", billing_cycle_day=25,
        payment_due_day=15, owner_id=owner_id, **kw
    )


def make_transaction(card_id: uuid.UUID, **kw) -> Transaction:
    defaults = dict(
        id=uuid.uuid4(), card_id=card_id, amount=Decimal("500.00"),
        merchant_raw="AMAZON", merchant_clean="Amazon", category="shopping",
        transaction_date=date(2025, 1, 15), transaction_type=TransactionType.debit,
        source=TransactionSource.sms,
        reconciliation_status=ReconciliationStatus.unmatched,
        raw_text="HDFC: Rs.500 at AMAZON", confidence_score=0.95,
    )
    return Transaction(**{**defaults, **kw})


@pytest_asyncio.fixture
async def bank(session):
    b = make_bank()
    session.add(b)
    await session.flush()
    return b


@pytest_asyncio.fixture
async def member(session):
    m = make_member()
    session.add(m)
    await session.flush()
    return m


@pytest_asyncio.fixture
async def card(session, bank, member):
    c = make_card(bank.id, member.id)
    session.add(c)
    await session.flush()
    return c
