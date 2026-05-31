import uuid
from decimal import Decimal

from pydantic import BaseModel
from sqlalchemy import delete
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.ownership_rule import OwnershipRule, OwnershipRuleSplit
from app.models.transaction import Transaction, TransactionSplit


class SplitEntry(BaseModel):
    family_member_id: uuid.UUID
    ratio: Decimal


class UpdateOwnershipInput(BaseModel):
    transaction_id: uuid.UUID
    owner_id: uuid.UUID
    split_type: str
    splits: list[SplitEntry] | None = None


class OwnershipCommands:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def update_ownership(self, input: UpdateOwnershipInput) -> None:
        txn = await self.session.get(Transaction, input.transaction_id)
        if not txn:
            return
        txn.owner_id = input.owner_id
        txn.split_type = input.split_type
        txn.needs_review = False

        await self.session.execute(
            delete(TransactionSplit).where(TransactionSplit.transaction_id == input.transaction_id)
        )
        if input.split_type == "shared" and input.splits:
            for s in input.splits:
                self.session.add(TransactionSplit(
                    transaction_id=input.transaction_id,
                    family_member_id=s.family_member_id,
                    ratio=s.ratio,
                    amount=(txn.amount * s.ratio).quantize(Decimal("0.01")),
                ))

    async def save_rule(
        self,
        merchant: str,
        owner_id: uuid.UUID,
        split_type: str,
        splits: list[SplitEntry] | None = None,
        is_recurring: bool = False,
        expected_amount: Decimal | None = None,
    ) -> OwnershipRule:
        from sqlalchemy import select
        result = await self.session.execute(
            select(OwnershipRule).where(OwnershipRule.merchant_pattern.ilike(merchant))
        )
        rule = result.scalar_one_or_none()

        if rule:
            if rule.default_owner_id == owner_id and rule.default_split_type.value == split_type:
                rule.match_count += 1
                if rule.match_count >= 3:
                    rule.confirmed = True
            else:
                rule.default_owner_id = owner_id
                rule.default_split_type = split_type
                rule.match_count = 1
                rule.confirmed = False
            if is_recurring:
                rule.is_recurring = True
                rule.expected_amount = expected_amount
        else:
            rule = OwnershipRule(
                merchant_pattern=merchant,
                default_owner_id=owner_id,
                default_split_type=split_type,
                is_recurring=is_recurring,
                expected_amount=expected_amount,
                match_count=1,
            )
            self.session.add(rule)
            await self.session.flush()

            if split_type == "shared" and splits:
                for s in splits:
                    self.session.add(OwnershipRuleSplit(
                        rule_id=rule.id,
                        family_member_id=s.family_member_id,
                        ratio=s.ratio,
                    ))

        await self.session.flush()
        return rule

    async def increment_rule(self, rule_id: uuid.UUID) -> None:
        rule = await self.session.get(OwnershipRule, rule_id)
        if rule:
            rule.match_count += 1
            if rule.match_count >= 3:
                rule.confirmed = True

    async def auto_learn_sender_id(self, sender: str, bank_id: uuid.UUID) -> None:
        from sqlalchemy import select
        from app.models.bank import BankSenderId
        result = await self.session.execute(
            select(BankSenderId).where(BankSenderId.sender_id == sender)
        )
        if not result.scalar_one_or_none():
            self.session.add(BankSenderId(
                bank_id=bank_id,
                sender_id=sender,
                auto_learned=True,
            ))
            await self.session.flush()
