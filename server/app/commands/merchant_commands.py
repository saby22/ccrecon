import uuid

from sqlalchemy.ext.asyncio import AsyncSession

from app.models.merchant_alias import MerchantAlias


class MerchantCommands:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def save_alias(
        self,
        merchant_raw: str,
        merchant_clean: str,
        category: str,
        sub_category: str | None = None,
        is_recurring: bool = False,
    ) -> MerchantAlias:
        from sqlalchemy import select
        result = await self.session.execute(
            select(MerchantAlias).where(MerchantAlias.merchant_raw == merchant_raw)
        )
        alias = result.scalar_one_or_none()
        if alias:
            alias.hit_count += 1
        else:
            alias = MerchantAlias(
                merchant_raw=merchant_raw,
                merchant_clean=merchant_clean,
                category=category,
                sub_category=sub_category,
                is_recurring=is_recurring,
            )
            self.session.add(alias)
        await self.session.flush()
        return alias

    async def auto_learn_sender_id(self, sender: str, bank_id: uuid.UUID) -> None:
        from sqlalchemy import select
        from app.models.bank import BankSenderId
        result = await self.session.execute(
            select(BankSenderId).where(BankSenderId.sender_id == sender)
        )
        if not result.scalar_one_or_none():
            self.session.add(BankSenderId(bank_id=bank_id, sender_id=sender, auto_learned=True))
            await self.session.flush()
