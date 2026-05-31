from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.bank import Bank, BankSenderId
from app.models.merchant_alias import MerchantAlias


class MerchantQueries:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def get_alias(self, merchant_raw: str) -> MerchantAlias | None:
        result = await self.session.execute(
            select(MerchantAlias).where(MerchantAlias.merchant_raw == merchant_raw)
        )
        return result.scalar_one_or_none()

    async def lookup_bank_by_sender(self, sender_id: str) -> Bank | None:
        result = await self.session.execute(
            select(Bank)
            .join(BankSenderId, BankSenderId.bank_id == Bank.id)
            .where(BankSenderId.sender_id == sender_id, BankSenderId.is_active.is_(True))
        )
        return result.scalar_one_or_none()
