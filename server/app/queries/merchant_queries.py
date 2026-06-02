from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.merchant_alias import MerchantAlias


class MerchantQueries:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def get_alias(self, merchant_raw: str) -> MerchantAlias | None:
        result = await self.session.execute(
            select(MerchantAlias).where(MerchantAlias.merchant_raw == merchant_raw)
        )
        return result.scalar_one_or_none()
