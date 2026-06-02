import uuid

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.locale import Locale, Prompt


class PromptQueries:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def get_active(self, locale_id: uuid.UUID, prompt_key: str) -> str | None:
        result = await self.session.execute(
            select(Prompt.system_prompt)
            .where(
                Prompt.locale_id == locale_id,
                Prompt.prompt_key == prompt_key,
                Prompt.is_active.is_(True),
            )
            .order_by(Prompt.version.desc())
            .limit(1)
        )
        return result.scalar_one_or_none()

    async def get_default_locale_id(self) -> uuid.UUID | None:
        result = await self.session.execute(
            select(Locale.id).where(Locale.is_default.is_(True)).limit(1)
        )
        return result.scalar_one_or_none()

    async def get_prompt_with_fallback(self, locale_id: uuid.UUID | None, prompt_key: str) -> str | None:
        """Try locale prompt first, fall back to default locale."""
        if locale_id:
            prompt = await self.get_active(locale_id, prompt_key)
            if prompt:
                return prompt
        default_id = await self.get_default_locale_id()
        if default_id:
            return await self.get_active(default_id, prompt_key)
        return None
