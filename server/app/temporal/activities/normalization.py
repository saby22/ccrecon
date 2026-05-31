"""Merchant normalization activity — cache hit avoids LLM call."""

import uuid

from temporalio import activity

from app.commands.merchant_commands import MerchantCommands
from app.database import get_session
from app.integrations.llm import LiteLLMClient
from app.observability.logging import logger
from app.observability.metrics import merchant_cache_hits_total, merchant_cache_misses_total
from app.queries.merchant_queries import MerchantQueries


@activity.defn
async def normalize_merchant(merchant_raw: str) -> dict:
    """Returns {merchant_clean, category, sub_category}. Uses alias cache before LLM."""
    async with get_session() as session:
        queries = MerchantQueries(session)
        alias = await queries.get_alias(merchant_raw)

        if alias:
            merchant_cache_hits_total.inc()
            logger.info("merchant_cache_hit", merchant_raw=merchant_raw, merchant_clean=alias.merchant_clean)
            # Bump hit count
            alias.hit_count += 1
            await session.commit()
            return {"merchant_clean": alias.merchant_clean, "category": alias.category, "sub_category": alias.sub_category}

        merchant_cache_misses_total.inc()
        client = LiteLLMClient()
        result = await client.normalize_merchant(merchant_raw)
        logger.info("merchant_normalized", merchant_raw=merchant_raw, merchant_clean=result.merchant_clean)

        async with session.begin():
            cmd = MerchantCommands(session)
            await cmd.save_alias(
                merchant_raw=merchant_raw,
                merchant_clean=result.merchant_clean,
                category=result.category,
                sub_category=result.sub_category,
            )

        return {"merchant_clean": result.merchant_clean, "category": result.category, "sub_category": result.sub_category}
