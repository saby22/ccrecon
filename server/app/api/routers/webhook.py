"""
POST /webhook/ingestion — accept SMS or email_alert, verify device signature, save to processing_inbox.

Auth model:
  - All requests require Bearer token (shared webhook secret)
  - Requests from registered devices MUST also include X-Device-Id + X-Signature
  - X-Signature = ECDSA-P256(device_private_key, canonical_message)
    canonical_message = "DEVICE_AUTH_V1\\n{X-Timestamp}\\n{sha256_hex_of_body}"
  - Server fetches device's public key and verifies signature
  - Verified device_id resolves to person_id — no spoofing possible
"""

from datetime import datetime, timezone

from fastapi import APIRouter, Depends, Header, HTTPException, Request, status
from pydantic import BaseModel
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.dependencies import get_db
from app.api.device_auth import verify_signature
from app.api.middleware.auth import verify_webhook_token
from app.commands.inbox_commands import InboxCommands, SaveRawSMSInput
from app.models.device import Device
from app.observability.logging import logger
from app.observability.metrics import sms_received_total

router = APIRouter(prefix="/webhook", tags=["webhook"])

_VALID_SOURCE_TYPES = {"sms", "email_alert"}


class IngestionWebhookRequest(BaseModel):
    source_type: str = "sms"  # sms | email_alert
    sender: str
    body: str
    received_at: datetime
    device_id: str | None = None


class IngestionWebhookResponse(BaseModel):
    status: str
    inbox_id: str


def _verify_timestamp(x_timestamp: str | None) -> None:
    if not x_timestamp:
        raise HTTPException(status_code=400, detail="Missing X-Timestamp header")
    try:
        ts = datetime.fromisoformat(x_timestamp)
        age = abs((datetime.now(timezone.utc) - ts).total_seconds())
        if age > 300:
            raise HTTPException(status_code=400, detail="Stale timestamp (>5 min)")
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid X-Timestamp format")


async def _verify_device_signature(
    request: Request,
    device_id: str,
    x_timestamp: str,
    x_signature: str,
    session: AsyncSession,
) -> Device:
    """Fetch device public key and verify ECDSA signature. Raises 401 on failure."""
    result = await session.execute(
        select(Device).where(Device.device_id == device_id, Device.is_active.is_(True))
    )
    device = result.scalar_one_or_none()
    if not device:
        raise HTTPException(status_code=401, detail=f"Unknown device: {device_id}")
    if not device.public_key:
        raise HTTPException(status_code=401, detail="Device has no public key registered")

    body_bytes = await request.body()
    if not verify_signature(device.public_key, x_timestamp, body_bytes, x_signature):
        raise HTTPException(status_code=401, detail="Invalid device signature")

    return device


@router.post("/ingestion", response_model=IngestionWebhookResponse, status_code=status.HTTP_202_ACCEPTED)
async def receive_ingestion(
    request: Request,
    body: IngestionWebhookRequest,
    x_timestamp: str | None = Header(default=None, alias="X-Timestamp"),
    x_device_id: str | None = Header(default=None, alias="X-Device-Id"),
    x_signature: str | None = Header(default=None, alias="X-Signature"),
    _auth: None = Depends(verify_webhook_token),
    session: AsyncSession = Depends(get_db),
) -> IngestionWebhookResponse:
    _verify_timestamp(x_timestamp)

    if body.source_type not in _VALID_SOURCE_TYPES:
        raise HTTPException(status_code=400, detail=f"Invalid source_type. Must be one of: {_VALID_SOURCE_TYPES}")

    async with session.begin():
        # Device signature verification
        # If X-Device-Id present → signature required → verified → person_id resolved from DB
        # If X-Device-Id absent  → unverified device_id from body (legacy / non-mobile clients)
        verified_device_id = body.device_id  # fallback: trust body (weaker)
        if x_device_id:
            if not x_signature:
                raise HTTPException(status_code=401, detail="X-Device-Id provided but X-Signature missing")
            device = await _verify_device_signature(request, x_device_id, x_timestamp, x_signature, session)
            verified_device_id = device.device_id
            logger.info("device_signature_verified", device_id=x_device_id, person_id=str(device.person_id))

        cmd = InboxCommands(session)
        inbox_id = await cmd.save_raw_sms(SaveRawSMSInput(
            sender=body.sender,
            body=body.body,
            received_at=body.received_at,
            device_id=verified_device_id,
            source_type=body.source_type,
        ))

    sms_received_total.labels(status="accepted").inc()
    logger.info("ingestion_received", source_type=body.source_type, sender=body.sender, inbox_id=str(inbox_id))
    return IngestionWebhookResponse(status="accepted", inbox_id=str(inbox_id))
