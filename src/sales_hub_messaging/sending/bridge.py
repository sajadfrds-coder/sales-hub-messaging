"""⭐ بخش ۶ (بازیابی): پل بله ↔ پیامک — هیچ پاسخی به‌خاطر خرابی بله گم نشود.

قرارداد (سند بخش ۶ — «پل بله↔پیامک»):
  * وقتی آیتمِ «پاسخ مکالمه» روی بله با خطای قطعی (PermanentSendError:
    بلاک/غیرقابل‌ارسال/4xx) شکست می‌خورد، ارسال از طریق پیامک (SMS.ir)
    دوباره صف می‌شود — مشتری پاسخ را با شماره موبایلش می‌گیرد.
  * فقط وقتی مخاطب CRM شمارهٔ موبایل یکتا/قابل‌استفاده دارد؛ بدون شماره،
    پل انجام نمی‌شود (گم‌شدن مجدد ممنوع).
  * آیتم پل از همان دروازهٔ استاندارد ارسال (create_send_request) می‌گذرد —
    هیچ ارسال مستقیمی وجود ندارد؛ سابقهٔ CRM نیز در همان مسیر ثبت می‌شود.

دسترسی داده‌ای عمداً حداقلی است (SELECT ساده روی جداول موجود)؛ منطق
تصمیم (آیا پل بزنیم؟) در worker است، این ماژول فقط «چگونه» را می‌داند.
"""

from __future__ import annotations

import logging
from typing import Any

import asyncpg

from sales_hub_messaging.domain.enums import Channel, ConsentEventType
from sales_hub_messaging.sending.outbox import (
    TargetIn,
    create_send_request,
    register_contact,
)
from sales_hub_messaging.sending.outbox_queries import record_consent

logger = logging.getLogger(__name__)

#: طول متن پل پیامک — کوتاه نگه می‌داریم (کاهش کسر اعتبار پیامک).
BRIDGE_TEXT_MAX_CHARS = 300


def bridge_caption(caption: str) -> str:
    """متن پل: کوتاه + برچسب منبع — مشتری بداند این پاسخِ همان گفتگوی بله است."""
    body = (caption or "").strip()
    if not body:
        return ""
    shortened = body[:BRIDGE_TEXT_MAX_CHARS]
    if len(body) > BRIDGE_TEXT_MAX_CHARS:
        shortened = shortened.rstrip() + "…"
    return f"[پاسخ گفتگوی بله]\n{shortened}"


async def _mobile_for_identity(
    conn: asyncpg.Connection, tenant_id: str, crm_identity_id: str
) -> str | None:
    """موبایل نرمال‌شدهٔ پرونده در crm_contacts — خالی = بدون شماره."""
    row = await conn.fetchrow(
        """
        SELECT mobile_phone FROM crm_contacts
        WHERE tenant_id=$1::uuid AND crm_identity_id=$2
          AND mobile_phone <> ''
        ORDER BY id DESC LIMIT 1
        """,
        tenant_id,
        crm_identity_id,
    )
    return (row["mobile_phone"] or "").strip() if row else None


async def _identity_for_contact(
    conn: asyncpg.Connection, contact_id: str
) -> str | None:
    """هویت CRM مخاطب بله — برای مسیر پل لازم است."""
    row = await conn.fetchrow(
        "SELECT crm_identity_id FROM customer_messenger_contacts WHERE id=$1",
        contact_id,
    )
    return (row["crm_identity_id"] or "").strip() if row else None


async def bridge_to_sms(
    pool: asyncpg.Pool,
    *,
    tenant_id: str,
    contact_id: str,
    caption: str,
    idempotency_key: str,
) -> tuple[str | None, bool]:
    """بازارسال پاسخِ شکست‌خوردهٔ بله از طریق پیامک — از دروازهٔ استاندارد.

    خروجی: (request_id, inserted) — (None, False) یعنی پل ممکن نبود
    (بدون شماره / مخاطب ناموجود). idempotency_key پل مستقل از درخواست
    اصلی است تا retryهای worker دوباره پل نزنند.
    """
    text = bridge_caption(caption)
    if not text:
        return None, False
    async with pool.acquire() as conn:
        crm_identity_id = await _identity_for_contact(conn, contact_id)
        if not crm_identity_id:
            logger.info("bridge: مخاطب بدون هویت — پل انجام نشد")
            return None, False
        phone = await _mobile_for_identity(conn, tenant_id, crm_identity_id)
        if not phone:
            logger.info(
                "bridge: بدون موبایل برای هویت %s — پل انجام نشد",
                str(crm_identity_id)[:16],
            )
            return None, False
    sms_contact_id = await register_contact(
        pool,
        crm_identity_id=crm_identity_id,
        platform=Channel.SMSIR,
        handle=phone,
        handle_type="phone",
        source="bale_sms_bridge",
        verify=True,
        tenant_id=tenant_id,
    )
    await record_consent(
        pool, sms_contact_id, ConsentEventType.STARTED, source="bale_sms_bridge"
    )
    return await create_send_request(
        pool,
        idempotency_key=f"bridge:{idempotency_key}",
        crm_identity_id=crm_identity_id,
        message_text=text,
        files=[],
        targets=[TargetIn(platform=Channel.SMSIR, contact_id=sms_contact_id)],
        created_by="bale_sms_bridge",
        queue_now=True,
        tenant_id=tenant_id,
    )


def bridge_eligible(item: Any) -> bool:
    """فقط آیتم‌های بله — پل از/به کانال‌های دیگر معنا ندارد (تمرکز محصول)."""
    platform: Any = None
    if isinstance(item, dict):
        platform = item.get("platform")
    else:  # asyncpg.Record
        try:
            platform = item["platform"]
        except (KeyError, IndexError, TypeError):
            platform = None
    return str(platform or "") == "bale"
