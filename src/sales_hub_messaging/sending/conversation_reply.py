"""⭐ بخش ۸ (۱۱.۳ سند): پاسخ مکالمه از «صف پایدار» — دروازهٔ مشترک.

از outbox.py جدا شد (کپ ۷۰۰ خطِ refactor-guard): این تابع گاردهای
مکالمه‌ای را اعمال می‌کند و بعد create_send_request استاندارد را
(purpose=CONVERSATION_REPLY) صدا می‌زند.
"""

from __future__ import annotations

import asyncpg

from sales_hub_messaging.domain.enums import Channel
from sales_hub_messaging.sending.outbox import TargetIn, create_send_request


async def enqueue_conversation_reply(
    pool: asyncpg.Pool,
    *,
    tenant_id: str,
    contact_id: str,
    platform: Channel,
    message_text: str,
    idempotency_key: str,
    created_by: str = "bot",
    crm_identity_id: str | None = None,
    purpose: str = "CONVERSATION_REPLY",
) -> tuple[str | None, bool]:
    """⭐ بخش ۸ (۱۱.۳ سند): پاسخ مکالمه از «صف پایدار» — نه adapter مستقیم.

    سند: «مسیرهای _reply_bot_text، _send_welcome، پاسخ‌های خودکار و /help
    باید از Outbound Message Service عبور کنند. سرویس ابتدا پیام را در صف
    پایدار ذخیره می‌کند؛ Worker ارسال، نتیجه بله را ثبت می‌کند؛ سپس Sync
    Job ایجاد می‌شود.» — این تابع همان دروازه است.

    گاردهای «مکالمه‌ای» (۱۱.۲ سند — purpose):
      * مخاطب باید وجود داشته باشد و BLOCKED نباشد؛
      * رضایت بازاریابی (GRANTED) «لازم نیست» — مشتری خودش نوشته/استارت
        زده؛ استارتِ ثبت‌شده (consent STARTED/GRANTED) کافی است؛
      * purpose='CONVERSATION_REPLY' → جدا از کمپین MARKETING_CAMPAIGN.

    خروجی: (request_id, inserted) — inserted=False یعنی idempotent تکراری
    (وب‌هوک دوباره رسیده؛ ردیف از قبل در صف است). None = گارد رد کرد.
    """
    async with pool.acquire() as conn:
        contact = await conn.fetchrow(
            """
            SELECT status, crm_identity_id, consent_status
            FROM customer_messenger_contacts
            WHERE id=$1 AND tenant_id=$2
            """,
            contact_id,
            tenant_id,
        )
        if contact is None:
            return None, False
        if str(contact["status"]) == "BLOCKED":
            return None, False  # پاسخ به مخاطبِ بلاک‌شده ممنوع (کدام کانال)
        identity = crm_identity_id or str(contact["crm_identity_id"] or "").strip()
        if not identity:
            # بدون هویت CRM سابقهٔ خروجی جایی ندارد؛ ارسالِ بدون-سابقه ممنوع
            # (سند: «هیچ ارسال خروجی موفقی از مسیر ثبت‌نشده عبور نکند»).
            return None, False
    return await create_send_request(
        pool,
        idempotency_key=idempotency_key,
        crm_identity_id=identity,
        message_text=message_text,
        files=[],
        targets=[TargetIn(platform=platform, contact_id=contact_id)],
        created_by=created_by,
        queue_now=True,
        tenant_id=tenant_id,
        purpose=purpose,
    )
