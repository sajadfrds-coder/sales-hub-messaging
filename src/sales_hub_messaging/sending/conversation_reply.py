"""⭐ بخش ۸ (۱۱.۳ سند): پاسخ مکالمه از «صف پایدار» — دروازهٔ مشترک.

از outbox.py جدا شد (کپ ۷۰۰ خطِ refactor-guard): این تابع گاردهای
مکالمه‌ای را اعمال می‌کند و بعد create_send_request استاندارد را
(purpose=CONVERSATION_REPLY) صدا می‌زند.

گام ۵ (Issue #13): پاسخ «کارشناس» هم از همین صف می‌گذرد —
``enqueue_operator_reply`` با purpose=OPERATOR_REPLY؛ دیگر هیچ مسیر
خروجی چتِ مستقیم-به-adapter باقی نمانده است.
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


async def enqueue_operator_reply(
    pool: asyncpg.Pool,
    *,
    tenant_id: str,
    contact_id: str,
    platform: Channel,
    message_text: str,
    idempotency_key: str,
    sent_by: str,
    audit_actor: str | None = None,
    reply_to_id: int | None = None,
    crm_identity_id: str | None = None,
) -> tuple[str | None, bool]:
    """⭐ گام ۵ (Issue #13): پاسخ کارشناس از همان صف پایدار — نه adapter مستقیم.

    قرارداد با مسیر قدیمی (ارسال مستقیم و ثبت پس از ارسال) یک فرق بنیادی
    دارد: اینجا «اول صف، بعد ارسال» — پیام قبل از هر تلاش ارسال در DB
    ثبت شده (create_send_request اتمیک + idempotent)؛ Worker می‌فرستد و
    در شکستِ موقت همان ردیف با backoff بازتلاش می‌شود؛ در finalize ترد +
    رویداد + ممیزی + سابقهٔ CRM ثبت می‌شود. هیچ پیامِ ارسال‌شده بدون سابقه
    و هیچ سابقهٔ بدون ارسال باقی نمی‌ماند.

    متادیتای اختصاصی اپراتور (پیام مرجع + actor ممیزی) روی خود درخواست
    می‌نشیند (migration 020) تا finalize بتواند ``origin='operator'``،
    بستن is_reply پیام مرجع و رویداد/ممیزی را دقیقاً مثل مسیر قدیمی بسازد.

    خروجی: (request_id, inserted) — inserted=False یعنی idempotent تکراری
    (POST تکراری با همان کلید؛ هیچ ردیف/ارسال جدیدی ساخته نمی‌شود).
    None = گارد رد کرد (مخاطب بلاک/حذف‌شده یا بدون هویت CRM — سابقهٔ
    بدون-پرونده ممنوع؛ caller باید 409 بدهد).
    """
    async with pool.acquire() as conn:
        contact = await conn.fetchrow(
            """
            SELECT status, crm_identity_id
            FROM customer_messenger_contacts
            WHERE id=$1 AND tenant_id=$2
            """,
            contact_id,
            tenant_id,
        )
        if contact is None or str(contact["status"]) == "BLOCKED":
            return None, False
        identity = crm_identity_id or str(contact["crm_identity_id"] or "").strip()
        if not identity:
            # بدون هویت CRM سابقهٔ خروجی جایی ندارد؛ ارسالِ بدون-سابقه ممنوع
            # (سند: «هیچ ارسال خروجی موفقی از مسیر ثبت‌نشده عبور نکند»).
            return None, False

    request_id, inserted = await create_send_request(
        pool,
        idempotency_key=idempotency_key,
        crm_identity_id=identity,
        message_text=message_text,
        files=[],
        targets=[TargetIn(platform=platform, contact_id=contact_id)],
        created_by=sent_by,
        queue_now=True,
        tenant_id=tenant_id,
        purpose="OPERATOR_REPLY",
    )
    # متادیتای اپراتور فقط ردیفِ تازه را علامت می‌زند؛ درخواست تکراری از
    # قبل (idempotent) متادیتایش را دارد و دوباره نوشته نمی‌شود.
    if inserted and request_id and (reply_to_id is not None or audit_actor):
        async with pool.acquire() as conn:
            await conn.execute(
                """
                UPDATE send_requests
                SET operator_reply_to=$2, operator_actor=$3
                WHERE id=$1
                """,
                request_id,
                reply_to_id,
                audit_actor,
            )
    return request_id, inserted
