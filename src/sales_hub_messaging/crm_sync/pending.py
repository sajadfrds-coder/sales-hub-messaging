"""⭐ بخش ۷ (بازیابی): هیچ پیام مشتری از بله گم نشود — تعلیق ناشناس + backfill.

سند نقشه‌راه (بند ۵.۳):
  * پیام از چتِ «ناشناس» (مخاطب bind نشده) سابقهٔ CRM نمی‌گیرد (هویت
    ندارد)؛ تا امروز بی‌رد می‌ماند. حالا در ``inbound_pending`` (migration
    017، retention ۱۴ روز) «معلق» می‌شود.
  * بعد از bind (استارت با توکن اختصاصی بخش ۸ / resolve موبایل ۵.۲ /
    اتصال دستی)، ردیف‌های همان چت backfill می‌شوند: سابقه + ترد، با همان
    کلید idempotency استاندارد ``inbound:{tenant}:{platform}:{update_key}``
    → تکرار در دفع می‌شود.

قرارداد این ماژول:
  * ``suspend_inbound``           — درج idempotent ردیف معلق؛
  * ``pending_rows_for_chat``     — ردیف‌های بازیابی‌نشدهٔ یک چت (مرتب)؛
  * ``mark_handled``              — علامت‌گذاری پس از backfill؛
  * ``purge_expired_pending``     — هرود retention ۱۴ روز (reaper)؛
  * ``count_unhandled_pending``   — شمارش برای پایش (گauge)؛
  * ``resolve_identity_by_phone``— قاعدهٔ قطعی تطبیق (۵.۲): فقط شمارهٔ
    «یکتا» در crm_contacts؛ مبهم = ناشناخته (بدون bindِ حدسی).
"""

from __future__ import annotations

import logging
from typing import Any

import asyncpg

logger = logging.getLogger(__name__)

#: retention پیام‌های معلق ناشناس (روز) — سند بخش ۷.
PENDING_RETENTION_DAYS = 14

#: سقف برداشت backfill در یک نوبت — چتِ پرترافیک هم قفل نمی‌شود.
BACKFILL_BATCH = 500


async def suspend_inbound(
    conn: asyncpg.Connection,
    *,
    tenant_id: str,
    platform: str,
    chat_id: str,
    update_key: str,
    text: str,
    media_kind: str | None = None,
    media_caption: str | None = None,
    occurred_at: str | None = None,
) -> bool:
    """درج idempotent پیام معلق ناشناس — True = ردیف جدید.

    تکرارِ تحویل وب‌هوک با UNIQUE(tenant, platform, chat, update_key) دفع
    می‌شود؛ رسانه (media_kind/caption از بخش ۳) و زمان رخداد واقعی حفظ
    می‌شوند تا backfill بعدی سابقهٔ کامل بسازد.
    """
    inserted = await conn.fetchval(
        """
        INSERT INTO inbound_pending
            (tenant_id, platform, chat_id, update_key, text,
             media_kind, media_caption, occurred_at)
        VALUES ($1::uuid, $2, $3, $4, $5, $6, $7, $8::timestamptz)
        ON CONFLICT (tenant_id, platform, chat_id, update_key)
        DO NOTHING
        RETURNING id
        """,
        tenant_id,
        platform,
        chat_id,
        update_key,
        (text or "").strip() or "",
        media_kind,
        media_caption,
        occurred_at,
    )
    return inserted is not None


async def pending_rows_for_chat(
    conn: asyncpg.Connection,
    *,
    tenant_id: str,
    platform: str,
    chat_id: str,
    limit: int = BACKFILL_BATCH,
) -> list[dict[str, Any]]:
    """ردیف‌های بازیابی‌نشدهٔ یک چت — به‌ترتیب رخداد (id صعودی)."""
    rows = await conn.fetch(
        """
        SELECT id, update_key, text, media_kind, media_caption, occurred_at
        FROM inbound_pending
        WHERE tenant_id=$1::uuid AND platform=$2 AND chat_id=$3 AND NOT handled
        ORDER BY id ASC
        LIMIT $4
        """,
        tenant_id,
        platform,
        chat_id,
        limit,
    )
    return [dict(r) for r in rows]


async def mark_handled(
    conn: asyncpg.Connection, row_ids: list[int]
) -> None:
    """علامت‌گذاری ردیف‌های backfill‌شده — بدون ردیف، no-op."""
    if not row_ids:
        return
    await conn.execute(
        """
        UPDATE inbound_pending
        SET handled = TRUE, handled_at = now()
        WHERE id = ANY($1::bigint[])
        """,
        row_ids,
    )


async def purge_expired_pending(
    pool: asyncpg.Pool,
    *,
    days: int = PENDING_RETENTION_DAYS,
    batch_limit: int = 5000,
) -> int:
    """هرود ردیف‌های بازیابی‌نشدهٔ کهنه (retention ۱۴ روز) — از reaper."""
    async with pool.acquire() as conn:
        result = await conn.execute(
            """
            DELETE FROM inbound_pending
            WHERE id IN (
                SELECT id FROM inbound_pending
                WHERE NOT handled
                  AND received_at < now() - ($1 || ' days')::interval
                LIMIT $2
            )
            """,
            days, batch_limit,
        )
        return int(result.split()[-1] or 0)


async def count_unhandled_pending(
    pool: asyncpg.Pool, *, tenant_id: str | None = None
) -> int:
    """شمارش معلق‌ها برای پایش (gauge reaper/api)."""
    async with pool.acquire() as conn:
        if tenant_id is None:
            val = await conn.fetchval(
                "SELECT count(*) FROM inbound_pending WHERE NOT handled"
            )
        else:
            val = await conn.fetchval(
                """
                SELECT count(*) FROM inbound_pending
                WHERE NOT handled AND tenant_id=$1::uuid
                """,
                tenant_id,
            )
        return int(val or 0)


async def resolve_identity_by_phone(
    conn: asyncpg.Connection, *, tenant_id: str, phone: str
) -> str | None:
    """⭐ (۵.۲ سند) قاعدهٔ قطعی تطبیق موبایل: فقط شمارهٔ «یکتا».

    ``from.phone_number`` Update بله → نرمال‌شدهٔ 989XXXXXXXXX؛ فقط اگر در
    ``crm_contacts`` دقیقاً یک هویت با آن شماره هست bind می‌شود. مبهم
    (چند هویت) = ناشناخته — هیچ bindِ حدسی انجام نمی‌شود (اصل غیرقابل‌تغیر
    شمارهٔ ۲: «هیچ اتصال مبهمی بین کاربر بله و پرونده»).
    """
    normalized = (phone or "").strip()
    if not normalized:
        return None
    row = await conn.fetchrow(
        """
        SELECT crm_identity_id FROM crm_contacts
        WHERE tenant_id=$1::uuid AND mobile_phone=$2
        GROUP BY crm_identity_id
        HAVING count(*) = 1
        """,
        tenant_id,
        normalized,
    )
    return (row["crm_identity_id"] or "").strip() if row else None
