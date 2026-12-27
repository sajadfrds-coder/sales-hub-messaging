"""بخش ۸ (۵.۱ سند) — توکن لینک اختصاصی مشتری، مستقل از کمپین.

سند نقشه‌راه (بند ۵.۱): «این وابستگی باید حذف شود؛ شناسایی مشتری نباید به
وجود کمپین یا ارسال قبلی وابسته باشد. جدول customer_link_tokens باید
مستقل از ارسال‌ها ایجاد شود.»

قرارداد:
  * ``issue_link_token`` — برای مخاطب CRM توکن SH-XXXXXXXX می‌سازد
    (idempotent: توکنِ فعالِ همان هویت برگردانده می‌شود، نه تازه‌ای)؛
  * ``resolve_link_token`` — استارت با ref_code → هویت؛ یک‌بارمصرف با
    ``used_at`` + انقضا ۳۰ روز؛ hash-lookup نه full-scan روی متن.
  * بعد از bind، backfill پیام‌های معلق همان چت (بخش ۷) انجام می‌شود —
    فراخواننده (webhook) مسئول آن است.

مسیر resolve استارت (webhook): اول این جدول، بعد fallback قدیم
(send_target_items) برای سازگاری با کمپین‌های موجود.
"""

from __future__ import annotations

import logging
import time
from typing import Any

import asyncpg

from sales_hub_messaging import security

logger = logging.getLogger(__name__)

#: طول عمر توکن لینک — ۳۰ روز (سند: «زمان انقضا و زمان استفاده»)
TOKEN_TTL_DAYS = 30


def _now_ts() -> float:
    """زمان جاری (epoch) — برای مقایسهٔ انقضای توکن در پایتون."""
    return time.time()


def _new_ref_code() -> str:
    import secrets

    return f"SH-{secrets.token_hex(4).upper()}"


async def issue_link_token(
    conn: asyncpg.Connection,
    *,
    tenant_id: str,
    crm_identity_id: str,
    created_by: str = "api",
) -> str:
    """صدور (یا بازگشتِ) توکن فعال برای هویت CRM — idempotent.

    اگر هویت توکنِ استفاده‌نشده و منقضی‌نشده دارد، همان برگردانده
    می‌شود (کاربر دوباره لینک نگیرد و لینک قدیمی اشتباه نشود).
    """
    existing = await conn.fetchval(
        """
        SELECT ref_code FROM customer_link_tokens
        WHERE tenant_id=$1::uuid AND crm_identity_id=$2
          AND used_at IS NULL AND expires_at > now()
        ORDER BY id DESC LIMIT 1
        """,
        tenant_id,
        crm_identity_id,
    )
    if existing:
        return str(existing)

    ref_code = _new_ref_code()
    await conn.execute(
        """
        INSERT INTO customer_link_tokens
            (tenant_id, crm_identity_id, ref_code, ref_code_hash,
             expires_at, created_by)
        VALUES ($1::uuid, $2, $3, $4,
                now() + ($5::int * interval '1 day'), $6)
        """,
        tenant_id,
        crm_identity_id,
        ref_code,
        security.lookup_hash(ref_code),
        TOKEN_TTL_DAYS,
        created_by,
    )
    return ref_code


async def resolve_link_token(
    conn: asyncpg.Connection,
    *,
    tenant_id: str,
    ref_code: str,
    chat_id: str | None = None,
) -> tuple[str | None, bool]:
    """ref_code → (crm_identity_id, consumed).

    سند: توکن با hash نگه‌داری و «با زمان انقضا و زمان استفاده کنترل"
    می‌شود. اولین استارت توکن را مصرف می‌کند (``used_at``/``used_by_chat``)
    — مصرف دوباره همان هویت را برمی‌گرداند (idempotent برای استارتِ تکراری
    وب‌هوک) اما مصرف‌کنندهٔ دیگری نمی‌گیرد (لینک نجات‌یافته/forward نشود).
    خروجی: (identity, True=توکن همین‌جا مصرف شد) یا (None, False).
    """
    code = (ref_code or "").strip().upper()
    if not code:
        return None, False
    row = await conn.fetchrow(
        """
        SELECT id, crm_identity_id, used_at, used_by_chat, expires_at
        FROM customer_link_tokens
        WHERE ref_code_hash=$1 AND tenant_id=$2::uuid
        ORDER BY id DESC LIMIT 1
        """,
        security.lookup_hash(code),
        tenant_id,
    )
    if row is None:
        return None, False
    expires = row["expires_at"]
    if row["used_at"] is None and expires is not None and expires.timestamp() <= _now_ts():
        return None, False  # منقضی و استفاده‌نشده — دیگر معتبر نیست
    if row["used_at"] is None:
        await conn.execute(
            """
            UPDATE customer_link_tokens
            SET used_at=now(), used_by_chat=$2
            WHERE id=$1 AND used_at IS NULL
            """,
            row["id"],
            (chat_id or "")[:64],
        )
        return str(row["crm_identity_id"]), True
    # مصرف‌شده: فقط همان chat مصرف‌کننده می‌تواند دوباره resolve شود
    if chat_id and row["used_by_chat"] == chat_id:
        return str(row["crm_identity_id"]), False
    return None, False


async def list_active_tokens(
    conn: asyncpg.Connection, *, tenant_id: str, crm_identity_id: str | None = None
) -> list[dict[str, Any]]:
    """فهرست توکن‌های فعال مستأجر (پنل/گزارش) — بدون متنِ مخاطب حساس."""
    rows = await conn.fetch(
        """
        SELECT crm_identity_id, ref_code, expires_at, used_at, used_by_chat,
               created_by, created_at
        FROM customer_link_tokens
        WHERE tenant_id=$1::uuid
          AND (crm_identity_id=$2 OR $2 IS NULL)
          AND expires_at > now()
        ORDER BY id DESC LIMIT 500
        """,
        tenant_id,
        crm_identity_id,
    )
    return [dict(r) for r in rows]
