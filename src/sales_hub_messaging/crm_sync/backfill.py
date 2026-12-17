"""انتقال سوابق (backfill) — بازپخشِ تاریخچهٔ بله در پروندهٔ مشتری پیام‌گستر.

⭐ خواستهٔ کاربر: «انتقال سوابق… در پروندهٔ مشتری». دادهٔ تاریخی از DB خودمان
خوانده می‌شود (تنها منبع کامل و معتبر) و به‌صورت ردیف‌های idempotent در صف
``crm_activity_sync`` می‌نشیند تا CrmSyncWorker آن‌ها را به‌صورت BusinessNote
در پرونده ثبت کند:

* **خروجی** — همهٔ ارسال‌های بله در بازه (send_request_targets با وضعیت
  COMPLETED/UNKNOWN) با متن نهایی، فایل‌ها، وضعیت تحویل و شناسهٔ پیام؛
* **استارت** — رخدادهای STARTED (مشتری ربات بله را استارت کرده) از
  ``consent_events``.

دقت دربارهٔ «متن پیام‌های ورودی قدیمی»: نسخه‌های قبل از این feature متنِ پیام
دریافتی را ذخیره نمی‌کردند (فقط update_id در جدول dedup) — بنابراین backfillِ
متنِ ورودیِ گذشته ممکن نیست و صادقانه انجام نمی‌شود؛ از این پس هر پیام ورودی
هم‌زمان با رسیدنش سابقه می‌گیرد (وب‌هوک). backfillِ استارت، نقطهٔ تماسِ تاریخی
را در پرونده می‌نشیند.

ایمنی: اجرای مکرر کاملاً بی‌خطر است — هر ردیف کلید idempotency پایدار دارد و
``ON CONFLICT DO NOTHING`` تکرار را دفع می‌کند (خروجی: ``target:{id}``،
استارت: ``start:{tenant}:{event_id}``).
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime
from typing import Any

import asyncpg

from sales_hub_messaging import security
from sales_hub_messaging.sending import outbox

logger = logging.getLogger(__name__)


async def enqueue_outbound_history(
    pool: asyncpg.Pool,
    tenant_id: str,
    *,
    days: int = 30,
    sync_channels: frozenset[str] = outbox.DEFAULT_SYNC_CHANNELS,
    batch_limit: int = 500,
) -> int:
    """سوابق ارسال بله در بازهٔ ``days`` روز اخیر → صف CRM (idempotent).

    تعداد ردیف‌های «جدید» درج‌شده برمی‌گردد (تکرارِ اجرا = 0).
    """
    targets = await _fetch_outbound_history(pool, tenant_id, days, sync_channels, batch_limit)
    if not targets:
        return 0
    # آیتم‌های همهٔ مقاصدِ بچ در «یک» کوئری (بدون N+1) و گروه‌بندی در حافظه.
    items_by_target = await _fetch_items_grouped(pool, [t["target_id"] for t in targets])
    inserted = 0
    skipped = 0
    async with pool.acquire() as conn:
        for t in targets:
            items = items_by_target.get(str(t["target_id"]), [])
            # ⭐ گارد سابقهٔ خالی: نه متن و نه فایل — یادداشت خالی در پروندهٔ
            # مشتری فقط نویز است و کارشناس را گیج می‌کند.
            if not (t["caption"] or t["message_text"]) and not items:
                skipped += 1
                continue
            payload = outbox.crm_activity_payload(
                platform=t["platform"],
                result=t["status"],
                message_text=t["caption"] or t["message_text"] or "",
                created_by=t["created_by"],
                crm_opportunity_id=t["crm_opportunity_id"],
                items=items,
            )
            ok = await outbox.enqueue_crm_sync_row(
                conn,
                tenant_id=tenant_id,
                idempotency_key=f"target:{t['target_id']}",
                crm_identity_id=str(t["crm_identity_id"]),
                payload=payload,
                target_id=str(t["target_id"]),
            )
            if ok:
                inserted += 1
    logger.info(
        "backfill: سوابق خروجی → صف CRM tenant=%s days=%s new=%s scanned=%s skipped_empty=%s",
        tenant_id[:8], days, inserted, len(targets), skipped,
    )
    return inserted


async def enqueue_start_history(
    pool: asyncpg.Pool,
    tenant_id: str,
    *,
    days: int = 30,
    sync_channels: frozenset[str] = outbox.DEFAULT_SYNC_CHANNELS,
    batch_limit: int = 500,
) -> int:
    """رخدادهای STARTED بله در بازه → صف CRM («مشتری ربات را استارت کرد»).

    فقط مخاطبانی که identity پیام‌گستر دارند (پرونده مقصد). تعداد جدید برمی‌گردد.
    """
    events = await _fetch_start_events(pool, tenant_id, days, sync_channels, batch_limit)
    inserted = 0
    async with pool.acquire() as conn:
        for e in events:
            # handle در DB رمزنگاری‌شده است (Fernet) — برای نمایش در سابقهٔ CRM
            # باز می‌شود؛ شکست رمزگشایی سابقه را از بین نمی‌برد (—).
            try:
                chat_id = security.decrypt(e["handle_encrypted"]) if e["handle_encrypted"] else ""
            except Exception:  # noqa: BLE001 — کلید عوض شده باشد
                chat_id = ""
            payload = {
                "direction": "inbound",
                "marker": "SH",
                "platform": e["platform"],
                "text": "مشتری ربات بله را استارت کرد (انتقال سوابق).",
                "chat_id": chat_id,
                "update_key": f"start:{e['event_id']}",
                "occurred_at": _iso(e["occurred_at"]),
                "ref_code": e["ref_code"] or "",
                "is_start": True,
            }
            ok = await outbox.enqueue_crm_sync_row(
                conn,
                tenant_id=tenant_id,
                idempotency_key=f"start:{tenant_id}:{e['event_id']}",
                crm_identity_id=str(e["crm_identity_id"]),
                payload=payload,
            )
            if ok:
                inserted += 1
    logger.info(
        "backfill: رخدادهای استارت بله → صف CRM tenant=%s days=%s new=%s scanned=%s",
        tenant_id[:8], days, inserted, len(events),
    )
    return inserted


# ---------------------------------------------------------------------- queries


async def _fetch_outbound_history(
    pool: asyncpg.Pool,
    tenant_id: str,
    days: int,
    sync_channels: frozenset[str],
    batch_limit: int,
) -> list[asyncpg.Record]:
    platforms = sorted(sync_channels)
    async with pool.acquire() as conn:
        return await conn.fetch(
            """
            SELECT t.id AS target_id, t.platform, t.caption, t.status,
                   r.message_text, r.created_by, r.crm_opportunity_id,
                   c.crm_identity_id
            FROM send_request_targets t
            JOIN send_requests r ON r.id = t.request_id
            JOIN customer_messenger_contacts c ON c.id = t.contact_id
            WHERE r.tenant_id = $1
              AND t.platform = ANY($2)
              AND t.status IN ('COMPLETED', 'UNKNOWN')
              AND c.crm_identity_id IS NOT NULL
              AND t.created_at >= now() - ($3 || ' days')::interval
              AND NOT EXISTS (
                    SELECT 1 FROM crm_activity_sync cas
                    WHERE cas.idempotency_key = 'target:' || t.id::text
              )
            ORDER BY t.created_at
            LIMIT $4
            """,
            tenant_id,
            platforms,
            max(1, min(int(days), 3650)),
            max(1, min(int(batch_limit), 5000)),
        )


async def _fetch_items_grouped(
    pool: asyncpg.Pool, target_ids: list[str]
) -> dict[str, list[dict[str, Any]]]:
    """آیتم‌های همهٔ مقاصدِ بچ در یک کوئری (بدون N+1) — کلید = target_id."""
    if not target_ids:
        return {}
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT target_id, file_name, status, external_message_id, ref_code
            FROM send_target_items WHERE target_id = ANY($1::uuid[])
            ORDER BY created_at, id
            """,
            target_ids,
        )
    grouped: dict[str, list[dict[str, Any]]] = {}
    for r in rows:
        grouped.setdefault(str(r["target_id"]), []).append(
            {
                "file_name": r["file_name"],
                "status": r["status"],
                "external_message_id": r["external_message_id"],
                "ref_code": r["ref_code"],
            }
        )
    return grouped


async def _fetch_start_events(
    pool: asyncpg.Pool,
    tenant_id: str,
    days: int,
    sync_channels: frozenset[str],
    batch_limit: int,
) -> list[asyncpg.Record]:
    """STARTEDهای بله با identity — به‌همراه آخرین ref_code معلوم مخاطب."""
    platforms = sorted(sync_channels)
    async with pool.acquire() as conn:
        return await conn.fetch(
            """
            SELECT ce.id AS event_id, c.platform, c.handle_encrypted, c.crm_identity_id,
                   ce.occurred_at,
                   (SELECT s.ref_code FROM send_request_targets t
                    JOIN send_requests s ON s.id = t.request_id
                    WHERE t.contact_id = c.id
                    ORDER BY s.created_at DESC LIMIT 1) AS ref_code
            FROM consent_events ce
            JOIN customer_messenger_contacts c ON c.id = ce.contact_id
            WHERE c.tenant_id = $1
              AND c.platform = ANY($2)
              AND ce.event_type = 'STARTED'
              AND c.crm_identity_id IS NOT NULL
              AND ce.occurred_at >= now() - ($3 || ' days')::interval
              AND NOT EXISTS (
                    SELECT 1 FROM crm_activity_sync cas
                    WHERE cas.idempotency_key = 'start:' || $1 || ':' || ce.id::text
              )
            ORDER BY ce.occurred_at
            LIMIT $4
            """,
            tenant_id,
            platforms,
            max(1, min(int(days), 3650)),
            max(1, min(int(batch_limit), 5000)),
        )


def _iso(dt: datetime | None) -> str:
    if dt is None:
        return datetime.now(tz=UTC).isoformat()
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.isoformat()


async def enqueue_history_until_drained(
    pool: asyncpg.Pool,
    tenant_id: str,
    *,
    days: int = 30,
    sync_channels: frozenset[str] = outbox.DEFAULT_SYNC_CHANNELS,
    batch_limit: int = 500,
) -> dict[str, int]:
    """انتقال سوابق تا تخلیهٔ کامل — بچ‌به‌بچ تا وقتی چیزی جدید صف نشود.

    ⭐ رفع مشکل UX «backfill فقط ۵۰۰ ردیف می‌برد»: هر اجرا سقف بچ دارد؛ اکنون
    حلقه تا وقتی هر دو کوئری ۰ ردیف جدید برگردانند ادامه می‌دهد (هر اجرا
    idempotent است؛ ردیف‌های تکراری دفع می‌شوند) و خلاصهٔ کامل برمی‌گردد.
    سقف امن: حداکثر ۱۰۰ دور (۵۰۰×۱۰۰ = ۵۰هزار سابقه در هر فراخوانی) تا حلقهٔ
    بی‌پایانِ ناشی از باگ نشود.
    """
    total_out = 0
    total_start = 0
    for _round in range(100):
        n_out = await enqueue_outbound_history(
            pool, tenant_id, days=days, sync_channels=sync_channels, batch_limit=batch_limit
        )
        n_start = await enqueue_start_history(
            pool, tenant_id, days=days, sync_channels=sync_channels, batch_limit=batch_limit
        )
        total_out += n_out
        total_start += n_start
        if n_out == 0 and n_start == 0:
            return {"outbound": total_out, "starts": total_start, "drained": True}
    logger.warning(
        "backfill: سقف ۱۰۰ دور در until-drained — تاریخچه بسیار بزرگ است؛ "
        "دوباره اجرا کنید (ادامهٔ همان‌جا) tenant=%s out=%s starts=%s",
        tenant_id[:8], total_out, total_start,
    )
    return {"outbound": total_out, "starts": total_start, "drained": False}
