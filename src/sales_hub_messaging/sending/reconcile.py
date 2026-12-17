"""Reconcile وضعیت تحویل پیامک — بستنِ حلقهٔ UNKNOWN با API رسمی SMS.ir.

⭐ انگیزه (آپدیت سنگین دوم — «ربات بله + پیام‌گستر + اسمس»): آیتم‌های پیامکِ
SMS.ir که به‌خاطر 5xx/timeout به ``UNKNOWN`` رسیده بودند، برای همیشه UNKNOWN
می‌ماندند — نه وضعیت target تمام می‌شد، نه سابقهٔ CRM ساخته می‌شد، و کارشناس
نمی‌دانست پیامک رسیده یا نه.

قرارداد رسمی (پکیج مرجع IPeCompany/SmsPanelV2.Python): گزارش وضعیت
``GET /v1/send/{message_id}/`` است — SMS.ir webhook push ندارد؛ پس polling
است. این ماژول آیتم‌های UNKNOWN پیامک را می‌پرسد و فقط روی «نشانه‌های صریح»
وضعیت را قطعی می‌کند:

* DELIVERED → آیتم UNKNOWN→ACCEPTED → target COMPLETED → سابقهٔ CRM (درست)؛
* NOT_DELIVERED (فیلتر/نرسیدهٔ قطعی) → FAILED (سابقهٔ کاذب نمی‌سازد)؛
* PENDING/ناشناخته → دست‌نخورده؛ چرخهٔ بعدی دوباره می‌پرسد تا افقِ ساعت‌ها.

ایمنی‌ها:
* ``finalize_item`` فقط ردیف SENDING/UNKNOWN را بازنویسی می‌کند — نتیجهٔ
  قطعیِ قبلی هرگز خراب نمی‌شود ( همان مالکیتِ finalize وب‌هوک/worker).
* طبقه‌بندی محافظه‌کارانهٔ ``classify_delivery``: مقدار ناشناخته هرگز FAILED
  قطعی نمی‌سازد.
* افق زمانی: آیتم‌های قدیمی‌تر از ``horizon_h`` دیگر پرسیده نمی‌شوند
  (گزارش پنل عمر دارد؛ پرسیدن بی‌پایان بی‌فایده است) — UNKNOWN می‌مانند
  برای reconcile انسانی.
"""

from __future__ import annotations

import asyncio
import logging

import asyncpg

from sales_hub_messaging.adapters.smsir import (
    DeliveryProbeError,
    DeliveryStatus,
    SmsIrAdapter,
    classify_delivery,
)
from sales_hub_messaging.domain.enums import Channel, ItemStatus
from sales_hub_messaging.sending import outbox

logger = logging.getLogger(__name__)


async def reconcile_sms_delivery(
    pool: asyncpg.Pool,
    adapters: dict[Channel, object],
    *,
    sync_channels: frozenset[str] = outbox.DEFAULT_SYNC_CHANNELS,
    horizon_h: int = 48,
    batch_limit: int = 100,
) -> dict[str, int]:
    """یک چرخهٔ reconcile — UNKNOWNهای پیامک را با گزارش رسمی قطعی می‌کند.

    خروجی: شمارش‌ها (delivered / failed / pending / probe_error / scanned /
    skipped_no_adapter). ``delivered``/``failed`` یعنی آیتم واقعاً فلپ شده و
    سابقهٔ CRM در همان لحظه درست ساخته شده است.
    """
    channel = Channel.SMSIR
    if channel.value not in sync_channels:
        return {"scanned": 0, "skipped_not_enabled": 0, "delivered": 0,
                "failed": 0, "pending": 0, "probe_error": 0}
    adapter = adapters.get(channel)
    if not isinstance(adapter, SmsIrAdapter):
        return {"scanned": 0, "skipped_no_adapter": 1, "delivered": 0,
                "failed": 0, "pending": 0, "probe_error": 0}

    items = await _fetch_unknown_sms_items(pool, horizon_h, batch_limit)
    summary = {"scanned": len(items), "skipped_not_enabled": 0, "delivered": 0,
               "failed": 0, "pending": 0, "probe_error": 0}

    for item in items:
        message_id = item["external_message_id"]
        try:
            response = await adapter.report_message(str(message_id))
        except DeliveryProbeError as exc:
            summary["probe_error"] += 1
            logger.info(
                "reconcile: گزارش پیام %s قابل گرفتن نبود (%s) — چرخهٔ بعدی",
                message_id, exc,
            )
            continue
        except Exception as exc:  # noqa: BLE001 — نبضه نباید چرخه را بکشد
            summary["probe_error"] += 1
            logger.warning(
                "reconcile: خطای ناشناخته در گزارش پیام %s: %s", message_id, exc
            )
            continue
        status, desc = classify_delivery(response)
        if status == DeliveryStatus.DELIVERED:
            await outbox.finalize_item(
                pool,
                str(item["id"]),
                status=ItemStatus.ACCEPTED,
                external_message_id=str(message_id),
                error_class=None,
                error_code="reconciled_delivered",
                sync_channels=sync_channels,
            )
            summary["delivered"] += 1
            logger.info(
                "reconcile: پیامک %s → رسیده به گوشی (UNKNOWN→ACCEPTED) — "
                "سابقهٔ CRM ساخته شد", message_id,
            )
        elif status == DeliveryStatus.NOT_DELIVERED:
            await outbox.finalize_item(
                pool,
                str(item["id"]),
                status=ItemStatus.FAILED,
                external_message_id=str(message_id),
                error_class="delivery_report",
                error_code=f"sms_not_delivered:{desc}"[:120],
                sync_channels=sync_channels,
            )
            summary["failed"] += 1
            logger.info(
                "reconcile: پیامک %s → نرسیدهٔ قطعی (UNKNOWN→FAILED): %s",
                message_id, desc,
            )
        else:
            summary["pending"] += 1
    return summary


async def _fetch_unknown_sms_items(
    pool: asyncpg.Pool, horizon_h: int, batch_limit: int
) -> list[asyncpg.Record]:
    """آیتم‌های UNKNOWN پیامک با شناسهٔ پیام، در بازهٔ افقِ reconcile."""
    async with pool.acquire() as conn:
        return await conn.fetch(
            """
            SELECT i.id, i.external_message_id, i.finalized_at
            FROM send_target_items i
            JOIN send_request_targets t ON t.id = i.target_id
            WHERE t.platform = 'smsir'
              AND i.status = 'UNKNOWN'
              AND i.external_message_id IS NOT NULL
              AND i.finalized_at >= now() - ($1 || ' hours')::interval
            ORDER BY i.finalized_at
            LIMIT $2
            """,
            max(1, min(int(horizon_h), 24 * 30)),
            max(1, min(int(batch_limit), 1000)),
        )


async def run_forever(
    pool: asyncpg.Pool,
    adapters: dict[Channel, object],
    *,
    interval_s: float,
    horizon_h: int,
    batch_limit: int,
) -> None:
    """حلقهٔ daemon reconcile — مثل reaper: خطا لاگ و ادامه."""
    logger.info("sms-reconcile daemon started interval=%ss", interval_s)
    while True:
        try:
            summary = await reconcile_sms_delivery(
                pool, adapters, horizon_h=horizon_h, batch_limit=batch_limit
            )
            if summary["scanned"] and summary["scanned"] != summary["pending"]:
                logger.info("reconcile چرخه: %s", summary)
        except Exception:
            logger.exception("reconcile: چرخه ناموفق — ادامه می‌دهیم")
        await asyncio.sleep(interval_s)
