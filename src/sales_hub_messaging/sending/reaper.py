"""Reaper — جاروی دوره‌ای صف:

1. آیتم‌های SENDING بی‌صاحب (کرش Worker) → UNKNOWN؛
2. آیتم‌های PENDING مشتریانی که رضایتشان لغو شده → CANCELLED.
"""

from __future__ import annotations
import logging

import asyncpg

from sales_hub_messaging import metrics as _metrics
from sales_hub_messaging.sending import outbox

logger = logging.getLogger(__name__)


async def sweep(
    pool: asyncpg.Pool, lease_s: int
) -> dict[str, int]:
    stuck = await outbox.requeue_stuck_items(pool, lease_s)
    cancelled = await outbox.cancel_items_for_revoked_contacts(pool)
    # ⭐ هرودِ inbound_update_log (جدول dedup وب‌هوک) — بدون pg_cron بی‌نهایت رشد
    # می‌کرد؛ حالا در هر sweep دوره‌ای بسته‌بندی‌شده پاک می‌شود.
    pruned = await outbox.prune_inbound_update_log(pool)
    # ⭐ بخش ۷ (بازیابی): هرود پیام‌های معلق ناشناس (retention ۱۴ روز) +
    # به‌روزرسانی gauge پایش معلق‌ها.
    from sales_hub_messaging.crm_sync import pending as pending_mod

    purged_pending = await pending_mod.purge_expired_pending(pool)
    try:
        _pending_depth = await pending_mod.count_unhandled_pending(pool)
        _metrics.INBOUND_PENDING_DEPTH.set(_pending_depth)
    except Exception:
        logger.exception("reaper: شمارش معلق‌ها ناموفق")
    if stuck or cancelled or pruned or purged_pending:
        logger.warning(
            "reaper: unknown=%s cancelled=%s pruned_dedup=%s purged_pending=%s",
            stuck, cancelled, pruned, purged_pending,
        )
    # ⭐ دور ۱۲: اقدامات reaper روی Prometheus — جاروی صف کورکورانه نیست.
    for _action, _count in (
        ("unknown", stuck), ("cancelled", cancelled),
        ("pruned_dedup", pruned), ("purged_pending", purged_pending),
    ):
        if _count:
            _metrics.REAPER_SWEEP_TOTAL.labels(action=_action).inc(_count)
    return {
        "unknown": stuck, "cancelled": cancelled, "pruned_dedup": pruned,
        "purged_pending": purged_pending,
    }


async def sweep_crm_sync(
    pool: asyncpg.Pool, lease_s: int
) -> int:
    """جاروی صف CRM sync — ردیف‌های SYNCINGِ گیرکرده را به PENDING برمی‌گرداند.

    این تابع به‌صورت دوره‌ای (مثلاً در کنار ``sweep``) باید صدا زده شود تا
    اگر crm-sync-worker کرش کرد، ردیف‌ها برای همیشه در SYNCING نمانند.
    """
    async with pool.acquire() as conn:
        result = await conn.execute(
            """
            UPDATE crm_activity_sync
            SET status='PENDING', claimed_at=NULL, claimed_by=NULL,
                last_error=COALESCE(last_error, 'worker_lost'),
                updated_at=now()
            WHERE status='SYNCING'
              AND claimed_at < now() - ($1 || ' seconds')::interval
            """,
            lease_s,
        )
        return int(result.split()[-1])
