"""Reaper — جاروی دوره‌ای صف:

1. آیتم‌های SENDING بی‌صاحب (کرش Worker) → UNKNOWN؛
2. آیتم‌های PENDING مشتریانی که رضایتشان لغو شده → CANCELLED.
"""

from __future__ import annotations

import logging

import asyncpg

from sales_hub_messaging.sending import outbox

logger = logging.getLogger(__name__)


async def sweep(pool: asyncpg.Pool, lease_s: int) -> dict[str, int]:
    stuck = await outbox.requeue_stuck_items(pool, lease_s)
    cancelled = await outbox.cancel_items_for_revoked_contacts(pool)
    if stuck or cancelled:
        logger.warning("reaper: unknown=%s cancelled=%s", stuck, cancelled)
    return {"unknown": stuck, "cancelled": cancelled}
