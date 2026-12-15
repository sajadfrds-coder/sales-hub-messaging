"""CrmSyncWorker — تخلیهٔ صف قدیمیِ همگام‌سازی سابقه (no-op drain).

⭐ خواستهٔ کاربر: «سینک فقط بخواند، هیچ‌جا به پیام‌گستر دست نزند.»

این worker **دیگر هیچ‌چیز در پیام‌گستر نمی‌نویسد**. متد ``save_business_note``
از گیت‌وی حذف شده و ``outbox._maybe_create_crm_sync`` دیگر ردیفی در
``crm_activity_sync`` درج نمی‌کند. بنابراین صف جدیداً خالی می‌ماند.

نقش باقی‌ماندهٔ این worker: اگر ردیف‌های قدیمی‌ای (از پیش از این تغییر) در صف
باقی مانده باشند، آن‌ها را بی‌آنکه به پیام‌گستر دست بزند، با وضعیت ``SYNCED``
(بدون ``crm_note_id``) تخلیه می‌کند تا صف خالی بماند و Worker بی‌کار ننشیند.
هیچ فراخوانی شبکه/REST/SOAP به پیام‌گستر صورت نمی‌گیرد.
"""

from __future__ import annotations

import asyncio
import logging
import random
from typing import Any

import asyncpg

from sales_hub_messaging.config import Settings

logger = logging.getLogger(__name__)

CLAIM_SQL = """
WITH due AS (
    SELECT s.id
    FROM crm_activity_sync s
    WHERE s.status = 'PENDING' AND s.next_attempt_at <= now()
    ORDER BY s.next_attempt_at, s.id
    LIMIT $2
    FOR UPDATE OF s SKIP LOCKED
)
UPDATE crm_activity_sync s
SET status = 'SYNCING', claimed_at = now(), claimed_by = $1,
    attempt_count = s.attempt_count + 1, updated_at = now()
FROM due
WHERE s.id = due.id
RETURNING s.id, s.target_id, s.idempotency_key, s.crm_identity_id,
          s.tenant_id, s.payload, s.attempt_count, s.max_attempts
"""


class CrmSyncWorker:
    def __init__(
        self,
        pool: asyncpg.Pool,
        gateway: Any | None,
        settings: Settings,
        resolver: Any | None = None,
    ) -> None:
        """``gateway``/``resolver`` فقط برای سازگاری امضای فراخواننده (CLI)
        نگه داشته شده‌اند — این worker دیگر از آن‌ها استفاده نمی‌کند چون
        هیچ نوشتنی در پیام‌گستر وجود ندارد."""
        self._pool = pool
        self._gateway = gateway
        self._resolver = resolver
        self._settings = settings
        self._worker_id = f"crm-{id(self):x}"
        self._stopping = asyncio.Event()

    async def run_forever(self) -> None:
        logger.info("crm-sync worker started worker=%s (READ-ONLY drain)", self._worker_id)
        while not self._stopping.is_set():
            try:
                rows = await self._claim()
            except Exception:
                logger.exception("claim در crm-sync ناموفق")
                rows = []
            if not rows:
                await asyncio.sleep(self._settings.worker.poll_interval_s)
                continue
            # ⭐ no-op drain: هیچ فراخوانی پیام‌گستر نیست. ردیف‌های قدیمی را
            # موازی (gather) به SYNCED تخلیه می‌کنیم تا صف زود خالی شود.
            await asyncio.gather(
                *(self._drain(row) for row in rows), return_exceptions=True
            )
        logger.info("crm-sync worker stopped")

    async def stop(self) -> None:
        self._stopping.set()

    async def requeue_stuck_syncing(self, lease_s: int) -> int:
        """ردیف‌های SYNCING که Worker آن‌ها در زمان lease پاسخ نداده → PENDING.

        بدون این reaper، اگر Worker وسط _drain کرش کند (OOM/redeploy)، ردیف
        برای همیشه در SYNCING می‌ماند چون ایندکس‌ها فقط status='PENDING'
        را پوشش می‌دهند.
        """
        async with self._pool.acquire() as conn:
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

    # --------------------------------------------------------------------

    async def _claim(self) -> list[asyncpg.Record]:
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(
                CLAIM_SQL, self._worker_id, self._settings.worker.batch_size
            )
            return list(rows)

    async def _drain(self, row: asyncpg.Record) -> None:
        """تخلیهٔ no-op: ردیف را SYNCED می‌کند بدون هیچ فراخوانی پیام‌گستر.

        ⭐ هیچ‌چیز در پیام‌گستر نوشته نمی‌شود — این فقط وضعیت ردیفِ قدیمی در
        صفِ «داخلی» ما را پایانی می‌کند تا صف خالی بماند.
        """
        try:
            async with self._pool.acquire() as conn:
                await conn.execute(
                    "UPDATE crm_activity_sync SET status='SYNCED', "
                    "crm_note_id=NULL, done_at=now(), last_error=NULL, "
                    "updated_at=now() WHERE id=$1",
                    row["id"],
                )
            logger.info(
                "crm-sync drain (no-op, READ-ONLY) target=%s — no Payamgostar call",
                row["target_id"],
            )
        except Exception as exc:
            logger.exception(
                "crm-sync: no-op drain UPDATE ناموفق target=%s", row["target_id"]
            )
            await self._on_error(row, exc)

    async def _on_error(self, row: asyncpg.Record, exc: Exception) -> None:
        """در صورت شکست drain، ردیف را با backoff به PENDING برمی‌گرداند."""
        attempt, max_attempts = row["attempt_count"], row["max_attempts"]
        async with self._pool.acquire() as conn:
            if attempt >= max_attempts:
                await conn.execute(
                    "UPDATE crm_activity_sync SET status='NEEDS_REVIEW', "
                    "last_error=$2, updated_at=now() WHERE id=$1",
                    row["id"],
                    f"drain_failed: {exc}"[:300],
                )
                return
            w = self._settings.worker
            delay = min(w.backoff_cap_s, w.backoff_base_s * (w.backoff_factor ** (attempt - 1)))
            delay *= 1 + w.jitter * random.random()
            await conn.execute(
                "UPDATE crm_activity_sync SET status='PENDING', next_attempt_at="
                "now() + ($2 || ' seconds')::interval, last_error=$3, "
                "claimed_at=NULL, claimed_by=NULL, updated_at=now() WHERE id=$1",
                row["id"],
                round(delay, 3),
                f"drain_failed: {exc}"[:300],
            )
