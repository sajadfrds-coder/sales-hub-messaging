"""CrmSyncWorker — صف مستقل همگام‌سازی سابقه با پیام‌گستر.

⚠️ قاعدهٔ طلایی (FR-036 / AT-12):
این worker فقط جدول ``crm_activity_sync`` را می‌بیند. اگر ثبت BusinessNote
خطا بدهد، همین صف با backoff تلاش می‌کند؛ «ارسال پیام» هرگز تکرار نمی‌شود.
خطاهای قطعی SOAP پس از اتمام سقف تلاش به NEEDS_REVIEW می‌روند (هشدار اپراتور).
"""

from __future__ import annotations

import asyncio
import logging
import random
from typing import Any

import asyncpg

from sales_hub_messaging.config import Settings
from sales_hub_messaging.crm.payamgostar import (
    PayamgostarCrmGateway,
    render_business_note,
)
from sales_hub_messaging.domain.ports import CrmError, CrmGateway
from sales_hub_messaging.tenancy.crm import TenantCrmResolver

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
        gateway: PayamgostarCrmGateway | None,
        settings: Settings,
        resolver: TenantCrmResolver | None = None,
    ) -> None:
        """``gateway`` = استقرار تک‌کاربره (Settings)؛ ``resolver`` = فاز R&D
        چندمستأجری (سرور پیام‌گستر «خودِ هر مستأجر»؛ برای مستأجرِ system به
        gateway سراسری fallback می‌کند). هر دو را دادن یعنی مستأجرِ system
        از gateway سراسری و بقیه از پیکربندی خودشان استفاده می‌کنند.
        """
        self._pool = pool
        self._gateway = gateway
        self._resolver = resolver
        self._settings = settings
        self._worker_id = f"crm-{id(self):x}"
        self._stopping = asyncio.Event()
        # ⭐ پرفورمنس: نگاشت یادداشت‌ها به‌جای سریال، با gather موازی اجرا می‌شود.
        # سمافور، همزمانی را به pool size / تحمل سرور CRM محدود می‌کند تا با
        # batch_size=50 هم، ناگهان 50 درخواست هم‌زمان به سرور on-prem نزند.
        self._concurrency = max(1, min(self._settings.worker.batch_size, 8))
        self._sem = asyncio.Semaphore(self._concurrency)

    async def run_forever(self) -> None:
        logger.info("crm-sync worker started worker=%s", self._worker_id)
        while not self._stopping.is_set():
            try:
                rows = await self._claim()
            except Exception:
                logger.exception("claim در crm-sync ناموفق")
                rows = []
            if not rows:
                await asyncio.sleep(self._settings.worker.poll_interval_s)
                continue
            # ⭐ پرفورمنس: به‌جای ``for row: await _process(row)`` سریال، کل بچ
            # را با gather موازی پردازش می‌کنیم. هر _process زیر سمافور است تا
            # همزمانی به _concurrency (≤8) محدود بماند و pool/سرور CRM اشباع
            # نشود. با batch=50 و concurrency=8، ~8 یادداشت هم‌زمان → ~8x throughput.
            await asyncio.gather(
                *(self._process(row) for row in rows), return_exceptions=True
            )
        logger.info("crm-sync worker stopped")

    async def stop(self) -> None:
        self._stopping.set()

    async def requeue_stuck_syncing(self, lease_s: int) -> int:
        """ردیف‌های SYNCING که Worker آن‌ها در زمان lease پاسخ نداده → PENDING.

        بدون این reaper، اگر Worker وسط _process کرش کند (OOM/redeploy)، ردیف
        برای همیشه در SYNCING می‌ماند چون ایندکس‌ها فقط status='PENDING'
        را پوشش می‌دهند. برخلاف send (که UNKNOWN می‌شود)، اینجا یادداشت ممکن
        است ثبت‌نشده باشد، پس بازگرداندن به PENDING برای retry ایمن است.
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

    async def _resolve_gateway(self, row: asyncpg.Record) -> CrmGateway:
        """گیت‌وی «همان مستأجری که ارسال را انجام داده» — هر مستأجر سرور
        پیام‌گستر خودش را دارد؛ سابقه در CRM درست همان مستأجر ثبت می‌شود.
        """
        if self._resolver is not None:
            return await self._resolver.get(str(row["tenant_id"]))
        if self._gateway is None:
            raise CrmError(
                "crm_not_configured",
                "CRM پیکربندی نشده است (نه gateway سراسری و نه resolver چندمستأجری).",
                transient=False,
            )
        return self._gateway

    async def _process(self, row: asyncpg.Record) -> None:
        # ⭐ READ-ONLY: اگر write-back غیرفعال است، هیچ یادداشتی در پیام‌گستر
        # ثبت نمی‌شود. ردیف‌های قدیمیِ صف (پیش از غیرفعال‌شدن) را با no-op
        # تخلیه می‌کنیم تا صف خالی بماند و Worker بی‌کار ننشیند.
        if not self._settings.crm.write_back_enabled:
            logger.info(
                "crm write-back disabled — drain stale sync row target=%s (no-op)",
                row["target_id"],
            )
            try:
                async with self._pool.acquire() as conn:
                    await conn.execute(
                        "UPDATE crm_activity_sync SET status='SYNCED', "
                        "crm_note_id=NULL, done_at=now(), last_error=NULL, "
                        "updated_at=now() WHERE id=$1",
                        row["id"],
                    )
            except Exception:
                logger.exception(
                    "crm-sync: no-op drain UPDATE ناموفق target=%s", row["target_id"]
                )
            return
        # ⭐ سمافور: همزمانی فراخوانی CRM را به _concurrency محدود می‌کند تا
        # gather با batch بزرگ، سرور on-prem / pool را غرق نکند.
        async with self._sem:
            try:
                payload: dict[str, Any] = _loads(row["payload"])
                subject, content = render_business_note(payload)
                gateway = await self._resolve_gateway(row)
                crm_id = await gateway.save_business_note(
                    identity_id=row["crm_identity_id"],
                    subject=subject,
                    content=content,
                    dedup_marker=payload.get("marker"),
                )
            except CrmError as exc:
                await self._on_error(row, exc)
                return
            except Exception as exc:
                # هر خطای غیرمنتظره نباید worker را بکشد؛ به‌عنوان خطای موقت ثبت
                # و retry می‌شود تا ردیف در SYNCING گیر نماند.
                logger.exception("crm-sync unexpected error target=%s", row["target_id"])
                await self._on_error(
                    row, CrmError("crm_unexpected", str(exc)[:300], transient=True)
                )
                return
        # مسیر موفقیت: crm_id قبل از UPDATE لاگ می‌شود تا اگر UPDATE شکست خورد،
        # یادداشت در CRM ثبت‌شده اما ردیف در SYNCING بماند، قابل بازیابی باشد.
        logger.info("crm synced target=%s crm_id=%s", row["target_id"], crm_id)
        try:
            async with self._pool.acquire() as conn:
                await conn.execute(
                    "UPDATE crm_activity_sync SET status='SYNCED', crm_note_id=$2, "
                    "done_at=now(), last_error=NULL, updated_at=now() WHERE id=$1",
                    row["id"],
                    crm_id,
                )
        except Exception:
            logger.exception(
                "crm-sync: UPDATE SYNCED ناموفق (target=%s, crm_id=%s — در CRM ثبت شده)",
                row["target_id"], crm_id,
            )

    async def _on_error(self, row: asyncpg.Record, exc: CrmError) -> None:
        attempt, max_attempts = row["attempt_count"], row["max_attempts"]
        async with self._pool.acquire() as conn:
            if not exc.transient or attempt >= max_attempts:
                # خطای قطعی یا اتمام سقف تلاش → بازبینی انسانی (NOT auto)
                await conn.execute(
                    "UPDATE crm_activity_sync SET status='NEEDS_REVIEW', "
                    "last_error=$2, updated_at=now() WHERE id=$1",
                    row["id"],
                    f"{exc.code}: {exc}",
                )
                logger.error(
                    "crm sync NEEDS_REVIEW target=%s code=%s", row["target_id"], exc.code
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
                f"{exc.code}: {exc}",
            )
            logger.warning(
                "crm sync retry target=%s attempt=%s/%s delay=%.1fs code=%s",
                row["target_id"], attempt, max_attempts, delay, exc.code,
            )


def _loads(value: str | dict) -> dict[str, Any]:
    import json

    if isinstance(value, dict):
        return value
    return json.loads(value)
