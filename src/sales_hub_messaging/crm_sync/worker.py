"""CrmSyncWorker — ثبت «سابقهٔ بله» در پروندهٔ مشتری پیام‌گستر.

⭐ خواستهٔ کاربر (این نسخه): «سنگین‌ترین آپدیتِ بله ↔ پیام‌گستر — انتقال
سوابق، ایجاد سابقه و… در پروندهٔ مشتری.» بنابراین worker دوباره «نوشتنی» است:
ردیف‌های صف ``crm_activity_sync`` را تخلیه و به‌صورت BusinessNote در پروندهٔ
هویت مشتری ثبت می‌کند (REST-first، SOAP پشبان).

نوع‌های ردیف (payload.direction):
  * ``outbound`` — پیام ارسالی ما در بله (پایانِ مقصد در finalize/backfill)؛
  * ``inbound``  — پیام دریافتی از مشتری در بله (وب‌هوک: متن واقعی مشتری/استارت).

ایمنی‌ها:
  * idempotency: هر ردیف ``idempotency_key`` یکتا دارد؛ worker همان را به‌عنوان
    ``dedup_marker`` به گیت‌وی می‌دهد — retryِ بعد از timeout (که «شاید ثبت
    شده») یادداشت تکراری نمی‌سازد (استعلام find/GetBusinessNote + marker).
  * FR-036: خطای CRM هرگز به صف ارسال برنمی‌گردد؛ فقط همین صف retry می‌شود.
  * transient (timeout/5xx/شبکه) → backoff و retry تا ``max_attempts``؛
    قطعی (401/404/بدنهٔ رد/crm_not_configured) → ``NEEDS_REVIEW`` (بدون
    هدر رفتن فراخوانی).
"""

from __future__ import annotations

import asyncio
import logging
import random

import asyncpg

from sales_hub_messaging.config import Settings
from sales_hub_messaging.crm_sync.render import render_note
from sales_hub_messaging.domain.ports import CrmError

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
    """تخلیهٔ صف سابقه → ثبت BusinessNote در پیام‌گستر (per-tenant gateway)."""

    def __init__(
        self,
        pool: asyncpg.Pool,
        gateway: object | None,
        settings: Settings,
        resolver: object | None = None,
    ) -> None:
        """``gateway``: گیت‌وی سراسری (استقرار تک‌کاربره)؛ ``resolver``: گیت‌وی
        per-tenant (چندمستأجری) — CLI هر دو را می‌سازد و worker بر اساس
        ``tenant_id`` ردیف انتخاب می‌کند (resolver در اولویت)."""
        self._pool = pool
        self._gateway = gateway
        self._resolver = resolver
        self._settings = settings
        self._worker_id = f"crm-{id(self):x}"
        self._stopping = asyncio.Event()

    async def run_forever(self) -> None:
        mode = "per-tenant" if self._resolver is not None else "single-gateway"
        logger.info(
            "crm-sync worker started worker=%s mode=%s write_enabled=%s",
            self._worker_id,
            mode,
            self._settings.crm.write_back_enabled,
        )
        while not self._stopping.is_set():
            try:
                rows = await self._claim()
            except Exception:
                logger.exception("claim در crm-sync ناموفق")
                rows = []
            if not rows:
                await asyncio.sleep(self._settings.worker.poll_interval_s)
                continue
            # ثبت سابقه‌ها موازی (gather) — هر ردیف مستقل است؛ خطای یکی بقیه را
            # نمی‌بندد (return_exceptions=True) و pacing توسط backoff اداره می‌شود.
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

    async def _gateway_for(self, tenant_id: str):
        """گیت‌وی CRM همان مستأجر — resolver (per-tenant) در اولویت."""
        if self._resolver is not None:
            return await self._resolver.get(tenant_id)
        if self._gateway is not None:
            return self._gateway
        raise CrmError(
            "crm_not_configured",
            "نه resolver مستأجر و نه گیت‌وی سراسری CRM در دسترس است؛ "
            "پیکربندی CRM را ثبت کنید (PUT /api/v1/me/crm-config).",
            transient=False,
        )

    async def _drain(self, row: asyncpg.Record) -> None:
        """ثبت واقعی سابقه در پیام‌گستر → SYNCED، یا retry/NEEDS_REVIEW."""
        idem = str(row["idempotency_key"])
        payload = row["payload"]
        if not isinstance(payload, dict):
            # ردیفِ خراب/دستی — قابل رندر نیست؛ قطعی (retry تغییری نمی‌کند).
            await self._mark_needs_review(row, "bad_payload: JSONB object نبود")
            return
        try:
            subject, content = render_note(payload)
        except Exception as exc:  # noqa: BLE001 — payload خراب = قطعی (NEEDS_REVIEW)
            await self._mark_needs_review(row, f"render_failed: {exc}")
            return
        try:
            gateway = await self._gateway_for(str(row["tenant_id"]))
            crm_note_id = await gateway.save_business_note(
                identity_id=str(row["crm_identity_id"]),
                subject=subject,
                content=content,
                dedup_marker=idem,
                # ⭐ probe dedup فقط روی تلاش دوم به بعد (بعد از تلاشِ مبهم):
                # اولین تلاش marker یکتا دارد و نمی‌تواند تکراری باشد — probe
                # روی آن یک find_notes اضافی به ازای هر سابقه بود که backfill
                # را کند و پیام‌گستر را درگیر می‌کرد.
                dedup_probe=int(row["attempt_count"] or 0) > 1,
            )
        except CrmError as exc:
            if exc.transient:
                await self._on_error(row, exc)
            else:
                # قطعی: 401/404/بدنهٔ رد/CRM ثبت‌نشده — تکرار بی‌فایده است.
                await self._mark_needs_review(row, f"{exc.code}: {exc}")
            return
        except Exception as exc:  # noqa: BLE001 — ناشناخته = محافظه‌کارانه transient
            # خطای ناشناخته (شبکهٔ خام/bug) — محافظه‌کارانه transient بگیر.
            await self._on_error(row, exc)
            return
        await self._mark_synced(row, crm_note_id)
        logger.info(
            "crm-sync: سابقهٔ بله در پیام‌گستر ثبت شد tenant=%s key=%s note=%s "
            "direction=%s",
            str(row["tenant_id"])[:8],
            idem,
            crm_note_id or "-",
            payload.get("direction", "outbound"),
        )

    async def _mark_synced(self, row: asyncpg.Record, crm_note_id: str | None) -> None:
        async with self._pool.acquire() as conn:
            await conn.execute(
                "UPDATE crm_activity_sync SET status='SYNCED', crm_note_id=$2, "
                "done_at=now(), last_error=NULL, updated_at=now() WHERE id=$1",
                row["id"],
                crm_note_id,
            )

    async def _mark_needs_review(self, row: asyncpg.Record, error: str) -> None:
        async with self._pool.acquire() as conn:
            await conn.execute(
                "UPDATE crm_activity_sync SET status='NEEDS_REVIEW', "
                "last_error=$2, updated_at=now() WHERE id=$1",
                row["id"],
                error[:300],
            )

    async def _on_error(self, row: asyncpg.Record, exc: Exception) -> None:
        """شکستِ موقت → backoff و retry؛ با اتمام سهم تلاش → NEEDS_REVIEW."""
        attempt, max_attempts = row["attempt_count"], row["max_attempts"]
        async with self._pool.acquire() as conn:
            if max_attempts is not None and attempt >= max_attempts:
                await conn.execute(
                    "UPDATE crm_activity_sync SET status='NEEDS_REVIEW', "
                    "last_error=$2, updated_at=now() WHERE id=$1",
                    row["id"],
                    f"drain_failed: {exc}"[:300],
                )
                return
            w = self._settings.worker
            delay = min(
                w.backoff_cap_s,
                w.backoff_base_s * (w.backoff_factor ** (max(1, attempt) - 1)),
            )
            delay *= 1 + w.jitter * random.random()
            await conn.execute(
                "UPDATE crm_activity_sync SET status='PENDING', next_attempt_at="
                "now() + ($2 || ' seconds')::interval, last_error=$3, "
                "claimed_at=NULL, claimed_by=NULL, updated_at=now() WHERE id=$1",
                row["id"],
                round(delay, 3),
                f"drain_failed: {exc}"[:300],
            )
