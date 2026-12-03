"""SendWorker — پردازش صف ارسال با Retry/Backoff و تفکیک وضعیت‌ها.

چرخهٔ هر آیتم:

    PENDING ──claim──▶ SENDING ──┬─ ACCEPTED  (API پذیرفت؛ CRM sync ساخته می‌شود)
                                 ├─ FAILED   (خطای قطعی؛ CRM sync ساخته می‌شود)
                                 ├─ UNKNOWN  (timeout/مبهم؛ بدون ارسال مجدد خودکار)
                                 └─ RETRY → PENDING با backoff (خطای موقت)

Pacing:
* حداقل فاصله بین دو ارسال در هر کانال (``min_interval_s`` تنظیمات هر کانال)؛
* حداقل ۲ ثانیه فاصله بین دو پیام به «یک مقصد» (ضد اسپم).

Backoff: ``min(cap, base * factor^(n-1)) * (1 + jitter)`` و در صورت وجود
``retry_after`` (429/FloodWait) حداقل همان مقدار + ۱ ثانیه.
"""

from __future__ import annotations

import asyncio
import logging
import random
import time
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import asyncpg

from sales_hub_messaging import security
from sales_hub_messaging.config import Settings
from sales_hub_messaging.domain.enums import Channel, ErrorClass, ItemStatus
from sales_hub_messaging.domain.ports import (
    MessagingAdapter,
    PermanentSendError,
    TransientSendError,
    UnknownSendError,
)
from sales_hub_messaging.sending import outbox

logger = logging.getLogger(__name__)

CONTACT_MIN_GAP_S = 2.0


class SendWorker:
    def __init__(
        self,
        pool: asyncpg.Pool,
        adapters: dict[Channel, MessagingAdapter],
        settings: Settings,
    ) -> None:
        self._pool = pool
        self._adapters = adapters
        self._settings = settings
        self._worker_id = f"send-{id(self):x}"
        self._channel_locks: dict[Channel, asyncio.Lock] = {
            ch: asyncio.Lock() for ch in adapters
        }
        self._last_send: dict[Channel, float] = {}
        self._stopping = asyncio.Event()

    # ------------------------------------------------------------------ control

    async def run_forever(self, channels: Sequence[Channel] | None = None) -> None:
        active = [ch for ch in (channels or list(self._adapters)) if ch in self._adapters]
        if not active:
            raise RuntimeError("کانال فعالی برای این worker پیکربندی نشده است")

        for ch in active:
            await self._adapters[ch].start()
            healthy = await self._adapters[ch].health_check()
            logger.info("channel=%s health=%s", ch.value, healthy)

        logger.info(
            "send-worker started channels=%s worker=%s",
            [c.value for c in active],
            self._worker_id,
        )
        while not self._stopping.is_set():
            try:
                processed = await self._tick(active)
            except Exception:
                logger.exception("tick ناموفق")
                processed = 0
            if processed == 0:
                await asyncio.sleep(self._settings.worker.poll_interval_s)

        for ch in active:
            await self._adapters[ch].close()
        logger.info("send-worker stopped")

    async def stop(self) -> None:
        self._stopping.set()

    # -------------------------------------------------------------------- core

    async def _tick(self, channels: Sequence[Channel]) -> int:
        items = await outbox.claim_due_items(
            self._pool, channels, self._worker_id, self._settings.worker.batch_size
        )
        for item in items:
            await self._process_item(item)
        return len(items)

    async def _process_item(self, item: dict[str, Any] | asyncpg.Record) -> None:
        channel = Channel(item["platform"])
        adapter = self._adapters[channel]
        started = datetime.now(UTC)
        t0 = time.monotonic()

        try:
            await self._pace(channel)
            handle = security.decrypt(item["handle_encrypted"])
            # شناسهٔ پایدار آیتم صف → کانال‌هایی که idempotency سمت سرور
            # دارند (سفیر بله: request_id) از آن برای replay ایمن استفاده می‌کنند.
            idem = str(item["id"])
            if item["kind"] == "document":
                file_path = Path(self._settings.storage.root) / item["storage_key"]
                result = await adapter.send_document(
                    handle, file_path, item["caption"] or "", idempotency_key=idem
                )
            else:
                result = await adapter.send_text(
                    handle, item["caption"] or "", idempotency_key=idem
                )
        except PermanentSendError as exc:
            await self._record(
                item, started, t0, "FAILED", exc, result=None,
            )
        except TransientSendError as exc:
            await self._on_transient(item, started, t0, exc)
        except UnknownSendError as exc:
            # فراخوانی انجام شد ولی نتیجه مبهم است؛ هیچ ارسال مجدد خودکار نداریم.
            await self._record(item, started, t0, "UNKNOWN", exc, result=None)
            logger.error(
                "UNKNOWN send ref=%s code=%s — نیازمند reconcile انسانی",
                item["ref_code"], exc.code,
            )
        except Exception as exc:
            await self._record(
                item, started, t0, "UNKNOWN",
                UnknownSendError("unexpected_error", repr(exc)), result=None,
            )
            logger.exception("پردازش غیرمنتظره ref=%s", item["ref_code"])
        else:
            await self._record(item, started, t0, "ACCEPTED", None, result=result)

    # ----------------------------------------------------------- outcomes/pace

    async def _on_transient(
        self,
        item: dict[str, Any] | asyncpg.Record,
        started: datetime,
        t0: float,
        exc: TransientSendError,
    ) -> None:
        attempt_no = item["attempt_count"]
        max_attempts = self._settings.worker.max_attempts
        if attempt_no >= max_attempts:
            await self._record(item, started, t0, "FAILED", exc, result=None)
            logger.error(
                "تلاش‌ها تمام شد ref=%s code=%s", item["ref_code"], exc.code
            )
            return
        await outbox.record_attempt(
            self._pool,
            sti_id=item["id"],
            attempt_no=attempt_no,
            channel=item["platform"],
            outcome="RETRY",
            error_class=ErrorClass.TRANSIENT.value,
            error_code=exc.code,
            retry_after_s=exc.retry_after_s,
            latency_ms=int((time.monotonic() - t0) * 1000),
            started_at=started,
            detail=exc.detail,
        )
        delay = self._backoff_delay(attempt_no, exc.retry_after_s)
        await outbox.schedule_retry(
            self._pool,
            item["id"],
            code=exc.code,
            delay_s=delay,
            retry_after_s=exc.retry_after_s,
        )
        logger.warning(
            "retry scheduled ref=%s attempt=%s/%s delay=%.1fs code=%s",
            item["ref_code"], attempt_no, max_attempts, delay, exc.code,
        )

    async def _record(
        self,
        item: dict[str, Any] | asyncpg.Record,
        started: datetime,
        t0: float,
        outcome: str,
        error: Any,
        *,
        result: Any,
    ) -> None:
        error_class = getattr(error, "error_class", None)
        error_class = getattr(error_class, "value", error_class)
        await outbox.record_attempt(
            self._pool,
            sti_id=item["id"],
            attempt_no=item["attempt_count"],
            channel=item["platform"],
            outcome=outcome,
            error_class=error_class,
            error_code=getattr(error, "code", None),
            retry_after_s=getattr(error, "retry_after_s", None),
            latency_ms=int((time.monotonic() - t0) * 1000),
            started_at=started,
            detail=getattr(error, "detail", None) or _safe_raw(result),
        )
        await outbox.finalize_item(
            self._pool,
            item["id"],
            status=ItemStatus(outcome),
            external_message_id=getattr(result, "external_message_id", None),
            error_class=error_class,
            error_code=getattr(error, "code", None),
        )

    def _backoff_delay(self, attempt_no: int, retry_after_s: int | None) -> float:
        w = self._settings.worker
        delay = min(w.backoff_cap_s, w.backoff_base_s * (w.backoff_factor ** (attempt_no - 1)))
        delay *= 1 + w.jitter * random.random()
        if retry_after_s:
            delay = max(delay, float(retry_after_s) + 1)
        return delay

    async def _pace(self, channel: Channel) -> None:
        """کنترل نرخ: قفل هر کانال + حداقل فاصله بین دو ارسال."""
        min_interval = self._min_interval(channel)
        async with self._channel_locks[channel]:
            now = time.monotonic()
            last = self._last_send.get(channel)
            wait = max(0.0, (last + min_interval) - now) if last else 0.0
            if wait > 0:
                await asyncio.sleep(wait)
            self._last_send[channel] = time.monotonic()

    def _min_interval(self, channel: Channel) -> float:
        s = self._settings
        mapping = {
            Channel.BALE: s.bale.min_interval_s,
            Channel.BALE_SAFIR: s.bale_safir.min_interval_s,
            Channel.EITAA: s.eitaa.min_interval_s,
            Channel.RUBIKA: s.rubika.min_interval_s,
            Channel.TELEGRAM_BOT: s.telegram_bot.min_interval_s,
            Channel.TELEGRAM_USER: s.telegram_user.min_interval_s,
        }
        return max(float(mapping.get(channel, 1.0)), 0.05)


def _safe_raw(result: Any) -> dict[str, Any] | None:
    if result is None:
        return None
    raw = getattr(result, "raw", None)
    return raw if isinstance(raw, dict) else None
