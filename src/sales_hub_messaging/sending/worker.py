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
from sales_hub_messaging.sending.start_link import append_start_link, needs_start_link
from sales_hub_messaging.tenancy.adapters import TenantAdapterRegistry
from sales_hub_messaging.tenancy.store import get_bot_username

logger = logging.getLogger(__name__)

CONTACT_MIN_GAP_S = 2.0


# ------------------------------------------------------------------ provider


class _AdapterProvider:
    """تأمین آداپتور: دیکشنری ایستا (legacy) یا registry چندمستأجری.

    هر دو مسیر همان قرارداد را می‌دهند؛ worker از جزئیات مستأجری بی‌خبر است:
      * ایستا → همان آداپتورهای سراسری Settings (استقرار تک‌کاربره).
      * registry → آداپتور اختصاصی «همان مستأجرِ آیتم صف» با کش/ساخت تنباً؛
        نبود اتصال برای مستأجر = PermanentSendError (FAILED، نه retry).
    """

    def __init__(
        self,
        adapters: dict[Channel, MessagingAdapter] | TenantAdapterRegistry,
    ) -> None:
        self._static: dict[Channel, MessagingAdapter] | None = None
        self._registry: TenantAdapterRegistry | None = None
        if isinstance(adapters, TenantAdapterRegistry):
            self._registry = adapters
        else:
            self._static = adapters

    @property
    def channels(self) -> list[Channel]:
        return list(self._static) if self._static is not None else list(Channel)

    async def get(self, tenant_id: str, channel: Channel) -> MessagingAdapter:
        if self._static is not None:
            try:
                return self._static[channel]
            except KeyError as exc:
                raise PermanentSendError(
                    "channel_not_configured",
                    f"کانال {channel.value} در این worker فعال نیست.",
                ) from exc
        assert self._registry is not None
        return await self._registry.get(tenant_id, channel)

    async def close(self) -> None:
        if self._registry is not None:
            await self._registry.close_all()
        elif self._static is not None:
            for adapter in self._static.values():
                try:
                    await adapter.close()
                except Exception:  # shutdown best-effort
                    logger.warning("بستن آداپتور ناموفق بود", exc_info=True)


class SendWorker:
    def __init__(
        self,
        pool: asyncpg.Pool,
        adapters: dict[Channel, MessagingAdapter] | TenantAdapterRegistry,
        settings: Settings,
    ) -> None:
        self._pool = pool
        self._provider = _AdapterProvider(adapters)
        self._settings = settings
        self._worker_id = f"send-{id(self):x}"
        self._channel_locks: dict[tuple[str, Channel], asyncio.Lock] = {}
        self._last_send: dict[tuple[str, Channel], float] = {}
        # کش نام کاربری ربات (tenant, channel) → bot_username — برای لینک استارت
        self._bot_usernames: dict[tuple[str, Channel], str | None] = {}
        self._stopping = asyncio.Event()

    # ------------------------------------------------------------------ control

    async def run_forever(self, channels: Sequence[Channel] | None = None) -> None:
        if channels is None:
            channels = self._provider.channels
        if not channels:
            raise RuntimeError("کانال فعالی برای این worker پیکربندی نشده است")

        if self._provider._static is not None:  # مسیر ایستا
            for ch in channels:
                adapter = await self._provider.get("", ch)
                await adapter.start()
                healthy = await adapter.health_check()
                logger.info("channel=%s health=%s", ch.value, healthy)
        # مسیر چندمستأجری: آداپتورها تنباً و در «اولین ارسال واقعی» ساخته و
        # start می‌شوند (هر مستأجر اتصال خودش را دارد؛ health زندهٔ هر اتصال
        # در فاز onboarding همین مستأجر verify شده است).

        logger.info(
            "send-worker started channels=%s worker=%s multi_tenant=%s",
            [c.value for c in channels],
            self._worker_id,
            self._provider._registry is not None,
        )
        while not self._stopping.is_set():
            try:
                processed = await self._tick(channels)
            except Exception:
                logger.exception("tick ناموفق")
                processed = 0
            if processed == 0:
                await asyncio.sleep(self._settings.worker.poll_interval_s)

        await self._provider.close()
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
        # asyncpg.Record و dict هر دو Mapping هستند؛ نبود کلید یعنی مسیر ایستا
        tenant_id = str(item["tenant_id"]) if "tenant_id" in item else ""
        adapter = await self._provider.get(tenant_id, channel)
        started = datetime.now(UTC)
        t0 = time.monotonic()

        try:
            await self._pace(tenant_id, channel, adapter)
            handle = security.decrypt(item["handle_encrypted"])
            caption = item["caption"] or ""
            # حل مشکل کلد-استارت (FR-040): اگر گیرنده هنوز ربات را استارت نکرده
            # و برای این کانال نام ربات تنظیم شده، لینک استارت به پیام الصاق
            # می‌شود (idempotent؛ در retry دوباره الصاق نمی‌شود).
            if needs_start_link(item):
                bot_username = await self._bot_username(tenant_id, channel)
                if bot_username:
                    caption = append_start_link(caption, channel, bot_username, item["ref_code"])
            # شناسهٔ پایدار آیتم صف → کانال‌هایی که idempotency سمت سرور
            # دارند (سفیر بله: request_id) از آن برای replay ایمن استفاده می‌کنند.
            idem = str(item["id"])
            if item["kind"] == "document":
                file_path = Path(self._settings.storage.root) / item["storage_key"]
                result = await adapter.send_document(
                    handle, file_path, caption, idempotency_key=idem
                )
            else:
                result = await adapter.send_text(handle, caption, idempotency_key=idem)
        except PermanentSendError as exc:
            await self._record(
                item,
                started,
                t0,
                "FAILED",
                exc,
                result=None,
            )
        except TransientSendError as exc:
            await self._on_transient(item, started, t0, exc)
        except UnknownSendError as exc:
            # فراخوانی انجام شد ولی نتیجه مبهم است؛ هیچ ارسال مجدد خودکار نداریم.
            await self._record(item, started, t0, "UNKNOWN", exc, result=None)
            logger.error(
                "UNKNOWN send ref=%s code=%s — نیازمند reconcile انسانی",
                item["ref_code"],
                exc.code,
            )
        except Exception as exc:
            await self._record(
                item,
                started,
                t0,
                "UNKNOWN",
                UnknownSendError("unexpected_error", repr(exc)),
                result=None,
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
            logger.error("تلاش‌ها تمام شد ref=%s code=%s", item["ref_code"], exc.code)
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
            item["ref_code"],
            attempt_no,
            max_attempts,
            delay,
            exc.code,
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

    async def _pace(self, tenant_id: str, channel: Channel, adapter: MessagingAdapter) -> None:
        """کنترل نرخ: قفل (مستأجر، کانال) + حداقل فاصله بین دو ارسال.

        کلید نرخ به تفکیک مستأجر است: نرخ ارسال یک مستأجر هرگز سهمیه/نرخ
        مستأجر دیگر را قفل نمی‌کند. min_interval هر آداپتور از پیکربندی
        «خودِ همان مستأجر» می‌آید؛ fallback پیش‌فرض سراسری Settings است.
        """
        key = (tenant_id, channel)
        lock = self._channel_locks.setdefault(key, asyncio.Lock())
        min_interval = float(
            getattr(adapter, "min_interval_s", None) or self._min_interval(channel)
        )
        async with lock:
            now = time.monotonic()
            last = self._last_send.get(key)
            wait = max(0.0, (last + min_interval) - now) if last else 0.0
            if wait > 0:
                await asyncio.sleep(wait)
            self._last_send[key] = time.monotonic()

    def _min_interval(self, channel: Channel) -> float:
        s = self._settings
        mapping = {
            Channel.BALE: s.bale.min_interval_s,
            Channel.BALE_SAFIR: s.bale_safir.min_interval_s,
            Channel.SMSIR: s.smsir.min_interval_s,
            Channel.EITAA: s.eitaa.min_interval_s,
            Channel.RUBIKA: s.rubika.min_interval_s,
            Channel.TELEGRAM_BOT: s.telegram_bot.min_interval_s,
            Channel.TELEGRAM_USER: s.telegram_user.min_interval_s,
        }
        return max(float(mapping.get(channel, 1.0)), 0.05)

    async def _bot_username(self, tenant_id: str, channel: Channel) -> str | None:
        """نام ربات برای لینک استارت — چندمستأجری از DB، ایستا از Settings.

        نتیجهٔ «تنظیم نشده» (None) هم کش می‌شود تا هر آیتم یک SELECT نزند.
        """
        key = (tenant_id, channel)
        if key in self._bot_usernames:
            return self._bot_usernames[key]
        username: str | None = None
        if self._provider._registry is not None:
            try:
                username = await get_bot_username(self._pool, tenant_id, channel)
            except Exception:  # نبود ستون/خطای DB نباید ارسال را متوقف کند
                logger.warning("خواندن bot_username ناموفق بود", exc_info=True)
        else:
            username = self._static_bot_username(channel)
        self._bot_usernames[key] = username
        return username

    def _static_bot_username(self, channel: Channel) -> str | None:
        """نام ربات از تنظیمات سراسری (استقرار تک‌کاربره)."""
        s = self._settings
        mapping = {
            Channel.BALE: s.bale.bot_username,
            Channel.BALE_SAFIR: s.bale_safir.bot_username,
            # پیامک واقعی: لینک استارت داخل متن، به «ربات بله» اشاره می‌کند
            Channel.SMSIR: s.smsir.bot_username,
            Channel.EITAA: s.eitaa.bot_username,
            Channel.RUBIKA: s.rubika.bot_username,
            Channel.TELEGRAM_BOT: s.telegram_bot.bot_username,
            Channel.TELEGRAM_USER: s.telegram_bot.bot_username,
        }
        value = (mapping.get(channel) or "").strip()
        return value or None


def _safe_raw(result: Any) -> dict[str, Any] | None:
    if result is None:
        return None
    raw = getattr(result, "raw", None)
    return raw if isinstance(raw, dict) else None
