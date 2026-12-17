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
import contextlib
import logging
import random
import time
from collections.abc import AsyncIterator, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import asyncpg

from sales_hub_messaging import metrics as _metrics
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
# ⭐ ضدِ triple-billing (client-side، مستقل از کانال/deploy): اگر همان گیرنده
# در این پنجره (ثانیه) یک ارسالِ موفق دریافت کرده باشد، آیتم‌های تکراریِ بعدی
# به همان گیرنده CANCELLED می‌شوند (هیچ کریدیتی مصرف نمی‌شود). این مهاجمِ
# «۳ POST با idempotency-key تازه → ۳ send_request → ۳ ارسال» را می‌بندد.
# پنجره کوچک (۵s) انتخاب شده تا ارسال‌های قانونیِ متوالی به یک گیرنده را مسدود
# نکند، ولی retryهای سریعِ کلاینت (که در چند ثانیه رخ می‌دهند) را جمع کند.
# محدودیت: per-worker (حافظه‌ای)؛ در deploy چند‌workerه، محافظت جزئی است.
CONTACT_DEDUP_WINDOW_S = 5.0


def within_dedup_window(
    last_ok: float | None, now: float, *, window: float = CONTACT_DEDUP_WINDOW_S
) -> bool:
    """آیا «آخرین ارسالِ موفق به این گیرنده» درون پنجرهٔ کوارد است؟

    تابع خالص (بدون وابستگی به self) تا منطقِ triple-billing را بتوان مستقیم
    تست کرد بدونِ ساختِ worker کامل. ``last_ok=None`` (هیچ ارسالِ موفقی) → False.
    """
    return last_ok is not None and (now - last_ok) < window
# پنجرهٔ نگه‌داری کش _last_send — ورودی‌های قدیمی‌تر از این مدت هرود می‌شوند
# تا حافظهٔ worker در کارزارهای بزرگ یا طولانی‌مدت بدون محدود رشد نکند.
_PACE_PRUNE_S = 3600.0


def _resolve_storage_path(root: str, storage_key: str) -> Path:
    """محدود کردن مسیر فایل پیوست به ریشهٔ storage.

    ⭐ امنیتی: ``storage_key`` از بدنهٔ درخواست کاربر می‌آید و بدون اعتبارسنجی،
    ``Path(root) / "/etc/passwd"`` مستقیماً به مسیر مطلق تبدیل می‌شود (خروج از
    ریشه). یک مستأجر می‌توانست هر فایل خواندنی توسط فرآیند worker را به گیرنده‌ای
    که کنترل می‌کند نشت دهد. اینجا کلید را resolve کرده و مطمئن می‌شویم زیر root
    باقی می‌ماند.
    """
    base = Path(root).resolve()
    candidate = (base / str(storage_key)).resolve()
    if base != candidate and base not in candidate.parents:
        raise PermanentSendError(
            "invalid_storage_key",
            "storage_key از ریشهٔ storage خارج می‌شود.",
        )
    return candidate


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
        # ⭐ فقط‌ساخته‌شده در ارسالِ «موفق» (نه در _pace) — مبنای کوارد تکرار.
        self._last_sent_ok: dict[tuple[str, Channel, str], float] = {}
        self._bot_usernames: dict[tuple[str, Channel], str | None] = {}
        self._stopping = asyncio.Event()
        # ⭐ سینک «سابقهٔ بله» در پروندهٔ مشتری پیام‌گستر: کانال‌های مجاز از
        # پیکربندی (گاردِ «فقط و فقط بله» در outbox.gate_sync_channels اعمال
        # می‌شود) — به finalize_item پاس داده می‌شود تا ردیف صف CRM ساخته شود.
        self._sync_channels = outbox.gate_sync_channels(settings.crm.sync_channels)

    async def run_forever(self, channels: Sequence[Channel] | None = None) -> None:
        if channels is None:
            channels = self._provider.channels
        if not channels:
            raise RuntimeError("کانال فعالی برای این worker پیکربندی نشده است")

        if self._provider._static is not None:
            # ⭐ رفع کرشِ کلِ worker: در نسخهٔ قبلی اگر start()/health_checkِ
            # یک کانال (مثلاً TelegramUser با session نامعتبر) استثنا می‌زد،
            # run_forever کرش می‌کرد و همهٔ کانال‌های سالم (بله/SMS/...) هم
            # از کار می‌افتادند. اکنون هر کانال جداگانه try می‌شود؛ کانالِ نامناسب
            # skip می‌شود و بقیه فعال می‌مانند.
            healthy_channels: list[Channel] = []
            for ch in channels:
                try:
                    adapter = await self._provider.get("", ch)
                    await adapter.start()
                    ok = await adapter.health_check()
                except Exception:
                    logger.exception(
                        "channel=%s start/health ناموفق — این کانال رد می‌شود "
                        "(سایر کانال‌ها فعال می‌مانند).", ch.value,
                    )
                    continue
                logger.info("channel=%s health=%s", ch.value, ok)
                healthy_channels.append(ch)
            if not healthy_channels:
                raise RuntimeError("هیچ کانالِ سالمی برای این worker در دسترس نیست")
            channels = healthy_channels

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

    async def _tick(self, channels: Sequence[Channel]) -> int:
        items = await outbox.claim_due_items(
            self._pool, channels, self._worker_id, self._settings.worker.batch_size
        )
        if not items:
            return 0
        # پردازش همزمان آیتم‌ها — قفل _pace به تفکیک (مستأجر، کانال) ارسال را
        # سریال می‌کند؛ آیتم‌های کانال‌ها/مستأجران مختلف همزمان پردازش می‌شوند.
        results = await asyncio.gather(
            *(self._process_item(item) for item in items),
            return_exceptions=True,
        )
        for item, res in zip(items, results, strict=False):
            if isinstance(res, Exception):
                if isinstance(res, (PermanentSendError, TransientSendError, UnknownSendError)):
                    logger.error("SendError unhandled in _process_item ref=%s: %r",
                                 item.get("ref_code"), res)
                else:
                    logger.exception(
                        "خطای غیرمنتظره در gather ref=%s", item.get("ref_code"), exc_info=res
                    )
        return len(items)

    @contextlib.asynccontextmanager
    async def _heartbeat(self, sti_id: str) -> AsyncIterator[None]:
        """تمدید lease در حین فراخوانی آداپتور (ضد دزدیده‌شدن توسط reaper).

        هر ``lease_s/3`` ثانیه، ``claimed_at`` را تمدید می‌کند تا فراخوانی طولانی
        (آپلود فایل بزرگ، FloodWait، قفل pacing) باعث نشود reaper ردیف زنده را
        به UNKNOWN ببرد. در خروج (موفق یا خطا) task متوقف می‌شود.
        """
        lease_s = max(int(self._settings.worker.sending_lease_s), 30)
        interval = max(lease_s / 3, 10.0)

        async def _loop() -> None:
            try:
                while True:
                    await asyncio.sleep(interval)
                    if self._stopping.is_set():
                        return
                    await outbox.renew_lease(self._pool, sti_id, self._worker_id)
            except asyncio.CancelledError:
                return
            except Exception:
                logger.debug("heartbeat خطا (sti=%s)", sti_id, exc_info=True)

        task = asyncio.create_task(_loop())
        try:
            yield
        finally:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    async def _process_item(self, item: dict[str, Any] | asyncpg.Record) -> None:
        started = datetime.now(UTC)
        t0 = time.monotonic()

        try:
            channel = Channel(item["platform"])
            tenant_id = str(item["tenant_id"]) if "tenant_id" in item else ""
            adapter = await self._provider.get(tenant_id, channel)
            # handle را قبل از _pace decrypt می‌کنیم تا فاصلهٔ ضداسپم per-recipient
            # اعمال شود (CONTACT_MIN_GAP_S بین دو پیام به یک گیرنده).
            handle = security.decrypt(item["handle_encrypted"])
            # ⭐ کواردِ triple-billing (client-side): اگر همین گیرنده در پنجرهٔ
            # CONTACT_DEDUP_WINDOW_S یک ارسالِ موفق دریافت کرده، این آیتم تکراری
            # است (احتمالاً از POST تکراریِ کلاینت با idempotency-key تازه) →
            # CANCELLED، هیچ کریدیتی مصرف نمی‌شود. قبل از _pace چک می‌کنیم تا
            # زمانِ pacing روی آیتمِ ردشده هدر نرود. مبنای «موفق» فقط‌ساخته‌شدن در
            # شاخهٔ ACCEPTED است (نه _pace) → retryِ یک ارسالِ failشده اشتباه رد
            # نمی‌شود (چون OK ثبت نشده).
            now_mono = time.monotonic()
            ck = (tenant_id, channel, handle)
            last_ok = self._last_sent_ok.get(ck)
            if within_dedup_window(last_ok, now_mono):
                logger.info(
                    "dedup skip ref=%s — گیرنده %.1fs پیش پیام موفق دریافت کرد؛ "
                    "آیتم تکراری CANCELLED (جلوگیریِ triple-billing).",
                    item["ref_code"], now_mono - last_ok,
                )
                await self._record(
                    item, started, t0, "CANCELLED",
                    PermanentSendError(
                        "duplicate_recipient_cooldown",
                        "گیرنده در پنجرهٔ اخیر پیام دریافت کرده — ارسال تکراری حذف شد.",
                    ),
                    result=None,
                )
                return
            await self._pace(tenant_id, channel, adapter, handle)
            caption = item["caption"] or ""
            if needs_start_link(item):
                bot_username = await self._bot_username(tenant_id, channel)
                if bot_username:
                    caption = append_start_link(caption, channel, bot_username, item["ref_code"])
            # ⭐ re-check رضایت در لحظهٔ ارسال: claim بررسی کرد ولی بین claim و
            # فراخوانی API فاصله (pacing/قفل کانال) افتاده؛ اگر مشتری رضایتش را
            # لغو کرده، ارسال لغو می‌شود (compliance/opt-out).
            contact_id = str(item["contact_id"]) if item.get("contact_id") else ""
            if contact_id and not await outbox.consent_active(self._pool, contact_id):
                logger.info(
                    "consent revoked before send ref=%s — cancelling", item["ref_code"]
                )
                await self._record(
                    item, started, t0, "CANCELLED",
                    PermanentSendError(
                        "consent_revoked", "رضایت گیرنده پیش از ارسال لغو شد."
                    ),
                    result=None,
                )
                return
            idem = str(item["id"])
            # ⭐ بودجهٔ روزانهٔ پیامک (کنترل اعتبار — آپدیت سنگین سوم): اگر
            # سهمیهٔ روزِ مستأجر پر شده، آیتم پیامک **ارسال نمی‌شود** —
            # مستقیماً schedule_retry می‌شود (نه _on_transient!) تا attempt
            # بسوزانده نشود و آیتم تا ریست سهمیه (نیمه‌شب) در صف PENDING بماند
            # و خودکار ارسال شود. بدون این گیت یک کمپین بزرگ کل اعتبار پنل
            # SMS.ir را یک‌شبه می‌سوزاند؛ با _on_transient هم بعد از
            # max_attempts تلاش، FAILED می‌شد که برای «اتمام سهمیه» اشتباه است.
            if (
                channel is Channel.SMSIR
                and self._settings.smsir.daily_sms_budget > 0
            ):
                used = await outbox.smsir_items_sent_today(self._pool, tenant_id)
                if used >= self._settings.smsir.daily_sms_budget:
                    budget = self._settings.smsir.daily_sms_budget
                    # ⭐ دور ۱۲: بودجه‌مسدودی پیامک per-tenant قابل مشاهده است.
                    _metrics.SMS_BUDGET_BLOCKED_TOTAL.labels(
                        tenant=tenant_id[:8]
                    ).inc()
                    logger.warning(
                        "sms budget exhausted ref=%s tenant=%s used=%d/%d — "
                        "ارسال به ریست سهمیه موکول شد",
                        item["ref_code"], tenant_id[:8], used, budget,
                    )
                    # توقف bucket پیامک این مستأجر تا پایان پنجره — بقیهٔ
                    # آیتم‌های smsir هم بدون churn در صف می‌مانند.
                    self._last_send[(tenant_id, channel)] = (
                        time.monotonic() + 1800.0
                    )
                    await outbox.schedule_retry(
                        self._pool,
                        str(item["id"]),
                        code="sms_budget_exhausted",
                        delay_s=1800.0,
                        retry_after_s=1800,
                    )
                    return
            # ⭐ heartbeat: lease را در حین فراخوانی طولانی آداپتور تمدید می‌کند
            # تا reaper ردیف زنده را به UNKNOWN نزند (آپلود بزرگ/FloodWait/pacing).
            async with self._heartbeat(idem):
                if item["kind"] == "document":
                    file_path = _resolve_storage_path(
                        self._settings.storage.root, item["storage_key"]
                    )
                    result = await adapter.send_document(
                        handle, file_path, caption, idempotency_key=idem
                    )
                else:
                    result = await adapter.send_text(handle, caption, idempotency_key=idem)
        except PermanentSendError as exc:
            await self._record(item, started, t0, "FAILED", exc, result=None)
        except TransientSendError as exc:
            await self._on_transient(item, started, t0, exc)
        except UnknownSendError as exc:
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
            # ⭐ مهرِ «ارسالِ موفق» برای کواردِ triple-billing: آیتم‌های تکراریِ
            # بعدی به همین گیرنده در پنجرهٔ CONTACT_DEDUP_WINDOW_S رد می‌شوند.
            # هرود سبک: اگر کش بزرگ شد، ورودی‌های قدیمی حذف می‌شوند.
            self._last_sent_ok[ck] = time.monotonic()
            if len(self._last_sent_ok) > 4096:
                cutoff = time.monotonic() - CONTACT_DEDUP_WINDOW_S
                stale = [k for k, v in self._last_sent_ok.items() if v < cutoff]
                for k in stale:
                    del self._last_sent_ok[k]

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
        # ⭐ پرفورمنس/پایداری: روی FloodWait (429 با retry_after)، کل bucket
        # (مستأجر، کانال) را تا پایان retry_after متوقف کن — نه فقط این آیتم.
        # بدون این، بقیهٔ آیتم‌های همان اکانت هم‌زمان شلیک می‌شوند → طوفان 429
        # → احتمال escalation/مسدودیت اکانت سمت provider. _pace این مهر زمانی
        # را می‌بیند و توقف را اعمال می‌کند.
        if exc.retry_after_s:
            tenant_id = str(item["tenant_id"]) if "tenant_id" in item else ""
            ch_key = (tenant_id, Channel(item["platform"]))
            self._last_send[ch_key] = time.monotonic() + float(exc.retry_after_s)
            logger.warning(
                "account bucket paused tenant=%s channel=%s for %.1fs (429)",
                tenant_id, item["platform"], float(exc.retry_after_s),
            )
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
            # ⭐ سابقهٔ بله → صف CRM (فقط خانوادهٔ بله؛ گارد در outbox).
            sync_channels=self._sync_channels,
        )
        # ⭐ observability: شمارش نتیجه و مدت فراخوانی آداپتور.
        _metrics.SENDS_TOTAL.labels(
            channel=str(item["platform"]), status=outcome
        ).inc()
        _metrics.SEND_DURATION.labels(channel=str(item["platform"])).observe(
            max(0.0, time.monotonic() - t0)
        )
        # ⭐ دور ۱۲: طبقه‌بندی خطا — هر نتیجهٔ غیر-SENT با کلاس خطا شمرده می‌شود
        # تا taxonomy خرابی (RateLimited/Network/Forbidden/…) روی Grafana دیده شود.
        if outcome != "SENT":
            _metrics.SEND_ERRORS_TOTAL.labels(
                channel=str(item["platform"]), error_class=str(error_class or "unknown")
            ).inc()

    def _backoff_delay(self, attempt_no: int, retry_after_s: int | None) -> float:
        w = self._settings.worker
        delay = min(w.backoff_cap_s, w.backoff_base_s * (w.backoff_factor ** (attempt_no - 1)))
        delay *= 1 + w.jitter * random.random()
        if retry_after_s:
            delay = max(delay, float(retry_after_s) + 1)
        return delay

    async def _pace(
        self, tenant_id: str, channel: Channel, adapter: MessagingAdapter,
        handle: str | None = None,
    ) -> None:
        """کنترل نرخ: قفل (مستأجر، کانال) + حداقل فاصله بین دو ارسال.

        کلید نرخ به تفکیک مستأجر است: نرخ ارسال یک مستأجر هرگز سهمیه/نرخ
        مستأجر دیگر را قفل نمی‌کند. min_interval هر آداپتور از پیکربندی
        «خودِ همان مستأجر» می‌آید؛ fallback پیش‌فرض سراسری Settings است.

        ⭐ فاصلهٔ ضداسپم per-recipient (CONTACT_MIN_GAP_S): بین دو پیام به
        «یک گیرنده» حداقل ۲ ثانیه فاصله تا بله/SMS.ir اسپم تشخیص ندهد.
        """
        ch_key = (tenant_id, channel)
        lock = self._channel_locks.get(ch_key)
        if lock is None:
            lock = asyncio.Lock()
            self._channel_locks[ch_key] = lock
        min_interval = float(
            getattr(adapter, "min_interval_s", None) or self._min_interval(channel)
        )
        async with lock:
            now = time.monotonic()
            # هرود دوره‌ای ورودی‌های قدیمی _last_send برای جلوگیری از رشد نامحدود
            # حافظه در کارزارهای بزرگ/طولانی (هر فراخوانی فقط یک پیمایش سبک).
            if len(self._last_send) > 4096:
                cutoff = now - _PACE_PRUNE_S
                stale = [k for k, v in self._last_send.items() if v < cutoff]
                for k in stale:
                    del self._last_send[k]
            # فاصله per-channel
            last_ch = self._last_send.get(ch_key)
            wait = max(0.0, (last_ch + min_interval) - now) if last_ch else 0.0
            # فاصله per-recipient (ضداسپم)
            if handle:
                contact_key = (tenant_id, channel, handle)
                last_contact = self._last_send.get(contact_key)
                if last_contact:
                    wait = max(wait, (last_contact + CONTACT_MIN_GAP_S) - now)
            if wait > 0:
                await asyncio.sleep(wait)
            now_after_sleep = time.monotonic()
            self._last_send[ch_key] = now_after_sleep
            if handle:
                self._last_send[(tenant_id, channel, handle)] = now_after_sleep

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

        ⭐ کانال‌های شماره‌محور (BALE_SAFIR / SMSIR) لینک استارت به «ربات بله»
        اشاره می‌کنند، نه به خودشان (سفیر پیامک است، ربات نیست). اگر مستأجر
        bot_username را روی اتصال همین کانال تنظیم نکرده، به اتصال BALE همان
        مستأجر fallback می‌کنیم — بدون این fallback، پیام‌های سفیر هیچ‌گاه
        لینک استارت نمی‌گیرند و مشکل کلد-استارت حل نمی‌شود.
        """
        key = (tenant_id, channel)
        if key in self._bot_usernames:
            return self._bot_usernames[key]
        username: str | None = None
        if self._provider._registry is not None:
            try:
                username = await get_bot_username(self._pool, tenant_id, channel)
                if not username and channel in (Channel.BALE_SAFIR, Channel.SMSIR):
                    username = await get_bot_username(self._pool, tenant_id, Channel.BALE)
            except Exception:
                logger.warning("خواندن bot_username ناموفق بود", exc_info=True)
                return None  # cache نشود؛ خطای موقت، retry بعدی
        else:
            username = self._static_bot_username(channel)
            if not username and channel in (Channel.BALE_SAFIR, Channel.SMSIR):
                username = self._static_bot_username(Channel.BALE)
        # موفقیت (حتی None قطعی) cache می‌شود تا در کارزارهای بزرگ پرس‌وجوی DB
        # تکرار نشود؛ فقط مسیر خطا (بالا) بدون cache برمی‌گردد.
        self._bot_usernames[key] = username
        return username

    def _static_bot_username(self, channel: Channel) -> str | None:
        s = self._settings
        mapping = {
            Channel.BALE: s.bale.bot_username,
            Channel.BALE_SAFIR: s.bale_safir.bot_username,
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
