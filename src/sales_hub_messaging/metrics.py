"""متریک‌های Prometheus — قابل مشاهده در ``/metrics``.

⭐ انگیزه: observability. بدون متریک، تشخیص کندی/خطای ارسال، انباشت outbox،
نرخ 429 وب‌هوک، یا صف CRM گیر‌کرده فقط از لاگ ممکن است. این متریک‌ها به
Grafana/Prometheus موجود می‌رسند.

طراحی:
  * ``prometheus_client`` یک وابستگی اختیاری است. اگر نصب نباشد، تمام فراخوانی‌ها
    (``.inc()``/``.observe()``/``.set()``) به‌صورت no-op ایمن работают و برنامه
    بدون نقص کار می‌کند؛ فقط ``/metrics`` تا زمان نصب پکیج 503 برمی‌گرداند.
  * همهٔ متریک‌ها در این ماژول متمرکزاند تا instrumentation در سراسر کد سبک
    و یکنواخت بماند.

متریک‌ها:
  * ``shm_sends_total{channel,status}``      — شمارش ارسال‌ها بر اساس نتیجه
  * ``shm_send_duration_seconds{channel}``    — هیستوگرام مدت فراخوانی آداپتور
  * ``shm_webhook_received_total{platform}``  — شمارش Update دریافتی
  * ``shm_webhook_rate_limited_total``        — شمارش رد به‌خاطر rate limit
  * ``shm_crm_note_write_total{result}``      — created / dedup_skipped / error
  * ``shm_outbox_depth{status}`` / ``shm_crm_sync_depth{status}`` — gauge صف

دور ۱۲ (فوق‌سنگین، observability):
  * ``shm_send_errors_total{channel,error_class}`` — طبقه‌بندی خطای ارسال
  * ``shm_sms_budget_blocked_total{tenant}`` — توقف به‌خاطر سقف بودجهٔ پیامک
  * ``shm_api_request_duration_seconds{method,path,status}`` — تأخیر API داخلی
  * ``shm_reaper_sweep_total{action}`` — اقدامات جاروی صف (unknown/cancelled/pruned)
"""

from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger(__name__)

try:  # وابستگی اختیاری
    from prometheus_client import (  # type: ignore[import-not-found]
        CONTENT_TYPE_LATEST,
        Counter,
        Gauge,
        Histogram,
        generate_latest,
    )

    _ENABLED = True
except ImportError:  # pragma: no cover — محیط بدون prometheus_client
    _ENABLED = False
    logger.info(
        "prometheus_client نصب نیست؛ متریک‌ها no-op هستند. نصب: pip install prometheus_client"
    )

    class _NoOp:
        """stub ایمن برای Counter/Histogram/Gauge — همهٔ فراخوانی‌ها no-op."""

        def labels(self, *a: Any, **kw: Any) -> _NoOp:
            return self

        def inc(self, *a: Any, **kw: Any) -> None: ...

        def observe(self, *a: Any, **kw: Any) -> None: ...

        def set(self, *a: Any, **kw: Any) -> None: ...

    Counter = Histogram = Gauge = _NoOp  # type: ignore[assignment,misc]

    def generate_latest() -> bytes:  # type: ignore[no-redef]
        return b""

    CONTENT_TYPE_LATEST = "text/plain; version=0.0.4; charset=utf-8"  # type: ignore[assignment,misc]


# ------------------------------------------------------------------ definitions

_NAMESPACE = "shm"

SENDS_TOTAL = Counter(
    f"{_NAMESPACE}_sends_total",
    "تعداد آیتم‌های ارسال‌شده بر اساس کانال و نتیجهٔ نهایی",
    ["channel", "status"],
) if _ENABLED else Counter()  # type: ignore[call-arg]

SEND_DURATION = Histogram(
    f"{_NAMESPACE}_send_duration_seconds",
    "مدت فراخوانی آداپتور ارسال (ثانیه) بر اساس کانال",
    ["channel"],
    buckets=(0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0),
) if _ENABLED else Histogram()  # type: ignore[call-arg]

WEBHOOK_RECEIVED = Counter(
    f"{_NAMESPACE}_webhook_received_total",
    "تعداد Update دریافتی وب‌هوک بر اساس پلتفرم",
    ["platform"],
) if _ENABLED else Counter()  # type: ignore[call-arg]

WEBHOOK_RATE_LIMITED = Counter(
    f"{_NAMESPACE}_webhook_rate_limited_total",
    "تعداد درخواست وب‌هوک ردشده به‌خاطر rate limit",
) if _ENABLED else Counter()  # type: ignore[call-arg]

TTL_CACHE_OPS = Counter(
    f"{_NAMESPACE}_ttl_cache_ops_total",
    "عملیات کش TTL بر اساس نام کش و نتیجه (hit/miss/expired/evicted/coalesced)",
    ["cache", "result"],
) if _ENABLED else Counter()  # type: ignore[call-arg]

API_RATE_LIMITED = Counter(
    f"{_NAMESPACE}_api_rate_limited_total",
    "درخواست‌های API ردشده به‌خاطر rate limit سطح مستأجر (پیشوند شناسه)",
    ["tenant"],
) if _ENABLED else Counter()  # type: ignore[call-arg]

CRM_NOTE_WRITE = Counter(
    f"{_NAMESPACE}_crm_note_write_total",
    "ثبت یادداشت CRM بر اساس نتیجه (created/dedup_skipped/error)",
    ["result"],
) if _ENABLED else Counter()  # type: ignore[call-arg]

OUTBOX_DEPTH = Gauge(
    f"{_NAMESPACE}_outbox_depth",
    "عمق صف outbox بر اساس وضعیت",
    ["status"],
) if _ENABLED else Gauge()  # type: ignore[call-arg]

CRM_SYNC_DEPTH = Gauge(
    f"{_NAMESPACE}_crm_sync_depth",
    "عمق صف همگام‌سازی CRM بر اساس وضعیت",
    ["status"],
) if _ENABLED else Gauge()  # type: ignore[call-arg]


SEND_ERRORS_TOTAL = Counter(
    f"{_NAMESPACE}_send_errors_total",
    "خطاهای ارسال بر اساس کانال و طبقهٔ خطا",
    ["channel", "error_class"],
) if _ENABLED else Counter()  # type: ignore[call-arg]

SMS_BUDGET_BLOCKED_TOTAL = Counter(
    f"{_NAMESPACE}_sms_budget_blocked_total",
    "توقف ارسال پیامک به‌خاطر سقف بودجهٔ روزانه (per-tenant)",
    ["tenant"],
) if _ENABLED else Counter()  # type: ignore[call-arg]

API_REQUEST_DURATION = Histogram(
    f"{_NAMESPACE}_api_request_duration_seconds",
    "تأخیر درخواست‌های API داخلی (middleware)",
    ["method", "path", "status"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0),
) if _ENABLED else Histogram()  # type: ignore[call-arg]

REAPER_SWEEP_TOTAL = Counter(
    f"{_NAMESPACE}_reaper_sweep_total",
    "اقدامات جاروی صف بر اساس نوع",
    ["action"],
) if _ENABLED else Counter()  # type: ignore[call-arg]


def metrics_response() -> tuple[bytes, str]:
    """پاسخ ``/metrics``: (body, content_type). اگر prometheus_client نصب نباشد،
    body خالی و content_type یک پیام خطاست (endpoint باید 503 برگرداند)."""
    return generate_latest(), CONTENT_TYPE_LATEST


def is_enabled() -> bool:
    return _ENABLED
