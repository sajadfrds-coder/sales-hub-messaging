"""شمارش‌ها/وضعیت‌ها — مطابق جدول ۱۰.۳ سند SRS."""

from __future__ import annotations

from enum import StrEnum


class Channel(StrEnum):
    BALE = "bale"                # Bot API (chat_id) — معمولی یا کسب‌وکاری
    BALE_SAFIR = "bale_safir"    # سرویس سفیر بله — ارسال با شماره موبایل (request_id رسمی)
    EITAA = "eitaa"
    RUBIKA = "rubika"
    TELEGRAM_BOT = "telegram_bot"
    TELEGRAM_USER = "telegram_user"

    @property
    def is_telegram_user(self) -> bool:
        return self is Channel.TELEGRAM_USER


class ItemStatus(StrEnum):
    """وضعیت ارسال «هر فایل» در «هر مقصد»."""

    PENDING = "PENDING"      # در صف؛ آمادهٔ claim توسط worker
    SENDING = "SENDING"      # claim شده؛ در حال فراخوانی API
    ACCEPTED = "ACCEPTED"    # API پیام‌رسان درخواست را پذیرفت (≠ تحویل قطعی)
    FAILED = "FAILED"         # خطای قطعی؛ تکرار خودکار بی‌فایده است
    UNKNOWN = "UNKNOWN"      # timeout/نامشخص — پیام ممکن است رسیده باشد؛ ارسال مجدد خودکار ممنوع
    CANCELLED = "CANCELLED"


class ErrorClass(StrEnum):
    PERMANENT = "permanent"   # خطای اعتبار/مجوز/سقف → تکرار نکن (مثلاً chat_id نامعتبر)
    TRANSIENT = "transient"  # 429/5xx/شبکه → با backoff تکرار کن
    UNKNOWN = "unknown"      # پاسخ نرسید ولی درخواست ممکن است ثبت شده باشد → UNKNOWN


class SyncStatus(StrEnum):
    """وضعیت همگام‌سازی سابقهٔ CRM (مستقل از وضعیت ارسال)."""

    PENDING = "PENDING"
    SYNCING = "SYNCING"
    SYNCED = "SYNCED"
    FAILED = "FAILED"
    NEEDS_REVIEW = "NEEDS_REVIEW"


class ContactStatus(StrEnum):
    PENDING = "PENDING"
    VERIFIED = "VERIFIED"
    REVOKED = "REVOKED"
    BLOCKED = "BLOCKED"
    UNKNOWN = "UNKNOWN"


class ConsentStatus(StrEnum):
    PENDING = "PENDING"
    GRANTED = "GRANTED"
    REVOKED = "REVOKED"


class ConsentEventType(StrEnum):
    STARTED = "STARTED"      # کاربر در پیام‌رسان Start/لینک مستقیم را زد (ایتا)
    GRANTED = "GRANTED"
    REVOKED = "REVOKED"
    BLOCKED = "BLOCKED"


class RequestStatus(StrEnum):
    DRAFT = "DRAFT"
    QUEUED = "QUEUED"
    PROCESSING = "PROCESSING"
    PARTIAL = "PARTIAL"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"
