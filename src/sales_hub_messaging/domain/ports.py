"""Portها (قراردادها) — تنها چیزی که لایهٔ ارسال از کانال‌ها و CRM می‌داند.

هر پیام‌رسان یک ``MessagingAdapter`` پیاده‌سازی می‌کند (بخش ۷.۴ سند:
``Contracts/MessengerAdapter``). لایهٔ Sending فقط با این قرارداد کار می‌کند؛
تغییر API یک کانال هرگز منطق ارسال/صف را تغییر نمی‌دهد (NFR-08).
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

from sales_hub_messaging.domain.enums import Channel, ErrorClass


@dataclass(frozen=True, slots=True)
class AdapterResult:
    """نتیجهٔ موفق یک ارسال."""

    external_message_id: str | None  # شناسهٔ پیام بیرونی «در صورت ارائه» توسط API
    sent_at: datetime
    raw: dict[str, Any] = field(default_factory=dict)  # برای ثبت در delivery_attempts.detail


class SendError(Exception):
    """خطای کلاس‌بندی‌شدهٔ ارسال — کلاس خطا سیاست Retry را تعیین می‌کند."""

    def __init__(
        self,
        error_class: ErrorClass,
        code: str,
        message: str = "",
        *,
        retry_after_s: int | None = None,
        detail: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message or code)
        self.error_class = error_class
        self.code = code
        self.retry_after_s = retry_after_s
        self.detail = detail or {}


class PermanentSendError(SendError):
    """خطای قطعی: chat_id نامعتبر، بات بلاک‌شده، اعتبار ناکافی، فایل بیش از سقف…

    تکرار خودکار انجام نمی‌شود؛ آیتم FAILED و علت برای کارشناس نمایش داده می‌شود.
    """

    def __init__(self, code: str, message: str = "", **kw: Any) -> None:
        super().__init__(ErrorClass.PERMANENT, code, message, **kw)


class TransientSendError(SendError):
    """خطای موقت: 429/5xx/قطع شبکه. با backoff (و احترام به retry_after) تکرار می‌شود."""

    def __init__(self, code: str, message: str = "", **kw: Any) -> None:
        super().__init__(ErrorClass.TRANSIENT, code, message, **kw)


class UnknownSendError(SendError):
    """درخواست ارسال شد ولی پاسخ (به‌سبب timeout) دریافت نشد.

    ⚠️ نکتهٔ حیاتی: پیام «ممکن است» در سمت پیام‌رسان ثبت شده باشد؛
    تکرار خودکار این وضعیت ممنوع است (FR-032). وضعیت UNKNOWN ثبت و به
    reconcile/بازبینی انسانی سپرده می‌شود.
    """

    def __init__(self, code: str, message: str = "", **kw: Any) -> None:
        super().__init__(ErrorClass.UNKNOWN, code, message, **kw)


@dataclass(frozen=True, slots=True)
class Capabilities:
    max_document_bytes: int | None = None

    def check_document_size(self, size_bytes: int) -> None:
        if self.max_document_bytes is not None and size_bytes > self.max_document_bytes:
            raise PermanentSendError(
                "file_too_large",
                f"حجم فایل {size_bytes} بایت بیش از سقف کانال "
                f"({self.max_document_bytes} بایت) است؛ پیش از فراخوانی API مسدود شد.",
            )


class MessagingAdapter(ABC):
    """قرارداد یکسان همهٔ کانال‌ها."""

    channel: type[Channel]  # مقدار Channel این آداپتور

    #: سقف‌های پشتیبانی‌شدهٔ کانال (پیش از فراخوانی API اعمال می‌شود — AT-08)
    capabilities: Capabilities = Capabilities()

    @abstractmethod
    async def send_text(
        self, to: str, text: str, *, idempotency_key: str | None = None
    ) -> AdapterResult:
        """ارسال متن به مقصد (chat_id / user_guid / phone بسته به کانال).

        ``idempotency_key``: شناسهٔ پایدار آیتم صف؛ کانال‌هایی که idempotency
        سمت سرور دارند (سفیر بله: ``request_id``) آن را به‌عنوان توکن رسمی
        پاس می‌کنند تا retry هیچ‌گاه دوبل نفرستد (FR-028).
        """

    @abstractmethod
    async def send_document(
        self, to: str, file_path: Path, caption: str = "", *,
        idempotency_key: str | None = None,
    ) -> AdapterResult:
        """ارسال فایل (PDF) به مقصد."""

    async def start(self) -> None:
        """آماده‌سازی منابع (اتصال دائم، session و…) در شروع worker."""

    async def close(self) -> None:
        """آزادسازی منابع در توقف worker."""

    @abstractmethod
    async def health_check(self) -> bool:
        """بررسی سلامت اتصال/توکن (مثلاً getMe)."""

    async def verify_credentials(self) -> tuple[bool, str]:
        """تأیید «اعتبارنامه‌های» کانال برای جریان onboarding مستأجر.

        خروجی: (ok, detail) — detail توضیح فارسی برای نمایش در پنل است.
        پیاده‌سازی پیش‌فرض به ``health_check`` تکیه می‌کند؛ کانال‌هایی که
        متد بی‌هزینهٔ بهتری دارند (getMe و…) آن را override می‌کنند. تأیید
        واقعی نهایی برای کانال‌های بدون getMe (ایتا/روبیکا) با اولین ارسال
        probe انجام می‌شود.
        """
        ok = await self.health_check()
        return ok, ("اتصال تأیید شد" if ok else "اتصال ناموفق بود")


class CrmError(Exception):
    """خطای سرویس SOAP پیام‌گستر — با کلاس transient/permanent."""

    def __init__(self, code: str, message: str = "", *, transient: bool = False) -> None:
        super().__init__(message or code)
        self.code = code
        self.transient = transient


class CrmGateway(ABC):
    """قرارداد CRM (پیام‌گستر) — خواندن اشخاص + ثبت «سابقهٔ بله» در پرونده.

    ⭐ سینک «سابقهٔ مکالمهٔ بله» (خواستهٔ کاربر: سنگین‌ترین آپدیتِ بله ↔
    پیام‌گستر — انتقال سوابق/ایجاد سابقه در پروندهٔ مشتری): ``save_business_note``
    دوباره بخشی از قرارداد است. فراخوانندهٔ آن فقط ``CrmSyncWorker`` (صف
    ``crm_activity_sync``) است؛ قاعدهٔ طلایی FR-036 برقرار است: خطای CRM هرگز
    باعث ارسال مجدد پیام نمی‌شود.
    """

    @abstractmethod
    async def find_persons(
        self,
        *,
        page_number: int = 1,
        page_size: int = 50,
        queries: list[dict[str, Any]] | None = None,
    ) -> Any:
        """صفحهٔ اشخاص — مبنای سینک مخاطبین (فقط خواندن)."""

    @abstractmethod
    async def get_person(self, person_id: str) -> dict[str, Any]:
        """جزئیات کامل یک شخص (PhoneContacts و…) — فقط خواندن."""

    @abstractmethod
    async def save_business_note(
        self,
        *,
        identity_id: str,
        subject: str,
        content: str,
        crm_object_type_code: str | None = None,
        dedup_marker: str | None = None,
    ) -> str | None:
        """ثبت یادداشت (سابقه) روی پروندهٔ هویت مشتری در پیام‌گستر.

        ``dedup_marker``: نشانهٔ یکتا در انتهای Subject — retryهایِ بعد از
        timeout یادداشت تکراری نمی‌سازند. CrmId ثبت‌شده برمی‌گردد (یا None).
        """

    @abstractmethod
    async def verify_connection(self) -> tuple[bool, str]:
        """تأیید اتصال: auth + ping + شمارش اشخاص (REST) یا WSDL (SOAP)."""

    @abstractmethod
    async def close(self) -> None:
        """بستن منابع شبکه."""
