"""آداپتور ایتا (EitaaYar Bot API رسمی).

* مستندات رسمی: https://github.com/eitaa/Documentation (SendMessage)
* Base URL: https://eitaayar.ir/api/{TOKEN}/{method}
* ⚠️ قواعد مهم مستندشده:
  - ارسال فقط به کاربری ممکن است که «Start/لینک مستقیم» را زده و اجازهٔ
    ارسال داده است (کلام مستند رسمی ایتا) → consent در لایهٔ Identity چک می‌شود.
  - هر پیام از «اعتبار برنامه» کسر می‌شود؛ در ابتدای ساخت برنامه ۵۰,۰۰۰
    پیام رایگان است و موجودی از پنل ایتایار خریداری می‌شود.
  - پاسخ موفق: {"ok": true, "result": "success"} — بدون شناسهٔ پیام.
* ارسال فایل با sendFile (multipart) طبق نمونهٔ کارفرما انجام می‌شود؛
  نام دقیق فیلدها/سقف حجم باید در POC با توکن آزمایشی نهایی شود.
"""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from sales_hub_messaging.adapters.http_base import (
    BaseHttpAdapter,
    _HttpError,
    stat_document,
    upload_timeout_s,
)
from sales_hub_messaging.config import EitaaSettings
from sales_hub_messaging.domain.enums import Channel
from sales_hub_messaging.domain.ports import (
    AdapterResult,
    Capabilities,
    MessagingAdapter,
    PermanentSendError,
    TransientSendError,
)


class EitaaAdapter(MessagingAdapter, BaseHttpAdapter):
    channel = Channel.EITAA
    # ⭐ ایتا idempotency ندارد و پیام را charge می‌کند → 5xx را UnknownSendError کن.
    _idempotent = False

    def __init__(self, settings: EitaaSettings) -> None:
        if not settings.token:
            raise ValueError("SHM_EITAA__TOKEN تنظیم نشده است")
        super().__init__(base_url=f"{settings.base_url}/{settings.token}", proxy=settings.proxy)
        self.capabilities = Capabilities(max_document_bytes=settings.max_document_mb * 1024 * 1024)
        self.min_interval_s = settings.min_interval_s

    async def send_text(
        self, to: str, text: str, *, idempotency_key: str | None = None
    ) -> AdapterResult:
        # idempotency_key در ایتا پشتیبانی سروری ندارد؛ صرفاً برای انطباق قرارداد است.
        try:
            body = await self._post("sendMessage", json={"chat_id": to, "text": text})
        except _HttpError as exc:
            raise _to_eitaa_error(exc) from exc
        return self._result(body)

    async def send_document(
        self, to: str, file_path: Path, caption: str = "", *,
        idempotency_key: str | None = None,
    ) -> AdapterResult:
        # ⭐ stat_document: FileNotFoundError → PermanentSendError("storage_file_missing")
        size_bytes = stat_document(file_path)
        self.capabilities.check_document_size(size_bytes)
        with file_path.open("rb") as fh:
            try:
                body = await self._post(
                    # طبق نمونهٔ کارفرما؛ نام دقیق فیلدها در POC نهایی می‌شود:
                    "sendFile",
                    data={"chat_id": to, "caption": caption},
                    files={"file": (file_path.name, fh, "application/pdf")},
                    timeout_s=upload_timeout_s(size_bytes),
                )
            except _HttpError as exc:
                raise _to_eitaa_error(exc) from exc
        return self._result(body)

    async def health_check(self) -> bool:
        # ایتا متد getMe ندارد؛ با یک درخواست sendMessage به chat_id نامعتبر
        # قابل تشخیص است ولی اعتبار مصرف می‌کند؛ سلامت با اولین ارسال واقعی سنجیده می‌شود.
        return True

    async def verify_credentials(self) -> tuple[bool, str]:
        """ایتا متد getMe ندارد؛ تأیید واقعی = ارسال probe واقعی.

        برای جلوگیری از مصرف اعتبار، در onboarding فقط ساختار اعتبارنامه چک
        و توضیح صادقانه برگردانده می‌شود؛ تأیید نهایی با اولین ارسال انجام می‌شود.
        """
        # base_url همیشه ``{base_url}/{token}`` است و constructor توکنِ خالی را
        # ValueError می‌کند → این بررسی dead بود (هرگز False نمی‌شد).
        return (
            True,
            "توکن ایتا ذخیره شد؛ ایتا متد getMe ندارد — تأیید نهایی با اولین "
            "ارسال probe انجام می‌شود (probe --channel eitaa).",
        )

    @staticmethod
    def _result(body: dict) -> AdapterResult:
        # ⭐ رفع باگ: نسخهٔ قبلی ``if not body.get("ok")`` بود که truthy-check
        # می‌کرد → پاسخ خطای ``{"ok": "false"}`` یا ``{"ok": "0"}`` به‌عنوان
        # موفقیت ثبت می‌شد و پیام ارسال‌نشده «تحویل‌شده» می‌ماند. حالا فقط
        # مقادیر واقعی موفقیت (True/1/"true") پذیرفته می‌شوند.
        ok = body.get("ok")
        if ok is not True and ok != 1 and str(ok).strip().lower() != "true":
            raise _body_error(body)
        return AdapterResult(
            external_message_id=None,  # ایتا شناسهٔ پیام باز نمی‌گرداند
            sent_at=datetime.now(UTC),
            raw=body,
        )


def _to_eitaa_error(exc: _HttpError) -> Exception:
    body = exc.body or {}
    message = _error_text(body) or f"HTTP {exc.status_code}"
    if exc.status_code == 429:
        return TransientSendError("eitaa_rate_limited", message, detail=exc.detail)
    return PermanentSendError(f"eitaa_http_{exc.status_code}", message, detail=exc.detail)


def _body_error(body: dict) -> PermanentSendError:
    message = _error_text(body) or "پاسخ ناموفق ایتایار"
    lowered = message.lower()
    # مستند رسمی فقط می‌گوید «هر جواب دیگری به معنای عدم موفقیت است»؛
    # خطاهای رایج اعتبار/مجوز را صریح کد می‌کنیم تا اپراتور سریع اقدام کند.
    if "credit" in lowered or "اعتبار" in lowered:
        return PermanentSendError(
            "eitaa_no_credit",
            "اعتبار ارسال برنامه ایتا کافی نیست؛ از پنل ایتایار شارژ کنید.",
            detail={"body": body},
        )
    if "permission" in lowered or "اجازه" in lowered or "start" in lowered:
        return PermanentSendError(
            "eitaa_no_consent",
            "کاربر اجازهٔ دریافت پیام (Start) را به برنامه نداده است.",
            detail={"body": body},
        )
    return PermanentSendError("eitaa_rejected", message, detail={"body": body})


def _error_text(body: dict[str, Any]) -> str:
    for key in ("error", "message", "detail", "result"):
        value = body.get(key)
        if isinstance(value, str) and value.strip():
            return value[:300]
    return ""
