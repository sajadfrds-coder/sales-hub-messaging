"""آداپتور تلگرام (Bot API رسمی).

* مستندات رسمی: https://core.telegram.org/bots/api
* Base URL: https://api.telegram.org/bot{TOKEN}/{method}
* محدودیت‌های مستند (Bot FAQ):
  - حدود ۳۰ پیام در ثانیه در کل (broadcast) و ~۱ پیام در ثانیه به یک chat؛
  - بات فقط می‌تواند به کاربری پیام دهد که قبلاً بات را start کرده است.
  - sendDocument از طریق HTTP حداکثر ۵۰MB (سرور محلی Bot API تا 2GB).
* ⚠️ عملیات: api.telegram.org از شبکهٔ ایران فیلتر است؛ تنظیم
  ``SHM_TELEGRAM_BOT__PROXY`` برای سرور On-Prem الزامی است.
"""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

from sales_hub_messaging.adapters.http_base import (
    BaseHttpAdapter,
    _HttpError,
    stat_document,
    upload_timeout_s,
)
from sales_hub_messaging.config import TelegramBotSettings
from sales_hub_messaging.domain.enums import Channel
from sales_hub_messaging.domain.ports import (
    AdapterResult,
    Capabilities,
    MessagingAdapter,
    PermanentSendError,
    TransientSendError,
)


class TelegramBotAdapter(MessagingAdapter, BaseHttpAdapter):
    channel = Channel.TELEGRAM_BOT
    # ⭐ Telegram Bot API idempotency ندارد → 5xx را UnknownSendError کن.
    _idempotent = False

    def __init__(self, settings: TelegramBotSettings) -> None:
        if not settings.token:
            raise ValueError("SHM_TELEGRAM_BOT__TOKEN تنظیم نشده است")
        super().__init__(
            base_url=f"{settings.base_url}/bot{settings.token}",
            proxy=settings.proxy,
        )
        self.capabilities = Capabilities(max_document_bytes=settings.max_document_mb * 1024 * 1024)
        self.min_interval_s = settings.min_interval_s

    async def send_text(
        self, to: str, text: str, *, idempotency_key: str | None = None
    ) -> AdapterResult:
        # idempotency_key در Bot API تلگرام پشتیبانی سروری ندارد؛ برای انطباق قرارداد است.
        try:
            body = await self._post("sendMessage", json={"chat_id": to, "text": text})
        except _HttpError as exc:
            raise _to_tg_error(exc) from exc
        return self._result(body)

    async def send_document(
        self, to: str, file_path: Path, caption: str = "", *,
        idempotency_key: str | None = None,
    ) -> AdapterResult:
        # ⭐ stat_document: FileNotFoundError → PermanentSendError("storage_file_missing")
        # (نه کرش خام → UnknownSendError که reconcile را آلوده می‌کند).
        size_bytes = stat_document(file_path)
        self.capabilities.check_document_size(size_bytes)
        with file_path.open("rb") as fh:
            try:
                body = await self._post(
                    "sendDocument",
                    data={"chat_id": to, "caption": caption},
                    files={"document": (file_path.name, fh, "application/pdf")},
                    timeout_s=upload_timeout_s(size_bytes),
                )
            except _HttpError as exc:
                raise _to_tg_error(exc) from exc
        return self._result(body)

    async def set_webhook(self, url: str) -> tuple[bool, str]:
        """ثبت Webhook برای دریافت /start ربات (استارتِ لینک پیامکی)."""
        try:
            body = await self._post("setWebhook", json={"url": url})
        except _HttpError as exc:
            return False, f"خطای HTTP {exc.status_code}: {exc}"
        ok = bool(body.get("ok"))
        return ok, str(body.get("description") or "ثبت شد")

    async def delete_webhook(self) -> tuple[bool, str]:
        try:
            body = await self._post("deleteWebhook")
        except _HttpError as exc:
            return False, f"خطای HTTP {exc.status_code}: {exc}"
        return bool(body.get("ok")), "deleteWebhook تلگرام اجرا شد"

    async def health_check(self) -> bool:
        try:
            body = await self._post("getMe")
        except Exception:  # noqa: BLE001 — هر خطایی یعنی کانال ناسالم است
            return False
        return bool(body.get("ok"))

    async def verify_credentials(self) -> tuple[bool, str]:
        """تأیید توکن بات تلگرام با getMe — بدون ارسال پیام."""
        try:
            body = await self._post("getMe")
        except Exception as exc:  # noqa: BLE001
            return False, f"getMe ناموفق: {exc}"
        raw_result = body.get("result")
        # ⭐ گارد غیر-dict: پاسخ ممال ممکن است result را به‌صورت غیر-dict برگرداند.
        result = raw_result if isinstance(raw_result, dict) else {}
        username = result.get("username") or "?"
        return True, f"توکن بات تلگرام معتبر است (@{username})"

    @staticmethod
    def _result(body: dict) -> AdapterResult:
        if not body.get("ok"):
            raise _body_error(body)
        raw_result = body.get("result")
        result = raw_result if isinstance(raw_result, dict) else {}
        message_id = result.get("message_id")
        return AdapterResult(
            external_message_id=str(message_id) if message_id else None,
            sent_at=datetime.now(UTC),
            raw=body,
        )


def _to_tg_error(exc: _HttpError) -> Exception:
    body = exc.body or {}
    description = str(body.get("description", ""))[:300]
    error_code = body.get("error_code") or exc.status_code
    if error_code == 429:
        retry_after = (body.get("parameters") or {}).get("retry_after")
        return TransientSendError(
            "tg_rate_limited", description, retry_after_s=retry_after, detail=exc.detail
        )
    if isinstance(error_code, int) and error_code >= 500:
        # خطای سرور تلگرام (مثل 500/502) موقت است — مثل نگاشت بله.
        return TransientSendError(f"tg_{error_code}", description, detail=exc.detail)
    return PermanentSendError(f"tg_{error_code}", description, detail=exc.detail)


def _body_error(body: dict) -> PermanentSendError:
    error_code = body.get("error_code") or "unknown"
    description = str(body.get("description", ""))[:300]
    return PermanentSendError(f"tg_{error_code}", description, detail={"body": body})
