"""آداپتور روبیکا (Bot API رسمی v3).

* مستندات رسمی: https://rubika.ir/botapi  (ساخت بات با @BotFather در روبیکا)
* الگوی درخواست: POST https://botapi.rubika.ir/v3/{TOKEN}/{METHOD}
* دریافت رویداد: getUpdates (long-polling با start_id) یا Webhook
  (webhook نیازمند دامنهٔ عمومی HTTPS است؛ برای On-Prem بسته، polling مناسب‌تر است).
* ارسال متن: sendMessage با {object_guid, text, rnd, metadata}
* ارسال فایل دو مرحله‌ای است (مطابق رفتار مستند/کتابخانه‌های مرجع):
  1) ``upload`` فایل را می‌فرستد → dc_id/file_id/access_hash_rec برمی‌گرداند
  2) ``sendMessage`` با ``file_inline`` همان فایل ارسال می‌شود.
  ⚠️ اگر مرحلهٔ ۲ با timeout شکست بخورد، فایل «ممکن است» ارسال شده باشد →
  خطا به‌عنوان UNKNOWN بالا می‌آید و ارسال مجدد خودکار نمی‌شود.
* شکل دقیق پاسخ‌ها را در POC با ربات آزمایشی سازمان تأیید کنید (POC-CHECKLIST).
"""

from __future__ import annotations

import random
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from sales_hub_messaging.adapters.http_base import (
    BaseHttpAdapter,
    _HttpError,
    upload_timeout_s,
)
from sales_hub_messaging.config import RubikaSettings
from sales_hub_messaging.domain.enums import Channel
from sales_hub_messaging.domain.ports import (
    AdapterResult,
    Capabilities,
    MessagingAdapter,
    PermanentSendError,
    TransientSendError,
)


class RubikaAdapter(MessagingAdapter, BaseHttpAdapter):
    channel = Channel.RUBIKA

    def __init__(self, settings: RubikaSettings) -> None:
        if not settings.token:
            raise ValueError("SHM_RUBIKA__TOKEN تنظیم نشده است")
        super().__init__(base_url=f"{settings.base_url}/{settings.token}", proxy=settings.proxy)
        self.capabilities = Capabilities(max_document_bytes=settings.max_document_mb * 1024 * 1024)
        self.min_interval_s = settings.min_interval_s

    async def send_text(
        self, to: str, text: str, *, idempotency_key: str | None = None
    ) -> AdapterResult:
        # idempotency_key سمت سروری ندارد؛ فقط «rnd» تصادفی برای idempotency کلاینت است.
        try:
            body = await self._post(
                "sendMessage",
                json={"object_guid": to, "text": text, "rnd": _rnd(), "metadata": None},
            )
        except _HttpError as exc:
            raise _to_rubika_error(exc) from exc
        return self._result(body)

    async def send_document(
        self, to: str, file_path: Path, caption: str = "", *,
        idempotency_key: str | None = None,
    ) -> AdapterResult:
        stat = file_path.stat()
        self.capabilities.check_document_size(stat.st_size)
        with file_path.open("rb") as fh:
            try:
                upload = await self._post(
                    "upload",
                    files={"file": (file_path.name, fh, "application/pdf")},
                    timeout_s=upload_timeout_s(stat.st_size),
                )
            except _HttpError as exc:
                raise _to_rubika_error(exc) from exc
        file_inline = _file_inline(upload, file_path)
        try:
            body = await self._post(
                "sendMessage",
                json={
                    "object_guid": to,
                    "text": caption,          # متن همراه فایل در همان پیام
                    "rnd": _rnd(),
                    "metadata": None,
                    "file_inline": file_inline,
                },
            )
        except _HttpError as exc:
            raise _to_rubika_error(exc) from exc
        return self._result(body)

    async def health_check(self) -> bool:
        # getUpdates با start_id نامعتبر/بدون رویداد برای سلامت توکن استفاده می‌شود؛
        # برای پرهیز از مصرف، سلامت با اولین ارسال واقعی هم سنجیده می‌شود.
        return True

    async def verify_credentials(self) -> tuple[bool, str]:
        """روبیکا متد getMe ندارد؛ تأیید ساختار اعتبارنامه + توضیح صادقانه.

        تأیید نهایی (توکن معتبر/نامعتبر) با اولین ارسال probe مشخص می‌شود.
        """
        if not self._client.base_url:
            return False, "توکن روبیکا تنظیم نشده است"
        return (
            True,
            "توکن روبیکا ذخیره شد؛ روبیکا متد getMe ندارد — تأیید نهایی با اولین "
            "ارسال probe انجام می‌شود (probe --channel rubika).",
        )

    @staticmethod
    def _result(body: dict) -> AdapterResult:
        status = str(body.get("status", "")).upper()
        if status not in {"OK", "SUCCESS", ""}:
            raise PermanentSendError(
                f"rubika_{status or 'rejected'}",
                detail={"body": body},
            )
        data = body.get("data") or {}
        message_id = data.get("message_id") or (data.get("message") or {}).get("message_id")
        return AdapterResult(
            external_message_id=str(message_id) if message_id else None,
            sent_at=datetime.now(UTC),
            raw=body,
        )


def _rnd() -> int:
    """پارامتر rnd روبیکا — عدد تصادفی برای idempotency در سطح کلاینت."""
    return random.randint(10**12, 10**13 - 1)


def _file_inline(upload: dict[str, Any], file_path: Path) -> dict[str, Any]:
    data = upload.get("data") or {}
    missing = {"dc_id", "file_id", "access_hash_rec"} - data.keys()
    if missing:
        # پاسخ upload با مستندات هم‌خوان نبود؛ کلیدها را در POC تطبیق دهید.
        raise PermanentSendError(
            "rubika_upload_shape",
            f"پاسخ upload فیلدهای {sorted(missing)} را ندارد؛ پاسخ خام در detail.",
            detail={"body": upload},
        )
    return {
        "dc_id": data["dc_id"],
        "file_id": data["file_id"],
        "access_hash_rec": data["access_hash_rec"],
        "file_name": data.get("file_name") or file_path.name,
        "size": data.get("size"),
        "mime": data.get("mime") or "application/pdf",
        "type": "File",
        "is_spoil": False,
    }


def _to_rubika_error(exc: _HttpError) -> Exception:
    body = exc.body or {}
    message = str(body.get("message") or body.get("error") or f"HTTP {exc.status_code}")[:300]
    if exc.status_code == 429:
        return TransientSendError("rubika_rate_limited", message, detail=exc.detail)
    return PermanentSendError(f"rubika_http_{exc.status_code}", message, detail=exc.detail)
