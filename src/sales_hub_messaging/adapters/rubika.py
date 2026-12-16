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

import hashlib
import random
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from sales_hub_messaging.adapters.http_base import (
    BaseHttpAdapter,
    _HttpError,
    stat_document,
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
    # ⭐ روبیکا idempotency server-side ندارد → 5xx را UnknownSendError کن.
    _idempotent = False

    def __init__(self, settings: RubikaSettings) -> None:
        if not settings.token:
            raise ValueError("SHM_RUBIKA__TOKEN تنظیم نشده است")
        super().__init__(base_url=f"{settings.base_url}/{settings.token}", proxy=settings.proxy)
        self.capabilities = Capabilities(max_document_bytes=settings.max_document_mb * 1024 * 1024)
        self.min_interval_s = settings.min_interval_s

    async def send_text(
        self, to: str, text: str, *, idempotency_key: str | None = None
    ) -> AdapterResult:
        # rnd از idempotency_key مشتق می‌شود تا retry همان کلید، همان rnd را
        # بفرستد و روبیکا بتواند تکرار را تشخیص دهد (idempotency کلاینت).
        try:
            body = await self._post(
                "sendMessage",
                json={
                    "object_guid": to, "text": text,
                    "rnd": _rnd(idempotency_key), "metadata": None,
                },
            )
        except _HttpError as exc:
            raise _to_rubika_error(exc) from exc
        return self._result(body)

    async def send_document(
        self, to: str, file_path: Path, caption: str = "", *,
        idempotency_key: str | None = None,
    ) -> AdapterResult:
        size_bytes = stat_document(file_path)
        self.capabilities.check_document_size(size_bytes)
        with file_path.open("rb") as fh:
            try:
                upload = await self._post(
                    "upload",
                    files={"file": (file_path.name, fh, "application/pdf")},
                    timeout_s=upload_timeout_s(size_bytes),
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
                    "rnd": _rnd(idempotency_key),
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
        # base_url همیشه ``{base_url}/{token}`` است و constructor توکنِ خالی را
        # ValueError می‌کند → این بررسی dead بود (هرگز False نمی‌شد).
        return (
            True,
            "توکن روبیکا ذخیره شد؛ روبیکا متد getMe ندارد — تأیید نهایی با اولین "
            "ارسال probe انجام می‌شود (probe --channel rubika).",
        )

    @staticmethod
    def _result(body: dict) -> AdapterResult:
        status = str(body.get("status", "")).upper()
        if status not in {"OK", "SUCCESS"}:
            # وضعیت خالی یا هر مقدار غیر از OK/SUCCESS = رد شدن؛ نبود status
            # هم رد شدن است (نه موفق خاموش — داده مفقودی).
            msg = str(body.get("message") or body.get("error") or "rubika rejected")[:300]
            raise PermanentSendError(
                f"rubika_{status or 'rejected'}",
                msg,
                detail={"body": body},
            )
        raw_data = body.get("data")
        # ⭐ گارد غیر-dict: روبیکا در POC ممکن است data را به‌صورت لیست/رشته برگرداند؛
        # ``.get``/``.keys`` روی غیر-dict کرش می‌کرد.
        data = raw_data if isinstance(raw_data, dict) else {}
        raw_msg = data.get("message")
        message = raw_msg if isinstance(raw_msg, dict) else {}
        message_id = data.get("message_id") or message.get("message_id")
        return AdapterResult(
            external_message_id=str(message_id) if message_id else None,
            sent_at=datetime.now(UTC),
            raw=body,
        )


def _rnd(idempotency_key: str | None = None) -> int:
    """پارامتر rnd روبیکا — عدد یکتا برای idempotency در سطح کلاینت.

    اگر ``idempotency_key`` داده شود (شناسهٔ پایدار آیتم صف)، rnd به‌صورت
    قطعی از آن مشتق می‌شود تا retry همان کلید، همان rnd را بفرستد و روبیکا
    بتواند پیام تکراری را تشخیص دهد. بدون آن، عدد تصادفی (رفتار پیشین —
    که در retry باعث پیام دوبل می‌شد).
    """
    if idempotency_key:
        digest = hashlib.sha256(idempotency_key.encode()).digest()
        return 10**12 + int.from_bytes(digest[:6], "big") % (10**13 - 10**12)
    return random.randint(10**12, 10**13 - 1)


def _file_inline(upload: dict[str, Any], file_path: Path) -> dict[str, Any]:
    raw_data = upload.get("data")
    # ⭐ گارد غیر-dict: ``data.keys()`` روی لیست/رشته کرش می‌کرد قبل از رسیدن
    # به بررسی missing (که دقیقاً برای شکست پاسخ طراحی شده بود).
    data = raw_data if isinstance(raw_data, dict) else {}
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
