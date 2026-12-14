"""آداپتور پیامک واقعی (GSM) — پنل SMS.ir شرکت IPeCompany.

* مرجع رسمی: https://github.com/IPeCompany (پکیج SmsPanelV2.Python —
  sms_ir/async_services/__init__.py همین نگاشت‌ها را دارد).
* آدرس‌ها (همه با هدر ``X-API-KEY``):
    POST {base}/v1/send/bulk/    — ارسال به یک/چند شماره: {lineNumber,
                                   MessageText, Mobiles:[09…]}
    GET  {base}/v1/credit/       — اعتبار پنل (برای verify بدون هزینهٔ ارسال)
    GET  {base}/v1/line/         — شماره خطوط فعال
* فرمت شماره: ``09XXXXXXXXX`` — 98/+98/0098912… و ارقام فارسی نرمال می‌شوند؛
  نامعتبرها با خطای قطعی رد می‌شوند.
* پاسخ موفق: ``{"status": 1, "message": "…", "data": {…}}``؛ هر ``status``
  دیگری خطای پنل است (اعتبار ناکافی/شمارهٔ نامعتبر/خط ارسال نامعتبر…) و
  قطعی طبقه‌بندی می‌شود تا ارسال مجدد خودکارِ بی‌دلیل انجام نشود.
* ⚠️ پیامک واقعی پیوست فایل ندارد: ``send_document`` خطای قطعی می‌دهد؛
  کمپین با smsir باید فقط-متن باشد (متن می‌تواند لینک استارت ربات بله را
  داشته باشد — فایل پس از استارت، در خود بله ارسال می‌شود).
"""

from __future__ import annotations

import logging
import re
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from sales_hub_messaging.adapters.http_base import BaseHttpAdapter, _HttpError
from sales_hub_messaging.config import SmsIrSettings
from sales_hub_messaging.domain.enums import Channel
from sales_hub_messaging.domain.ports import (
    AdapterResult,
    MessagingAdapter,
    PermanentSendError,
    UnknownSendError,
)

logger = logging.getLogger(__name__)

_PHONE_RE = re.compile(r"^98\d{10}$")


def to_smsir_mobile(raw: str) -> str:
    """نرمال‌سازی شمارهٔ موبایل ایران به فرمت پنل SMS.ir (``09XXXXXXXXX``).

    ورودی‌های پذیرفتنی: ``09121234567``، ``+989121234567``، ``00989121234567``،
    ``989121234567``، ``9121234567``. هر چیز دیگر → PermanentSendError.
    """
    digits = re.sub(r"\D", "", str(raw))
    if digits.startswith("0098"):
        digits = "98" + digits[4:]
    elif digits.startswith("98") and len(digits) == 12:
        pass
    elif digits.startswith("0") and len(digits) == 11:
        digits = "98" + digits[1:]
    elif len(digits) == 10 and digits.startswith("9"):
        digits = "98" + digits
    if not _PHONE_RE.fullmatch(digits):
        raise PermanentSendError(
            "smsir_invalid_phone",
            f"شمارهٔ موبایل «{raw}» به فرمت قابل قبول SMS.ir (09 + ۹ رقم) تبدیل نشد.",
        )
    return "0" + digits[2:]


class SmsIrAdapter(MessagingAdapter, BaseHttpAdapter):
    """پیامک واقعی GSM — فقط متن؛ برای مخاطبانی که بله ندارند."""

    channel = Channel.SMSIR

    def __init__(self, settings: SmsIrSettings) -> None:
        if not (settings.api_key and settings.line_number):
            raise ValueError(
                "SHM_SMSIR__API_KEY / SHM_SMSIR__LINE_NUMBER تنظیم نشده است"
            )
        super().__init__(
            base_url=settings.base_url,
            proxy=settings.proxy,
            default_headers={
                "X-API-KEY": settings.api_key,
                "ACCEPT": "application/json",
            },
        )
        self._line = settings.line_number
        # نرخ ارسال به تفکیک مستأجر (SendWorker._pace این را می‌خواند)
        self.min_interval_s = settings.min_interval_s

    # ------------------------------------------------------------------ sends

    async def send_text(
        self, to: str, text: str, *, idempotency_key: str | None = None
    ) -> AdapterResult:
        """ارسال پیامک متنی — POST /v1/send/bulk/ (مطابق پکیج رسمی IPeCompany).

        ⚠️ SMS.ir idempotency سمت سرور ندارد — هر فراخوانی = یک پیامک = کسر اعتبار.
        بنابراین:
          * خطای timeout/شبکه → UnknownSendError (نه Transient) تا retry خودکار
            نشود و اعتبار اضافی کسر نشود. پیام ممکن است رسیده باشد؛ reconcile
            انسانی لازم است.
          * خطای body-level (status != 1) → PermanentSendError (بدون retry).
          * خطای HTTP 401/403 → PermanentSendError (بدون retry).
          * خطای HTTP 5xx → UnknownSendError (پیام ممکن است رسیده باشد).
          * خطای HTTP 4xx (غیر 401/403) → PermanentSendError (بدون retry).

        این نگاشت تضمین می‌کند که به ازای هر درخواست ارسال، حداکثر یک کسر
        اعتبار رخ دهد — نه چند بار.
        """
        mobile = to_smsir_mobile(to)
        body: dict[str, Any] = {
            "lineNumber": self._line,
            "MessageText": text,
            "Mobiles": [mobile],
        }
        try:
            response = await self._post("v1/send/bulk/", json=body)
        except _HttpError as exc:
            if exc.status_code in (401, 403):
                raise PermanentSendError(
                    "smsir_unauthorized",
                    f"کلید API پنل SMS.ir نامعتبر است (HTTP {exc.status_code}).",
                ) from exc
            if exc.status_code == 429:
                # Rate limit — retry بی‌خطر است چون پیام هنوز ارسال نشده.
                from sales_hub_messaging.domain.ports import TransientSendError
                raise TransientSendError(
                    "smsir_rate_limited",
                    "محدودیت نرخ SMS.ir (429)؛ retry امن است.",
                    retry_after_s=60,
                    detail=exc.detail,
                ) from exc
            if exc.status_code >= 500:
                # 5xx: سرور خطا داده ولی پیام ممکن است ارسال شده باشد.
                # UnknownSendError = بدون retry خودکار (جلوگیری از کسر اعتبار مضاعف).
                raise UnknownSendError(
                    "smsir_server_error",
                    f"خطای سرور SMS.ir (HTTP {exc.status_code})؛ "
                    f"پیام ممکن است ارسال شده باشد. بدنه: {_safe_body_text(exc)}",
                ) from exc
            # سایر 4xx = قطعی (بدون retry)
            raise PermanentSendError(
                f"smsir_http_{exc.status_code}",
                f"خطای HTTP پنل SMS.ir: {exc}",
                detail=exc.detail,
            ) from exc
        status = response.get("status")
        if status != 1:
            # وضعیت‌های پنل: اعتبار ناکافی/شمارهٔ مسدود/خط نامعتبر/… — قطعی.
            raise PermanentSendError(
                f"smsir_status_{status}",
                f"خطای پنل SMS.ir (status={status}): "
                f"{str(response.get('message') or '')[:300]}",
                detail={"body": response},
            )
        return self._result(response)

    async def send_document(
        self, to: str, file_path: Path, caption: str = "", *,
        idempotency_key: str | None = None,
    ) -> AdapterResult:
        """پیامک واقعی پیوست فایل ندارد — خطای قطعی با راهنمای مسیر درست."""
        raise PermanentSendError(
            "smsir_files_unsupported",
            "پیامک واقعی (SMS.ir) قابلیت ارسال فایل ندارد. برای فایل: از کانال "
            "bale_safir استفاده کنید (فایل تا ۵۰۰MB داخل بله) یا کمپین را فقط-متن "
            "بفرستید — متن شامل لینک استارت ربات است و فایل پس از استارت کاربر، "
            "خودکار در بله ارسال می‌شود.",
        )

    # ----------------------------------------------------------------- health

    async def health_check(self) -> bool:
        try:
            body = await self._get("v1/credit/")
        except Exception:  # noqa: BLE001 — هر خطایی یعنی کانال ناسالم است
            return False
        return body.get("status") == 1

    async def verify_credentials(self) -> tuple[bool, str]:
        """تأیید کلید API با GET /v1/credit/ — بدون مصرف اعتبار ارسال."""
        try:
            body = await self._get("v1/credit/")
        except _HttpError as exc:
            if exc.status_code in (401, 403):
                return False, f"کلید API پنل SMS.ir نامعتبر است (HTTP {exc.status_code})"
            return False, f"تأیید ناموفق: HTTP {exc.status_code}: {exc}"
        except Exception as exc:  # noqa: BLE001
            return False, f"تأیید ناموفق: {exc}"
        if body.get("status") != 1:
            return False, f"کلید معتبر نیست؛ پاسخ پنل: {body.get('message') or body}"
        credit = _extract_credit(body)
        return True, f"کلید SMS.ir معتبر است (اعتبار پنل: {credit})"

    # ---------------------------------------------------------------- helpers

    async def _get(self, path: str) -> dict[str, Any]:
        """GET ساده برای credit/line — با همان نقشهٔ خطای پایه (http_base._get)."""
        return await super()._get(path)

    @staticmethod
    def _result(response: dict[str, Any]) -> AdapterResult:
        """استخراج شناسهٔ پیام — پنل packId/messageIds با چند املا برمی‌گرداند."""
        data = response.get("data") or {}
        if not isinstance(data, dict):
            data = {}
        message_id: Any = None
        for key in ("messageIds", "message_ids", "MessageIds"):
            value = data.get(key)
            if isinstance(value, list) and value:
                message_id = value[0]
                break
        if message_id is None:
            for key in ("packId", "pack_id", "PackId", "id"):
                if data.get(key) is not None:
                    message_id = data.get(key)
                    break
        return AdapterResult(
            external_message_id=str(message_id) if message_id is not None else None,
            sent_at=datetime.now(UTC),
            raw={"status": response.get("status"), "data": data},
        )


def _extract_credit(body: dict[str, Any]) -> str:
    data = body.get("data")
    if isinstance(data, dict):
        for key in ("credit", "Credit", "amount"):
            if data.get(key) is not None:
                return str(data[key])
    if body.get("credit") is not None:
        return str(body["credit"])
    return "نامشخص"


def _safe_body_text(exc: _HttpError) -> str:
    """استخراج متن کوتاه از بدنهٔ خطا برای لاگ."""
    body = exc.body or {}
    return str(body.get("message") or body.get("Message") or str(body))[:200]
