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
    TransientSendError,
    UnknownSendError,
)

logger = logging.getLogger(__name__)

_PHONE_RE = re.compile(r"^989\d{9}$")  # موبایل ایران: 98 + 9 + 9 رقم
MAX_SMS_TEXT_CHARS = 918  # 6×153 (GSM) یا 6×67 (UCS-2 فارسی) — سقف محافظه‌کارانه


# ------------------------------------------------------------------ delivery


class DeliveryProbeError(Exception):
    """گزارش تحویل (report_message) قابل دریافت/معتبر نبود — نه نتیجهٔ ارسال."""


class DeliveryStatus:
    """وضعیت تحویلِ طبقه‌بندی‌شده — فقط مقادیر قطعی فلپ می‌شوند."""

    DELIVERED = "DELIVERED"        # رسیده به گوشی — فقط این UNKNOWN→ACCEPTED می‌کند
    NOT_DELIVERED = "NOT_DELIVERED"  # فیلتر/نرسیدهٔ قطعی — UNKNOWN→FAILED
    PENDING = "PENDING"            # در صف/در حال ارسال — صبر (UNKNOWN می‌ماند)
    UNKNOWN = "UNKNOWN"            # ناشناخته — صبر (هرگز فلپ قطعی نمی‌زنیم)


#: نشانه‌های «رسیده به گوشی» — متن پنل (فارسی) + متداول انگلیسی + کد ۱ پنل.
#: ⚠️ نگاشت عددی ۱ (delivered) بر اساس قرارداد status=1 در پاسخ‌های پنل است؛
#: مقدار ناشناخته هرگز به این نبضه نمی‌افتد (defensive).
_DELIVERED_MARKS = ("رسیده به گوشی", "تحویل", "delivered")
_NOT_DELIVERED_MARKS = (
    "نرسیده به گوشی", "فیلتر", "شماره اشتباه", "blacklist",
    "undelivered", "not delivered", "failed", "invalid",
)
_PENDING_MARKS = ("در صف", "در حال ارسال", "ارسال شده به مخابرات", "pending", "queue")


def classify_delivery(response: dict[str, Any]) -> tuple[str, str]:
    """طبقه‌بندی محافظه‌کارانهٔ پاسخ گزارش تحویل SMS.ir.

    ورودی: پاسخ JSON آمد از ``report_message`` (``status``/``data`` و چند
    املای ممکنِ فیلد وضعیت). خروجی: (DeliveryStatus، توضیح کوتاه).

    قاعدهٔ طلایی reconcile: «UNKNOWN قطعی‌سازی نمی‌شود» — فقط نشانه‌های
    صریحِ رسیده/نرسیدهٔ قطعی فلپ می‌زنند؛ هر چیز دیگری PENDING/UNKNOWN
    می‌ماند تا چرخهٔ بعدی. هیچ عدد/متنی که شناخته نشود هیچ‌وقت FAILED نمی‌سازد.
    """
    data = response.get("data") if isinstance(response.get("data"), dict) else {}
    # چند املای ممکن فیلد وضعیت — پکیج رسمی parse نمی‌کند، پس defensive می‌گیریم.
    raw = ""
    for key in ("DeliveredStatus", "delivered_status", "deliveredStatus",
                "status", "Status", "deliveryStatus"):
        value = data.get(key)
        if value is not None and str(value).strip():
            raw = str(value).strip()
            break
    if raw == "":
        # در پکیج رسمی status=1 یعنی درخواست موفق (نه تحویل!) — پس فقط
        # «1» را delivered نمی‌گیریم مگر در فیلد وضعیتِ بالا.
        return DeliveryStatus.UNKNOWN, "فیلد وضعیت تحویل در پاسخ نبود"
    norm = raw.lower()
    # ⚠️ ترتیب مهم: «نرسیده به گوشی» زیررشتهٔ «رسیده به گوشی» است (نِ پیوسته)
    # — نشانه‌های NOT_DELIVERED باید قبل از DELIVERED چک شوند وگرنه پیامکِ
    # نرسیده «رسیده» طبقه‌بندی می‌شد (باگ واقعی که تست گرفت).
    if any(m in raw or m in norm for m in _NOT_DELIVERED_MARKS):
        return DeliveryStatus.NOT_DELIVERED, raw
    if any(m in raw or m in norm for m in _DELIVERED_MARKS):
        return DeliveryStatus.DELIVERED, raw
    if any(m in raw or m in norm for m in _PENDING_MARKS):
        return DeliveryStatus.PENDING, raw
    # عدد خام؟ «1» در پنل sms.ir در فیلد وضعیت = رسیده (قرارداد پنل)؛ بقیه
    # اعداد ناشناخته‌اند → UNKNOWN (بدون فلپ قطعی).
    if norm in {"1", "true"}:
        return DeliveryStatus.DELIVERED, f"کد وضعیت ۱ (delivered): {raw}"
    return DeliveryStatus.UNKNOWN, f"مقدار وضعیت شناخته‌نشده: {raw}"


# ------------------------------------------------------------- credit control


def sms_parts(text: str) -> int:
    """تعداد پارت (کسر اعتبار) یک متن پیامک.

    * لاتین/GSM-7: پارت اول ۱۶۰ کاراکتر، پارت‌های بعدی ۱۵۳ (فضای UDH).
    * فارسی/یونیکد (UCS-2): پارت اول ۷۰، بعدی ۶۷ — یعنی متن فارسیِ ۲۰۰ کاراکتری
      **۳ پارت = ۳ برابر کسر اعتبار** است؛ همان چیزی که کاربران غافلگیر می‌کند.
    تقریبِ محافظه‌کارانه: هر کاراکتر غیر-ASCII → UCS-2 (روی‌داد نادرِ
    ترکیب‌های خاص GSM-7 extended فقط کسر را کم می‌کند، نه زیاد).
    """
    if not text:
        return 0
    if all(ord(c) < 128 for c in text):
        return 1 if len(text) <= 160 else -(-len(text) // 153)
    return 1 if len(text) <= 70 else -(-len(text) // 67)


def fit_sms_caption(caption: str, *, max_parts: int = 3) -> str:
    """کوتاه‌کردن کپشن پیامک به سقف پارت — **کد پیگیری (خط آخر) هرگز حذف نمی‌شود**.

    کپشن صف = ``{متن}\n(کد پیگیری: …)``؛ وقتی متن از سقف پارت بیشتر شود، فقط
    «متن» کوتاه می‌شود (با «…») تا کسر اعتبار قابل پیش‌بینی بماند. ``max_parts``
    صفر یا منفی = بدون سقف.
    """
    if not caption or max_parts <= 0 or sms_parts(caption) <= max_parts:
        return caption
    # جداکردن خط کد پیگیری (آخرین «\n(کد پیگیری: …)») — اگر نبود، کل متن بدنه است.
    marker = "\n(کد پیگیری: "
    cut = caption.rfind(marker)
    body, tail = (caption[:cut], caption[cut:]) if cut != -1 else (caption, "")
    per = 153 if all(ord(c) < 128 for c in body) else 67
    budget = max(per, max_parts * per - len(tail) - 1)  # -1 جای «…»
    body = body[:budget].rstrip() + "…"
    return body + tail


def to_smsir_mobile(raw: str) -> str:
    """نرمال‌سازی شمارهٔ موبایل ایران به فرمت پنل SMS.ir (``09XXXXXXXXX``).

    ورودی‌های پذیرفتنی: ``09121234567``، ``+989121234567``، ``00989121234567``،
    ``989121234567``، ``9121234567``. هر چیز دیگر → PermanentSendError.
    ارقام فارسی (۰۹۱۲…) و عربی (٠٩١٢…) هم پذیرفته می‌شوند.
    """
    # نرمال‌سازی ارقام فارسی/عربی به لاتین
    persian_digits = "۰۱۲۳۴۵۶۷۸۹"
    arabic_digits = "٠١٢٣٤٥٦٧٨٩"
    trans = str.maketrans(persian_digits + arabic_digits, "0123456789" * 2)
    digits = re.sub(r"\D", "", str(raw).translate(trans))
    if digits.startswith("0098"):
        digits = "98" + digits[4:]
    elif digits.startswith("98") and len(digits) == 12:
        pass
    elif digits.startswith("0") and len(digits) == 11:
        digits = "98" + digits[1:]
    elif len(digits) == 10 and digits.startswith("9") and not digits.startswith("98"):
        digits = "98" + digits
    if not _PHONE_RE.fullmatch(digits):
        raise PermanentSendError(
            "smsir_invalid_phone",
            f"شمارهٔ موبایل «{raw}» به فرمت قابل قبول SMS.ir (989 + ۹ رقم) تبدیل نشد.",
        )
    return "0" + digits[2:]


class SmsIrAdapter(MessagingAdapter, BaseHttpAdapter):
    """پیامک واقعی GSM — فقط متن؛ برای مخاطبانی که بله ندارند."""
    # ⭐ SMS.ir idempotency ندارد و پیام را charge می‌کند → 5xx را UnknownSendError
    # کن (send_text هم همین تبدیل را داشت؛ حالا در源头 http_base انجام می‌شود).
    _idempotent = False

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
        self._line = str(settings.line_number)
        # نرخ ارسال به تفکیک مستأجر (SendWorker._pace این را می‌خواند)
        self.min_interval_s = settings.min_interval_s

    # ------------------------------------------------------------------ sends

    async def send_text(
        self, to: str, text: str, *, idempotency_key: str | None = None
    ) -> AdapterResult:
        """ارسال پیامک متنی — POST /v1/send/bulk/ (مطابق پکیج رسمی IPeCompany).

        ⚠️ SMS.ir idempotency سمت سرور ندارد — هر فراخوانی = یک پیامک = کسر اعتبار.
        نگاشت خطاها تضمین می‌کند که حداکثر یک کسر اعتبار به ازای هر درخواست رخ دهد:
          * خطای HTTP 5xx → UnknownSendError (بدون retry؛ پیام ممکن است رسیده باشد)
          * خطای timeout/شبکه → UnknownSendError (همان)
          * خطای HTTP 429 → TransientSendError (retry بی‌خطر؛ پیام هنوز ارسال نشده)
          * خطای HTTP 401/403 → PermanentSendError (بدون retry)
          * سایر HTTP 4xx → PermanentSendError (بدون retry)
          * پاسخ status != 1 → PermanentSendError (بدون retry)
        """
        if not isinstance(text, str) or not text.strip():
            raise PermanentSendError(
                "smsir_empty_text",
                "متن پیام خالی است؛ پیامک واقعی به متن غیرخالی نیاز دارد.",
            )
        if len(text) > MAX_SMS_TEXT_CHARS:
            raise PermanentSendError(
                "smsir_text_too_long",
                f"متن پیام {len(text)} کاراکتر است؛ سقف SMS.ir {MAX_SMS_TEXT_CHARS} "
                f"کاراکتر است (هر ۶۷ کاراکتر فارسی = ۱ پیامک = ۱ کسر اعتبار).",
            )
        mobile = to_smsir_mobile(to)
        body: dict[str, Any] = {
            "lineNumber": self._line,
            "MessageText": text,
            "Mobiles": [mobile],
        }
        try:
            response = await self._post("v1/send/bulk/", json=body)
        except _HttpError as exc:
            # http_base فقط 4xx (غیر 429) را به‌عنوان _HttpError پرتاب می‌کند.
            if exc.status_code in (401, 403):
                raise PermanentSendError(
                    "smsir_unauthorized",
                    f"کلید API پنل SMS.ir نامعتبر است (HTTP {exc.status_code}).",
                ) from exc
            raise PermanentSendError(
                f"smsir_http_{exc.status_code}",
                f"خطای HTTP پنل SMS.ir: {exc}",
                detail=exc.detail,
            ) from exc
        except TransientSendError as exc:
            # http_base 429 و 5xx را به‌عنوان TransientSendError پرتاب می‌کند.
            # 429 = rate limit → retry بی‌خطر (پیام هنوز ارسال نشده).
            # 5xx/timeout = پیام ممکن است ارسال شده باشد → UnknownSendError (بدون retry).
            if exc.code == "rate_limited":
                raise  # 429 → retry با retry_after
            if exc.code in ("connect_timeout", "connect_error", "pool_timeout"):
                # درخواست هرگز به سرور نرسیده → retry بی‌خطر (هیچ کسر اعتباری رخ نداده)
                raise
            # 5xx → پیام ممکن است در سمت سرور ثبت شده باشد → UNKNOWN (منع retry خودکار)
            raise UnknownSendError(
                "smsir_server_error",
                f"خطای سرور/شبکه SMS.ir ({exc.code})؛ "
                f"پیام ممکن است ارسال شده باشد. {exc}",
            ) from exc
        except UnknownSendError:
            # timeout از http_base → مستقیماً propagates (بدون retry)
            raise
        status = response.get("status")
        if str(status) != "1":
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
        except Exception:
            logger.warning("smsir health_check ناموفق بود", exc_info=True)
            return False
        return str(body.get("status")) == "1"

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
        if str(body.get("status")) != "1":
            return False, f"کلید معتبر نیست؛ پاسخ پنل: {body.get('message') or body}"
        credit = _extract_credit(body)
        return True, f"کلید SMS.ir معتبر است (اعتبار پنل: {credit})"

    # ------------------------------------------------------- delivery report

    async def report_message(self, message_id: str) -> dict[str, Any]:
        """گزارش وضعیت یک پیام ارسال‌شده — GET /v1/send/{message_id}/.

        قرارداد «رسمی» از پکیج مرجع IPeCompany/SmsPanelV2.Python
        (``report_message``): GET با هدر X-API-KEY؛ پاسخ JSON با
        ``status``/``data``. شکل دقیقِ فیلدهای وضعیت در پکیج رسمی parse
        نمی‌شود؛ ``classify_delivery`` پس defensive است و مقدار ناشناخته
        هرگز به FAILED قطعی ترجمه نمی‌شود.
        """
        try:
            return await self._get(f"v1/send/{message_id}/")
        except TransientSendError as exc:
            # 429/timeout گزارش را می‌کشد — گزارشِ بعدی چرخهٔ reconcile می‌گیرد.
            raise DeliveryProbeError(
                f"smsir_report_transient:{exc.code}", str(exc)
            ) from exc
        except _HttpError as exc:
            if exc.status_code == 404:
                # شناسهٔ پیام ناشناخته/گزارش پاک‌شده — قطعی؛ دیگر پرسیده نشود.
                raise DeliveryProbeError(
                    "smsir_report_not_found", f"گزارش پیام {message_id} یافت نشد (404)."
                ) from exc
            raise DeliveryProbeError(
                f"smsir_report_http_{exc.status_code}", str(exc)
            ) from exc

    # ---------------------------------------------------------------- helpers

    @staticmethod
    def _result(response: dict[str, Any]) -> AdapterResult:
        """استخراج شناسهٔ پیام — پنل packId/messageIds با چند املا برمی‌گرداند.

        رفع باگ: نبود message_id در پاسخ status=1 غیرمنتظره است → UnknownSendError.
        """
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
        if message_id is None:
            raise UnknownSendError(
                "smsir_no_message_id",
                "پاسخ SMS.ir status=1 است ولی شناسه پیام ندارد؛ وضعیت مبهم است.",
            )
        return AdapterResult(
            external_message_id=str(message_id),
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
