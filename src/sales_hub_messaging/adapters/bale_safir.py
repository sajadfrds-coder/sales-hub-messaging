"""آداپتور بله — سرویس سفیر (Safir) — ارسال با «شماره موبایل» برای سازمان‌ها.

* مستندات رسمی: https://docs.bale.ai/safir
* آدرس‌ها:
    POST {base}/api/v3/send_message   (JSON؛ هدر ``api-access-key``)
    POST {base}/api/v3/upload_file    (multipart؛ فیلد ``file``؛ سقف ۵۰۰MB)
* فرمت شماره: دقیقاً ``98`` + ۱۰ رقم (``989xxxxxxxxx``)؛ صفر ابتدایی، +، خط تیره
  و فاصله قبل از ارسال نرمال‌سازی می‌شوند و نامعتبرها با خطای قطعی رد می‌شوند.
* ⭐ Idempotency رسمی: مستند سفیر تصریح می‌کند تکرار همان ``request_id``
  «پیام تکراری ارسال نمی‌کند». شناسهٔ آیتم صف (send_target_items.id) به‌عنوان
  ``request_id`` پاس می‌شود؛ بنابراین retry یک خطای موقت هرگز دوبل ارسال نمی‌کند.
* جدول خطاها (ErrorInfo.code):
    2  InternalServerError        → موقت (retry)
    3  RateLimitExceeded          → موقت (retry با backoff)
    4  InvalidInput                → قطعی
    8  InvalidPhone                → قطعی (شمارهٔ مخاطب نامعتبر)
    17 NotBaleUser                → قطعی (مشتری اکانت بله ندارد)
    20 PaymentRequired            → قطعی + هشدار اپراتور (شارژ پنل کسب‌وکار)
    21 MaximumContactLimitReached → قطعی + هشدار اپراتور
* ارسال فایل: یک‌بار ``upload_file`` (تا ۵۰۰MB) → ``file_id`` → ارسال مکرر با
  ``file_id`` (کش در حافظهٔ worker بر اساس مسیر+حجم+mtime فایل).
"""

from __future__ import annotations

import logging
import re
from collections import OrderedDict
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import uuid4

from sales_hub_messaging.adapters.http_base import (
    BaseHttpAdapter,
    _HttpError,
    stat_document,
    upload_timeout_s,
)
from sales_hub_messaging.config import BaleSafirSettings
from sales_hub_messaging.domain.enums import Channel
from sales_hub_messaging.domain.ports import (
    AdapterResult,
    Capabilities,
    MessagingAdapter,
    PermanentSendError,
    TransientSendError,
    UnknownSendError,
)

logger = logging.getLogger(__name__)

_PHONE_RE = re.compile(r"^989\d{9}$")  # موبایل ایران: 98 + 9 + 9 رقم

FILE_ID_CACHE_MAX = 128  # سقف کش file_id (رفع باگ بی‌سقف بودن حافظهٔ worker)

_PERSIAN_DIGITS = "۰۱۲۳۴۵۶۷۸۹"
_ARABIC_DIGITS = "٠١٢٣٤٥٦٧٨٩"
_DIGIT_TRANS = str.maketrans(_PERSIAN_DIGITS + _ARABIC_DIGITS, "0123456789" * 2)

_ERROR_NAMES: dict[int, str] = {
    2: "InternalServerError",
    3: "RateLimitExceeded",
    4: "InvalidInput",
    8: "InvalidPhone",
    17: "NotBaleUser",
    20: "PaymentRequired",
    21: "MaximumContactLimitReached",
}

_TRANSIENT_CODES = {2, 3}


def normalize_phone(raw: str) -> str:
    """نرمال‌سازی شمارهٔ موبایل ایران به فرمت سفیر (``989xxxxxxxxx``).

    ورودی‌های پذیرفتنی: ``09121234567``، ``+989121234567``، ``00989121234567``،
    ``989121234567``، ``9121234567``. هر چیز دیگر → ValueError → PermanentSendError.

    رفع باگ: ارقام فارسی (۰۹۱۲…) و عربی (٠٩١٢…) هم پذیرفته می‌شوند — CRM
    پیام‌گستر ممکن است شماره‌ها را با ارقام فارسی ذخیره کرده باشد.
    """
    text = str(raw).translate(_DIGIT_TRANS)
    digits = re.sub(r"\D", "", text)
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
            "safir_invalid_phone",
            f"شمارهٔ موبایل «{raw}» به فرمت قابل قبول سفیر (989 + ۹ رقم) تبدیل نشد.",
        )
    return digits


class BaleSafirAdapter(MessagingAdapter, BaseHttpAdapter):
    """سرویس سفیر بله — ارسال سازمانی به شماره موبایل (بدون نیاز به start بات)."""

    channel = Channel.BALE_SAFIR

    def __init__(self, settings: BaleSafirSettings) -> None:
        if not (settings.access_key and settings.bot_id):
            raise ValueError("SHM_BALE_SAFIR__ACCESS_KEY / SHM_BALE_SAFIR__BOT_ID تنظیم نشده است")
        super().__init__(
            base_url=settings.base_url,
            proxy=settings.proxy,
            default_headers={"api-access-key": settings.access_key},
        )
        self._bot_id = settings.bot_id
        self.capabilities = Capabilities(max_document_bytes=settings.max_document_mb * 1024 * 1024)
        # نرخ ارسال به تفکیک مستأجر (SendWorker._pace این را می‌خواند)
        self.min_interval_s = settings.min_interval_s
        # کش file_id در حافظهٔ worker: کلید = (مسیر، حجم، mtime) — ارسال مجدد با
        # file_id طبق مستند بله «بدون محدودیت حجم» و روش پیشنهادی خود بله است.
        # LRU با سقف FILE_ID_CACHE_MAX (رفع باگ کش بی‌سقف):
        self._file_ids: OrderedDict[tuple[str, int, int], str] = OrderedDict()

    # ------------------------------------------------------------------ sends

    async def send_text(
        self, to: str, text: str, *, idempotency_key: str | None = None
    ) -> AdapterResult:
        phone = normalize_phone(to)
        message: dict[str, Any] = {"text": text}
        # سفیر هم parse_mode قبول می‌کند (ساختار تلگرام‌مانند) — لینک‌ها
        # clickable شوند. فقط اگه متن HTML دارد.
        if _looks_like_html(text):
            message["parse_mode"] = "HTML"
        try:
            body = await self._send_message(
                phone, message, idempotency_key=idempotency_key
            )
            return self._result(body)
        except UnknownSendError as exc:
            raise _maybe_safe_replay(exc, idempotency_key) from exc

    async def send_document(
        self, to: str, file_path: Path, caption: str = "", *, idempotency_key: str | None = None
    ) -> AdapterResult:
        phone = normalize_phone(to)
        size_bytes = stat_document(file_path)
        self.capabilities.check_document_size(size_bytes)
        # mtime واقعی برای کش: stat_document فقط size برمی‌گرداند، پس دوباره stat می‌زنیم
        # برای cache key. این فراخوانی ایمن است چون فایل همین حالا موجود است.
        try:
            mtime_ns = file_path.stat().st_mtime_ns
        except OSError:
            mtime_ns = 0
        cache_key = (str(file_path), size_bytes, mtime_ns)
        file_id = self._file_ids.get(cache_key)
        if file_id is not None:
            self._file_ids.move_to_end(cache_key)  # LRU: تازه‌ترین در انتها
        if file_id is None:
            try:
                # ⚠️ فایلِ sync با «async with» باز نمی‌شود (باگ تاریخی:
                # TypeError → UNKNOWN؛ آپلود سفیر هرگز انجام نمی‌شد).
                with file_path.open("rb") as fh:
                    upload = await self._post(
                        "api/v3/upload_file",
                        files={"file": (file_path.name, fh, "application/pdf")},
                        # سقف مستند سفیر تا ۵۰۰MB است؛ timeout باید با حجم فایل
                        # کشیده شود (رفع باگ timeout ثابت → UNKNOWN غیرضروری):
                        timeout_s=upload_timeout_s(size_bytes, base_s=60.0),
                    )
            except UnknownSendError as exc:
                # timeout روی upload پیامی نمی‌فرستد؛ آپلود مجدد بی‌خطر است.
                raise TransientSendError(
                    "safir_upload_timeout",
                    f"timeout در upload_file سفیر (بی‌خطر برای آپلود مجدد): {exc}",
                ) from exc
            file_id = _upload_file_id(upload)
            self._file_ids[cache_key] = file_id
            while len(self._file_ids) > FILE_ID_CACHE_MAX:
                self._file_ids.popitem(last=False)  # حذف قدیمی‌ترین (LRU)
            logger.info("safir file uploaded file_name=%s file_id=%s", file_path.name, file_id[:12])
        message: dict[str, Any] = {"file_id": file_id}
        if caption:
            message["text"] = caption
            if _looks_like_html(caption):
                message["parse_mode"] = "HTML"
        try:
            body = await self._send_message(phone, message, idempotency_key=idempotency_key)
            return self._result(body, file_id=file_id)
        except UnknownSendError as exc:
            raise _maybe_safe_replay(exc, idempotency_key) from exc

    async def health_check(self) -> bool:
        """سفیر متد getMe ندارد؛ فقط اعتبار پیکربندی چک می‌شود.

        تست واقعی یعنی ارسال یک پیام probe به شمارهٔ خودتان
        (``python -m sales_hub_messaging probe --channel bale_safir --to 09… --text "تست"``).
        """
        return bool(self._bot_id)

    async def verify_credentials(self) -> tuple[bool, str]:
        """تأیید api-access-key سفیر با «ارسال به شمارهٔ تستی نامعتبر».

        سفیر getMe ندارد؛ به‌جای آن یک پیام به شمارهٔ فرضی ``980000000000``
        ارسال می‌شود (شمارهٔ غیرموبایل — قطعاً InvalidPhone، هیچ پیام واقعی تحویل
        نمی‌شود):
          * خطای InvalidPhone(8)/InvalidInput(4) ⇒ اعتبارنامه معتبر است
            (به منطق کسب‌وکارِ سرویس رسیده‌ایم، نه لایهٔ احراز هویت)؛
          * خطای HTTP 401/403 ⇒ کلید اشتباه است؛
          * هر خطای دیگر ⇒ ناموفق با جزئیات.
        ⚠️ شمارهٔ قبلی ``989000000000`` ممکن بود به کاربر واقعی بله برسد
        (0990 پیش‌شمارهٔ موبایل واقعی است)؛ ``980000000000`` قطعاً InvalidPhone است.
        رفع باگ: کد 17 (NotBaleUser) از لیست «معتبر» حذف شد — ``980000000000``
        هرگز به کاربر بله نمی‌رسد، پس 17 نباید برگردد؛ اگه برگرداند یعنی
        ساختار پاسخ غیرمنتظره است.
        """
        probe_body = {
            "bot_id": self._bot_id,
            "phone_number": "980000000000",
            "message_data": {"message": {"text": "connection-verify"}},
            "request_id": f"verify-{uuid4()}",
        }
        try:
            await self._post("api/v3/send_message", json=probe_body)
        except _HttpError as exc:
            http_body = exc.body or {}
            error_data = http_body.get("error_data")
            if exc.status_code in (401, 403):
                return False, f"api-access-key نامعتبر است (HTTP {exc.status_code})"
            if error_data:
                first = error_data[0] if isinstance(error_data, list) else error_data
                code = first.get("code") if isinstance(first, dict) else None
                # فقط 8 (InvalidPhone) و 4 (InvalidInput) یعنی اعتبارنامه معتبر است؛
                # 17 (NotBaleUser) برای شمارهٔ غیرموبایل غیرمنتظره است و نباید معتبر
                # محسوب شود.
                if code in (4, 8):
                    return (
                        True,
                        "کلید سفیر معتبر است (به منطق سرویس رسید؛ شمارهٔ تستی با "
                        f"خطای {code} رد شد که مورد انتظار است)",
                    )
            return False, f"تأیید ناموفق: HTTP {exc.status_code}: {exc}"
        except Exception as exc:  # noqa: BLE001
            return False, f"تأیید ناموفق: {exc}"
        # پاسخ موفق برای شمارهٔ فرضی غیرمنتظره است ولی اعتبار کلید را نشان می‌دهد:
        return True, "کلید سفیر معتبر است (پاسخ موفق برای شمارهٔ تستی)"

    # ---------------------------------------------------------------- helpers

    async def _send_message(
        self, phone: str, message: dict[str, Any], *, idempotency_key: str | None
    ) -> dict[str, Any]:
        body: dict[str, Any] = {
            "bot_id": self._bot_id,
            "phone_number": phone,
            "message_data": {"message": message},
        }
        # ⭐ طبق مستند رسمی سفیر: تکرار همان request_id پیام تکراری نمی‌سازد
        # → retry خطای موقتِ این آداپتور ذاتاً ایمن است.
        #
        # ⚠️ رفع triple-billing: در نسخهٔ قبلی، وقتی idempotency_key=None بود،
        # یک UUID تصادفی ساخته می‌شد. این یعنی هر تلاش (مثلاً ۳ retry) یک
        # request_id جدید داشت و سفیر هر بار یک پیام جدید bill می‌کرد = ۳ اعتبار.
        # اکنون وقتی کلید غایب است:
        #   * هشدار شدید لاگ می‌شود (با کد فراخوانی) تا باگ caller آشکار شود.
        #   * همچنان UUID fallback می‌سازیم (بهتر از کرش)، ولی این یک باگ
        #     پنهان است که باید برطرف شود. probe-only paths مجاز هستند.
        if idempotency_key:
            request_id = idempotency_key
        else:
            logger.warning(
                "safir send_message بدون idempotency_key — fallback به UUID. "
                "این یک باگ caller است: هر retry یک اعتبار جدید سفیر مصرف می‌کند. "
                "phone=%s bot_id=%s",
                phone, self._bot_id,
            )
            request_id = str(uuid4())
        body["request_id"] = request_id
        # ⭐ تشخیص triple-billing در تولید: request_id را لاگ می‌کنیم تا بررسی شود
        # آیا retryهای یک آیتم همان request_id را دارند (dedup سفیر فعال → فقط ۱
        # اعتبار) یا هر بار request_id جدید (کد قدیمی/حفره → چندبرابر صورتحساب).
        # تطبیق این خط با «retry scheduled ref=...» در worker، ریشه را روشن می‌کند.
        logger.info(
            "safir send_message request_id=%s bot_id=%s — retry با همین کلید، "
            "سفیر تکرار را dedup می‌کند (نباید >۱ اعتبار)",
            request_id, self._bot_id,
        )
        try:
            response = await self._post("api/v3/send_message", json=body)
        except _HttpError as exc:
            # اگر خطای سطح HTTP همراه با error_data معنادار بود، کد رسمی سفیر را ترجمه کن
            http_body = exc.body or {}
            if http_body.get("error_data"):
                raise _error_to_send_error(http_body["error_data"]) from exc
            raise
        error_data = response.get("error_data")
        if error_data:
            raise _error_to_send_error(error_data)
        return response

    @staticmethod
    def _result(body: dict[str, Any], *, file_id: str | None = None) -> AdapterResult:
        """پاسخ موفق سفیر باید message_id داشته باشد؛ نبود آن = UNKNOWN.

        رفع باگ: اگر سفیر ``{}`` برگرداند (بدون message_id و بدون error_data)،
        نسخهٔ قبلی با external_message_id=None به‌عنوان ACCEPTED ثبت می‌کرد —
        پیام ممکن است نرسیده باشد ولی آیتم بسته می‌شد. اکنون UnknownSendError
        تا reconcile انسانی مشخص شود.
        """
        message_id = body.get("message_id")
        if not message_id:
            raise UnknownSendError(
                "safir_no_message_id",
                "پاسخ سفیر فیلد message_id ندارد؛ وضعیت ارسال مبهم است "
                "(replay ایمن با request_id).",
            )
        return AdapterResult(
            external_message_id=str(message_id),
            sent_at=datetime.now(UTC),
            raw={"message_id": message_id, "file_id": file_id},
        )


def _upload_file_id(upload: dict[str, Any]) -> str:
    """استخراج file_id از پاسخ upload_file؛ خطا در صورت شکلی نبودن پاسخ.

    مستند سفیر خروجی را ``{file_id, error}`` تعریف می‌کند.
    """
    error = upload.get("error")
    if error:
        items = error if isinstance(error, list) else [error]
        raise _error_to_send_error(items)
    file_id = upload.get("file_id")
    if not file_id:
        raise PermanentSendError(
            "safir_upload_shape",
            "پاسخ upload_file فیلد file_id ندارد؛ پاسخ خام در detail.",
            detail={"body": upload},
        )
    return str(file_id)


def _maybe_safe_replay(exc: UnknownSendError, idempotency_key: str | None) -> Exception:
    """timeout روی send_message سفیر با request_id ⇒ TRANSIENT (نه UNKNOWN).

    مبنا (مستند رسمی سفیر): «در صورتی که همان request_id دوباره ارسال شود →
    پیام تکراری ارسال نمی‌شود.» بنابراین retry همان آیتم صف «هرگز دوبل نمی‌فرستد»
    و طبق نگاشت خطا، چنین timeout‌ی موقت (RETRY) طبقه‌بندی می‌شود، نه مبهم.
    فقط وقتی کلید idempotency در دسترس نباشد (مثلاً probe بدون کلید)، محافظه‌کارانه
    UNKNOWN باقی می‌ماند (FR-032).
    """
    if idempotency_key:
        return TransientSendError(
            "safir_timeout_safe_replay",
            f"timeout سفیر؛ replay همان request_id رسماً ایمن است: {exc}",
        )
    return exc


def _error_to_send_error(error_data: Any) -> Exception:
    """ترجمهٔ ErrorInfo سفیر به سه کلاس خطای سیستم (FR-030).

    رفع باگ: نسخهٔ قبلی فرض می‌کرد error_data همیشه لیست غیرخالی از dict است
    با فیلد code عددی. ساختارهای دیگر (لیست خالی، string، None، code غیرعددی)
    باعث IndexError/AttributeError/TypeError و کرش worker می‌شد. اکنون هر
    ساختار ناشناخته به‌صورت PermanentSendError با پیام روشن برمی‌گردد.
    """
    if isinstance(error_data, list):
        if not error_data:
            return PermanentSendError(
                "safir_error_empty",
                "سفیر error_data خالی برگرداند؛ ساختار پاسخ غیرمنتظره است.",
                detail={"error_data": error_data},
            )
        first = error_data[0]
    else:
        first = error_data
    if not isinstance(first, dict):
        return PermanentSendError(
            "safir_error_shape",
            f"ساختار error_data سفیر غیرمنتظره بود: {str(error_data)[:200]}",
            detail={"error_data": error_data},
        )
    try:
        code = int(first.get("code") or 0)
    except (TypeError, ValueError):
        return PermanentSendError(
            "safir_error_code_invalid",
            f"کد خطای سفیر قابل parse نیست: {first}",
            detail={"error_data": error_data},
        )
    name = _ERROR_NAMES.get(code, f"SafirError{code}")
    description = str(first.get("description") or "")[:300]
    if code in _TRANSIENT_CODES:
        return TransientSendError(
            f"safir_{name}",
            f"خطای موقت سفیر ({code}): {description}",
            # کد ۳ RateLimitExceeded است؛ مستند سفیر مقدار دقیق retry_after
            # نمی‌دهد → محافظه‌کارانه ۶۰ ثانیهٔ پیش‌فرض پاس می‌شود.
            retry_after_s=60 if code == 3 else None,
            detail={"error_data": error_data},
        )
    return PermanentSendError(
        f"safir_{name}",
        _permanent_hint(code, description),
        detail={"error_data": error_data},
    )


def _permanent_hint(code: int, description: str) -> str:
    if code == 8:
        return f"شمارهٔ مقصد نامعتبر است (سفیر/InvalidPhone): {description}"
    if code == 17:
        return (
            "مشتری اکانت بله ندارد (سفیر/NotBaleUser)؛ مخاطب را به‌عنوان "
            f"غیرقابل‌استفاده در بله علامت بزنید: {description}"
        )
    if code == 20:
        return (
            "اعتبار حساب کسب‌وکار بله کافی نیست (سفیر/PaymentRequired)؛ از پنل "
            f"کسب‌وکار شارژ کنید: {description}"
        )
    if code == 21:
        return (
            "به سقف تعداد مخاطبین بازو رسیده‌اید (سفیر/MaximumContactLimitReached): "
            f"{description}"
        )
    return f"خطای قطعی سفیر ({code}): {description}"


_ANCHOR_RE = re.compile(r"<a\s+[^>]*href\s*=", re.IGNORECASE)


def _looks_like_html(text: str) -> bool:
    """اگه متن شامل تگ‌های HTML معروف بله/سفیر است، parse_mode=HTML می‌فرستیم.

    رفع باگ: نسخهٔ قبلی از substring ساده استفاده می‌کرد و false positive می‌داد
    (مثلاً متن «compare <a and b>» یا «The <b> tag …» → parse_mode=HTML → 400
    «can't parse entities» → PermanentSendError). اکنون anchor با href و تگ‌های
    باز/بسته هم‌نام چک می‌شوند (همان منطق bale.py).
    """
    if _ANCHOR_RE.search(text):
        return True
    for o, c in (("<b>", "</b>"), ("<i>", "</i>"), ("<code>", "</code>"), ("<pre>", "</pre>")):
        if o in text and c in text:
            return True
    return False
