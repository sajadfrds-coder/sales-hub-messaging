"""آداپتور بله (Bot API رسمی — ساختار Tel­egram-مانند).

* مستندات رسمی: https://docs.bale.ai  (فارسی)
* ساخت بات: @BotFather داخل بله → https://ble.ir/botfather
* Base URL معمولی:  https://tapi.bale.ai/bot{TOKEN}/{method}
* Base URL کسب‌وکاری: https://tapi.bale.ai/business/bot{TOKEN}/{method}
  برای اطلاع‌رسانی/ارسال انبوه با سهمیهٔ مستقل (شارژ حساب کسب‌وکار).
  محدودیت نرخ API معمولی بله «تعاملی» و وابسته به تعامل کاربران با بازو است.
  ⚠️ طبق مستند رسمی، API کسب‌وکاری محدودیت‌های زیر را دارد:
    - ``chat_id`` فقط برای چت‌های خصوصی؛
    - متدهای ارسال فایل «فقط file_id» را می‌پذیرند (نه multipart و نه URL).
  بنابراین در حالت business، فایل یک‌بار از طریق لاین معمولی به
  ``upload_chat_id`` (چت خصوصی خودتان) ارسال و ``file_id`` آن کش می‌شود.
* سقف ارسال فایل: ۵۰MB (sendDocument) — طبق مستندات رسمی.
* سقف متن sendMessage: ۴۰۹۶ کاراکتر — پیش از فراخوانی API اعمال می‌شود.
* برای ارسال به «شماره موبایل» از سرویس سازمانی سفیر استفاده کنید:
  ``adapters/bale_safir.py`` (docs.bale.ai/safir).
"""

from __future__ import annotations

import logging
import re
from collections import OrderedDict
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from sales_hub_messaging.adapters.http_base import (
    BaseHttpAdapter,
    _HttpError,
    stat_document,
    upload_timeout_s,
)
from sales_hub_messaging.config import BaleSettings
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

MAX_TEXT_CHARS = 4096  # مستند رسمی: text بین ۱ تا ۴۰۹۶ کاراکتر
FILE_ID_CACHE_MAX = 128  # سقف کش file_id (رفع باگ بی‌سقف بودن حافظهٔ worker)

_ANCHOR_RE = re.compile(r"<a\s+[^>]*href\s*=", re.IGNORECASE)


@dataclass(slots=True)
class _Stat:
    """پوشال minimalist برای ارسال size+mtime به _bootstrap_file_id."""

    st_size: int
    st_mtime_ns: int = 0


def _stat_for_bootstrap(file_path: Path, size_bytes: int) -> _Stat:
    """استخراج mtime واقعی برای cache key (جلوگیری از stale cache)."""
    try:
        return _Stat(size_bytes, file_path.stat().st_mtime_ns)
    except OSError:
        return _Stat(size_bytes, 0)


class BaleAdapter(MessagingAdapter, BaseHttpAdapter):
    channel = Channel.BALE
    # ⭐ Bale Bot API idempotency server-side ندارد → 5xx را UnknownSendError کن
    # (نه Transient) تا retry خودکار دوبل‌شارژ نکند.
    _idempotent = False

    def __init__(self, settings: BaleSettings) -> None:
        if not settings.token:
            raise ValueError("SHM_BALE__TOKEN تنظیم نشده است")
        prefix = "business/bot" if settings.business_mode else "bot"
        super().__init__(
            base_url=f"{settings.base_url}/{prefix}{settings.token}",
            proxy=settings.proxy,
        )
        self._settings = settings
        # نرخ ارسال به تفکیک مستأجر (SendWorker._pace این را می‌خواند)
        self.min_interval_s = settings.min_interval_s
        self._business = settings.business_mode
        self._upload_client: BaseHttpAdapter | None = None
        # کش file_id (حافظهٔ worker) — LRU با سقف FILE_ID_CACHE_MAX:
        # رفع باگ «کش بی‌سقف» که در کارکرد طولانی worker به نشت حافظه می‌انجامید.
        self._file_ids: OrderedDict[tuple[str, int, int], str] = OrderedDict()
        if settings.business_mode:
            # لاین معمولی برای bootstrap کردن file_id (API کسب‌وکاری فقط file_id می‌پذیرد)
            if not settings.upload_chat_id:
                raise ValueError(
                    "در حالت SHM_BALE__BUSINESS_MODE=true باید SHM_BALE__UPLOAD_CHAT_ID "
                    "تنظیم شود (API کسب‌وکاری فقط file_id می‌پذیرد؛ فایل یک‌بار از "
                    "لاین معمولی به این چت ارسال و file_id آن کش می‌شود)."
                )
            self._upload_client = BaseHttpAdapter(
                base_url=f"{settings.base_url}/bot{settings.token}",
                proxy=settings.proxy,
            )
        self.capabilities = Capabilities(max_document_bytes=settings.max_document_mb * 1024 * 1024)

    async def close(self) -> None:
        if self._upload_client is not None:
            await self._upload_client.close()
        await super().close()

    async def send_text(
        self, to: str, text: str, *, idempotency_key: str | None = None
    ) -> AdapterResult:
        _check_text_length(text)
        payload: dict[str, Any] = {"chat_id": to, "text": text}
        # parse_mode اختیاری: اگه متن HTML/Markdown دارد (مثلاً لینک استارت)،
        # با HTML می‌فرستیم تا بله لینک‌ها را clickable کند. متون عادی بی‌ضرر است.
        if self._looks_like_html(text):
            payload["parse_mode"] = "HTML"
        try:
            body = await self._post("sendMessage", json=payload)
        except _HttpError as exc:
            raise _to_bale_error(exc) from exc
        return self._result(body)

    async def send_document(
        self, to: str, file_path: Path, caption: str = "", *,
        idempotency_key: str | None = None,
    ) -> AdapterResult:
        _check_text_length(caption, is_caption=True)
        size_bytes = stat_document(file_path)
        self.capabilities.check_document_size(size_bytes)
        if self._business:
            # مستند API کسب‌وکاری: ارسال فایل فقط با file_id (نه multipart/URL)
            file_id = await self._bootstrap_file_id(
                file_path, _stat_for_bootstrap(file_path, size_bytes)
            )
            try:
                payload: dict = {"chat_id": to, "document": file_id}
                if caption:
                    payload["caption"] = caption
                    if self._looks_like_html(caption):
                        payload["parse_mode"] = "HTML"
                body = await self._post("sendDocument", data=payload)
            except _HttpError as exc:
                raise _to_bale_error(exc) from exc
            return self._result(body)
        with file_path.open("rb") as fh:
            try:
                data: dict[str, Any] = {"chat_id": to}
                if caption:
                    data["caption"] = caption
                    if self._looks_like_html(caption):
                        data["parse_mode"] = "HTML"
                body = await self._post(
                    "sendDocument",
                    data=data,
                    files={"document": (file_path.name, fh, "application/pdf")},
                    timeout_s=upload_timeout_s(size_bytes),
                )
            except _HttpError as exc:
                raise _to_bale_error(exc) from exc
        return self._result(body)

    async def set_webhook(self, url: str) -> tuple[bool, str]:
        """ثبت Webhook برای دریافت /start ربات (استارتِ لینک پیامکی).

        Bale ساختار تلگرامی دارد: ``setWebhook {url}``؛ آدرس باید HTTPS عمومی
        باشد. برای حذف وب‌هوک، ``deleteWebhook`` را ببینید.
        """
        try:
            body = await self._post("setWebhook", json={"url": url})
        except _HttpError as exc:
            return False, f"خطای HTTP {exc.status_code}: {exc}"
        ok = bool(body.get("ok"))
        return ok, f"setWebhook بله: {body.get('description') or 'ثبت شد'}"

    async def delete_webhook(self) -> tuple[bool, str]:
        try:
            body = await self._post("deleteWebhook")
        except _HttpError as exc:
            return False, f"خطای HTTP {exc.status_code}: {exc}"
        return bool(body.get("ok")), "deleteWebhook بله اجرا شد"

    async def health_check(self) -> bool:
        """بررسی سلامت با getMe — ایمن در shutdown.

        رفع باگ: اگر client در shutdown بسته شده باشد، ``self._post``
        ``RuntimeError``/``httpx`` می‌داد. اکنون فقط False برمی‌گرداند.
        """
        try:
            body = await self._post("getMe")
        except Exception:  # noqa: BLE001 — هر خطایی یعنی کانال ناسالم است
            return False
        return bool(body.get("ok"))

    async def verify_credentials(self) -> tuple[bool, str]:
        """تأیید توکن بله با getMe — بدون مصرف سهمیهٔ ارسال."""
        try:
            body = await self._post("getMe")
        except Exception as exc:  # noqa: BLE001
            return False, f"getMe ناموفق: {exc}"
        if not body.get("ok"):
            return False, f"getMe پاسخ ناموفق داد: {body.get('description') or body}"
        raw_result = body.get("result")
        result = raw_result if isinstance(raw_result, dict) else {}
        username = result.get("username") or result.get("first_name") or "?"
        lane = "کسب‌وکاری" if self._business else "معمولی"
        return True, f"توکن بله معتبر است (بازو @{username} — لاین {lane})"

    # ------------------------------------------------------------------ helpers

    async def _bootstrap_file_id(self, file_path: Path, stat: Any) -> str:
        """ساخت file_id با یک ارسال از لاین معمولی به ``upload_chat_id``.

        طبق مستند بله، ارسال مجدد با file_id «بدون محدودیت حجم» است و روش
        پیشنهادی خود بله است؛ file_id برای هر بازو یکتاست (بین بازوها منتقل
        نمی‌شود) و کش کلید آن بر اساس (مسیر، حجم، mtime) ساخته می‌شود.

        رفع باگ حریم خصوصی: پیام bootstrap سابقاً در چت خودمان باقی می‌ماند؛
        اکنون بلافاصله با ``deleteMessage`` (best-effort) پاک می‌شود تا PDF
        مشتری در چت bootstrap ماندگار نشود.
        """
        cache_key = (str(file_path), stat.st_size, getattr(stat, "st_mtime_ns", 0))
        cached = self._file_ids.get(cache_key)
        if cached:
            self._file_ids.move_to_end(cache_key)  # LRU: تازه‌ترین در انتها
            return cached
        assert self._upload_client is not None  # در __init__ تضمین شده است
        with file_path.open("rb") as fh:
            try:
                body = await self._upload_client._post(
                    "sendDocument",
                    data={"chat_id": self._settings.upload_chat_id},
                    files={"document": (file_path.name, fh, "application/pdf")},
                    timeout_s=upload_timeout_s(stat.st_size),
                )
            except _HttpError as exc:
                raise _to_bale_error(exc) from exc
        result = body.get("result")
        result = result if isinstance(result, dict) else {}
        document = result.get("document")
        document = document if isinstance(document, dict) else {}
        file_id = document.get("file_id")
        if not file_id:
            raise PermanentSendError(
                "bale_file_id_missing",
                "پاسخ sendDocument لاین معمولی فیلد result.document.file_id ندارد؛ "
                "bootstrap کردن file_id برای لاین کسب‌وکاری ممکن نشد.",
                detail={"body": _strip_chat(body)},
            )
        # پیام bootstrap را از چت خودمان پاک کن (best-effort) — PDF مشتری
        # نباید در چت bootstrap ماندگار شود. خطای حذف فقط لاگ می‌شود.
        await _delete_bootstrap_message(
            self._upload_client, self._settings.upload_chat_id, result.get("message_id")
        )
        self._file_ids[cache_key] = str(file_id)
        while len(self._file_ids) > FILE_ID_CACHE_MAX:
            self._file_ids.popitem(last=False)  # حذف قدیمی‌ترین (LRU)
        return str(file_id)

    @staticmethod
    def _looks_like_html(text: str) -> bool:
        """اگه متن شامل تگ‌های HTML معروف بله است، parse_mode=HTML می‌فرستیم.

        بله زیرمجموعه‌ای از HTML را پشتیبانی می‌کند: <b>, <i>, <a href>,
        <code>, <pre>. اگه متن این تگ‌ها را دارد، بدون parse_mode به‌صورت
        متن خام نمایش می‌شود و لینک‌ها clickable نیستند (مشکل لینک استارت).

        رفع باگ: نسخهٔ قبلی از substring ساده استفاده می‌کرد و false positive
        می‌داد (مثلاً متن «compare <a and b>» → parse_mode=HTML → 400).
        اکنون anchor با href و تگ‌های باز/بسته هم‌نام چک می‌شوند.
        """
        if _ANCHOR_RE.search(text):
            return True
        for o, c in (("<b>", "</b>"), ("<i>", "</i>"), ("<code>", "</code>"), ("<pre>", "</pre>")):
            if o in text and c in text:
                return True
        return False

    @staticmethod
    def _result(body: dict) -> AdapterResult:
        """پاسخ موفق بله ساختار تلگرامی دارد: {ok, result:{message_id,...}}.

        رفع باگ: نبود ``message_id`` در پاسخ ``ok:true`` غیرمنتظره است — پیام
        ممکن است نرسیده باشد ولی آیتم بسته شود. اکنون UnknownSendError تا
        reconcile انسانی مشخص شود (مثل Safir).
        """
        if not body.get("ok"):
            raise _body_error(body)
        raw_result = body.get("result")
        # ⭐ گارد غیر-dict: پاسخ ممال/پروکسی ممکن است result را به‌صورت لیست/رشته
        # برگرداند؛ ``.get`` روی غیر-dict کرش می‌کرد و worker سقوط می‌کرد.
        result = raw_result if isinstance(raw_result, dict) else {}
        message_id = result.get("message_id")
        if not message_id:
            raise UnknownSendError(
                "bale_no_message_id",
                "پاسخ بله ok:true است ولی result.message_id ندارد؛ وضعیت ارسال مبهم است.",
            )
        return AdapterResult(
            external_message_id=str(message_id),
            sent_at=datetime.now(UTC),
            raw=_strip_chat(body),
        )


def _check_text_length(text: str, *, is_caption: bool = False) -> None:
    if len(text) > MAX_TEXT_CHARS:
        field = "زیرنویس (caption)" if is_caption else "متن پیام"
        raise PermanentSendError(
            "bale_text_too_long",
            f"{field} {len(text)} کاراکتر است؛ سقف بله {MAX_TEXT_CHARS} کاراکتر است.",
        )


async def _delete_bootstrap_message(
    client: BaseHttpAdapter, chat_id: str, message_id: Any
) -> None:
    """حذف best-effort پیام bootstrap از چت خودمان (رفع باگ باقی‌ماندن PDF).

    ``deleteMessage`` ممکن است در هر نسخه/لاین در دسترس نباشد یا محدودیت
    زمانی داشته باشد؛ به همین دلیل هر خطای آن فقط لاگ می‌شود و «هرگز»
    روی نتیجهٔ ارسال اصلی اثر نمی‌گذارد.
    """
    if not message_id:
        return
    try:
        await client._post(
            "deleteMessage", data={"chat_id": chat_id, "message_id": str(message_id)}
        )
    except Exception as exc:  # noqa: BLE001 — عمداً best-effort است
        logger.warning(
            "حذف پیام bootstrap ناموفق بود (chat_id=%s): %s — PDF ممکن است در "
            "چت bootstrap باقی مانده باشد؛ پاکسازی دوره‌ای چت را بررسی کنید.",
            chat_id,
            exc,
        )


def _to_bale_error(exc: _HttpError) -> Exception:
    body = exc.body or {}
    # خطاهای سطح‌بدنهٔ تلگرام‌مانند: {ok:false, error_code, description}
    error_code = body.get("error_code") or exc.status_code
    description = str(body.get("description", ""))[:300]
    if error_code == 429:
        # 429 Rate Limit: بله قبل از enqueue رد می‌کند → retry ایمن است.
        return TransientSendError(
            "bale_rate_limited", description, retry_after_s=_retry_after(body), detail=exc.detail
        )
    if error_code == 408:
        # ⭐ 408 Request Timeout → UnknownSendError (نه Transient).
        # Bale Bot API هیچ idempotency server-side ندارد. 408 یعنی «درخواست به
        # سرور رسید ولی پاسخ بازنگشت» — ممکن است پیام enqueue شده باشد و اعتبار
        # مصرف شده باشد. retry خودکار = دوبل/تریپل ارسال.
        # FR-032: APIهای بدون idempotency باید در صورت ambiguity به‌جای retry
        # UNKNOWN برمی‌گرداند تا reconcile انسانی رخ دهد.
        return UnknownSendError(
            f"bale_{error_code}",
            f"408 timeout بله (ممکن است پیام ارسال شده باشد؛ reconcile لازم): {description}",
            detail=exc.detail,
        )
    if isinstance(error_code, int) and error_code >= 500:
        # ⭐ 5xx → UnknownSendError (نه Transient).
        # Bale Bot API idempotency ندارد؛ 5xx ممکن است پس از enqueue+bill رخ دهد
        # (مثلاً خطای لاگ‌نویسی بعد از تحویل). retry خودکار = هر تلاش یک اعتبار.
        # کلاس‌بندی قبلی Permanent بود (باگ)؛ نسخهٔ میانی آن را Transient کرد
        # (باگِ بدتر — triple-billing). اکنون UnknownSendError: نه retry خودکار،
        # نه Permanent نادرست؛ reconciliation انسانی لازم است.
        return UnknownSendError(
            f"bale_{error_code}",
            f"5xx سرور بله (ممکن است پیام ارسال شده باشد؛ reconcile لازم): {description}",
            detail=exc.detail,
        )
    return PermanentSendError(f"bale_{error_code}", description, detail=exc.detail)


def _retry_after(body: dict) -> int | None:
    """مستند بله: ResponseParameters.retry_after (ثانیه تا رفع محدودیت نرخ)."""
    value = (body.get("parameters") or {}).get("retry_after")
    if value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _body_error(body: dict) -> Exception:
    """نگاشت خطای سطح‌بدنه بله (ok:false با error_code).

    ⭐ رفع triple-billing: 5xx/408 در بدنه هم مثل سطح HTTP باید UNKNOWN باشند
    (نه Transient) چون Bale Bot API idempotency server-side ندارد و 5xx ممکن
    است پس از enqueue+bill رخ دهد. 429 همچنان Transient (pre-bill rate-limit).
    """
    error_code = body.get("error_code") or "unknown"
    description = str(body.get("description", ""))[:300]
    if error_code == 429:
        return TransientSendError(
            "bale_rate_limited", description,
            retry_after_s=_retry_after(body), detail={"body": _strip_chat(body)},
        )
    if error_code == 408:
        return UnknownSendError(
            f"bale_{error_code}",
            f"408 timeout بله (ممکن است پیام ارسال شده باشد؛ reconcile لازم): {description}",
            detail={"body": _strip_chat(body)},
        )
    if isinstance(error_code, int) and error_code >= 500:
        return UnknownSendError(
            f"bale_{error_code}",
            f"5xx سرور بله (ممکن است پیام ارسال شده باشد؛ reconcile لازم): {description}",
            detail={"body": _strip_chat(body)},
        )
    return PermanentSendError(f"bale_{error_code}", description, detail={"body": _strip_chat(body)})


def _strip_chat(body: dict) -> dict:
    """حذف بخش chat از پاسخ خام قبل از ذخیره در log (NFR-12)."""
    result = dict(body)
    inner = result.get("result")
    if isinstance(inner, dict) and "chat" in inner:
        inner = dict(inner)
        inner.pop("chat", None)
        result["result"] = inner
    return result
