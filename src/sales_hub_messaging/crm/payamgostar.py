"""گیت‌وی یکپارچهٔ پیام‌گستر — REST در اولویت، SOAP پشتیبان.

چرا این بازطراحی؟ نسخهٔ قبلی فقط SOAP/zeep بود و عملاً به سه دلیل وصل نمی‌شد:
۱) WSDL دقیق (…/Services/API/IBusinessNote.svc?wsdl) را کمتر کسی می‌داند؛
۲) zeep یک extra اختیاری بود و در محیط اجرا نصب نبود؛
۳) ``verify_connection`` فقط WSDL را «دانلود» می‌کرد — نه اعتبارسنجی واقعی؛
   یعنی حتی «موفق» هم شاید حساب اشتباه/سرور اشتباه بود و اولین ثبت سابقه می‌شکست.

نسخهٔ جدید:
* **REST-first**: فقط با ``base_url`` + ``username/password`` (همان ورود CRM)
  وصل می‌شود: ``POST /api/v1/auth`` → Bearer token؛ اشخاص:
  ``POST /api/v2/crmobject/person/find`` (مبنای سینک مخاطبین).
* **SOAP پشتیبان**: اگر REST روی نصب شما موجود نبود (نسخه‌های قدیمی) و
  ``wsdl_url`` (یا base_url با مسیر استاندارد /Services/API/IBusinessNote.svc)
  تنظیم باشد، ثبت یادداشت با SOAP ادامه می‌یابد.
* **verify واقعی**: auth + GET /api + شمارش اشخاص — با پیام فارسی دقیق
  (401 = رمز غلط، 403 = قفل موقت، 404 = مسیر/نسخه، timeout، گواهی self-signed).
* **verify_ssl=false** برای سرورهای on-premise با گواهی self-signed.

⚠️ نکتهٔ حیاتی معماری (FR-036): «خطای CRM هرگز باعث ارسال مجدد پیام
نمی‌شود» — این کلاس فقط توسط ``CrmSyncWorker`` (صف crm_activity_sync) و
``ContactSyncService`` فراخوانی می‌شود.
"""

from __future__ import annotations

import asyncio
import logging
import threading
from typing import Any

from sales_hub_messaging import metrics as _metrics
from sales_hub_messaging.config import CrmSettings
from sales_hub_messaging.crm.payamgostar_rest import (
    PayamgostarRestClient,
    PersonPage,
)
from sales_hub_messaging.domain.ports import CrmError, CrmGateway

logger = logging.getLogger(__name__)

_DEDUP_NOTE_SUFFIX = " [dedup:{marker}]"

#: مسیر استاندارد سرویس SOAP ثبت یادداشت — وقتی فقط base_url داده شده باشد.
_SOAP_BUSINESS_NOTE_PATH = "/Services/API/IBusinessNote.svc"


class PayamgostarCrmGateway(CrmGateway):
    """گیت‌وی دو-پروتکلی پیام‌گستر (REST ↔ SOAP) برای یک مستأجر.

    ``api_mode``: auto (پیش‌فرض) | rest | soap — در حالت auto ابتدا REST؛
    در صورت نبود مسیر/خطای شبکه، SOAP (در صورت قابل استخراج بودن نشانی) امتحان
    می‌شود و حالتِ موفق برای فراخوانی‌های بعدی کش می‌شود.
    """

    def __init__(self, settings: CrmSettings) -> None:
        if not (settings.base_url or settings.wsdl_url):
            raise ValueError(
                "برای اتصال به پیام‌گستر، base_url (REST — پیشنهادی) یا wsdl_url "
                "(SOAP) تنظیم شود. مثال: SHM_CRM__BASE_URL=https://crm.company.ir"
            )
        if settings.api_mode not in ("auto", "rest", "soap"):
            raise ValueError("api_mode باید auto | rest | soap باشد")
        self._settings = settings
        self._rest: PayamgostarRestClient | None = None
        if settings.base_url and settings.api_mode != "soap":
            self._rest = PayamgostarRestClient(
                base_url=settings.base_url,
                username=settings.username,
                password=settings.password,
                timeout_s=settings.timeout_s,
                verify_ssl=settings.verify_ssl,
                person_type_key=settings.person_type_key,
                note_endpoint=settings.note_endpoint,
            )
        self._soap_client: Any = None
        self._soap_operations: set[str] = set()
        self._soap_lock = threading.Lock()  # ساخت تنبها کلاینت zeep در to_thread
        # حالت تشخیص‌داده‌شده برای ثبت یادداشت: "rest" | "soap" | None
        self._note_mode: str | None = None

    async def close(self) -> None:
        if self._rest is not None:
            await self._rest.close()

    # ------------------------------------------------------------ notes (write)

    async def save_business_note(
        self,
        *,
        identity_id: str,
        subject: str,
        content: str,
        crm_object_type_code: str | None = None,
        dedup_marker: str | None = None,
    ) -> str | None:
        """ثبت یادداشت روی پروندهٔ هویت مشتری در پیام‌گستر.

        ``dedup_marker``: چون هم REST و هم SOAP ممکن است timeout بدهند درحالی‌که
        یادداشت «ثبت شده» است، نشانهٔ یکتا در انتهای Subject قرار می‌گیرد تا
        retryها نوتِ تکراری را قابل تشخیص بدهند.

        ⭐ READ-ONLY: اگر ``write_back_enabled=False`` باشد (پیش‌فرض پروژه)،
        این متد هیچ‌چیز در پیام‌گستر نمی‌نویسد و ``None`` برمی‌گرداند. این یک
        «مهر ایمنی» است تا حتی اگر Worker یا کد دیگر مستقیماً فراخوانی کند،
        هیچ نوشته‌ای در پیام‌گستر رخ ندهد.
        """
        if not self._settings.write_back_enabled:
            logger.info(
                "save_business_note skipped — write_back_enabled=False (READ-ONLY) "
                "identity=%s subject=%r",
                identity_id,
                subject[:60],
            )
            return None
        if dedup_marker:
            subject = _append_marker(subject, dedup_marker)
        code = crm_object_type_code or self._settings.crm_object_type_code

        rest = self._rest
        if rest is not None and self._note_mode != "soap":
            # ⭐ dedup پیش از ثبت REST: اگر یادداشتی با همین marker از قبل وجود
            # داشت (مثلاً بعد از timeout که ثبت موفق بوده ولی پاسخ نرسیده)، از
            # ثبت تکراری صرف‌نظر می‌شود — همان گاردی که SOAP با GetBusinessNote دارد.
            if dedup_marker:
                try:
                    existing = await rest.find_notes_for_identity(identity_id)
                except Exception:  # noqa: BLE001 — استعلام dedup نباید ثبت را بشکند
                    existing = []
                if _rest_note_has_marker(existing, dedup_marker):
                    logger.info(
                        "یادداشت REST با marker=%s قبلاً ثبت شده؛ صرف‌نظر", dedup_marker
                    )
                    self._note_mode = "rest"
                    _metrics.CRM_NOTE_WRITE.labels(result="dedup_skipped").inc()
                    return None
            try:
                crm_id = await rest.create_note(
                    identity_id=identity_id,
                    subject=subject,
                    content=content,
                    crm_object_type_code=code,
                )
            except CrmError as exc:
                if self._settings.api_mode == "rest" or not _soap_worth_trying(exc):
                    raise
                logger.warning("ثبت یادداشت REST ناموفق (%s)؛ SOAP امتحان می‌شود", exc.code)
            else:
                self._note_mode = "rest"
                _metrics.CRM_NOTE_WRITE.labels(result="created").inc()
                return crm_id
        # SOAP (تنظیم صریح یا fallback)
        return await self._save_soap(identity_id, subject, content, code, dedup_marker)

    async def _save_soap(
        self, identity_id: str, subject: str, content: str, code: str, dedup_marker: str | None
    ) -> str | None:
        def _call() -> str | None:
            client, operations = self._ensure_soap_client()
            if (
                dedup_marker
                and "GetBusinessNote" in operations
                and _soap_note_exists(client, self._settings, identity_id, dedup_marker)
            ):
                logger.info(
                    "یادداشت با marker=%s قبلاً ثبت شده؛ از ثبت تکراری صرف‌نظر شد",
                    dedup_marker,
                )
                _metrics.CRM_NOTE_WRITE.labels(result="dedup_skipped").inc()
                return None
            result = client.service.SaveBusinessNote(
                userName=self._settings.username,
                password=self._settings.password,
                subject=subject,
                content=content,
                identityId=identity_id,
                crmObjectTypeCode=code,
            )
            # ⭐ رفع باگ: نسخهٔ قبلی ``or result`` بود که اگر CrmId روی شیءِ
            # zeep نبود، کل شیء را به str می‌کرد و یک repr طولانیِ XML را
            # به‌عنوان crm_note_id ذخیره می‌کرد. حالا فقط CrmId یا خودِ result
            # در صورت primitive بودن (str/int) پذیرفته می‌شود؛ در غیر این صورت
            # None (یادداشت ثبت شد ولی شناسه‌ای برنگشت).
            crm_id = getattr(result, "CrmId", None)
            if crm_id is None and isinstance(result, (str, int)):
                crm_id = result
            _metrics.CRM_NOTE_WRITE.labels(result="created").inc()
            return str(crm_id) if crm_id else None

        try:
            crm_id = await asyncio.to_thread(_call)
        except Exception as exc:
            raise _to_crm_error(exc) from exc
        self._note_mode = "soap"
        return crm_id

    # --------------------------------------------------------- persons (read)

    async def find_persons(
        self,
        *,
        page_number: int = 1,
        page_size: int = 50,
        queries: list[dict[str, Any]] | None = None,
    ) -> PersonPage:
        """صفحهٔ اشخاص — مبنای سینک مخاطبین (فقط REST)."""
        client = self._require_rest("خواندن اشخاص")
        try:
            return await client.find_persons(
                page_number=page_number, page_size=page_size, queries=queries
            )
        except CrmError as exc:
            raise _restyle_read_error(exc) from exc

    async def get_person(self, person_id: str) -> dict[str, Any]:
        """جزئیات کامل یک شخص (PhoneContacts و…) — فقط REST."""
        client = self._require_rest("خواندن جزئیات شخص")
        try:
            return await client.get_person(person_id)
        except CrmError as exc:
            raise _restyle_read_error(exc) from exc

    def _require_rest(self, action: str) -> PayamgostarRestClient:
        if self._rest is None:
            raise CrmError(
                "crm_rest_not_configured",
                f"{action} فقط با REST ممکن است؛ base_url پیام‌گستر را تنظیم کنید "
                "(مثلاً https://crm.company.ir یا https://company.payamgostar.com).",
                transient=False,
            )
        return self._rest

    # ------------------------------------------------------------------ verify

    async def verify_connection(self) -> tuple[bool, str]:
        """تأیید «واقعی» اتصال: احراز هویت + فراخوانی زنده + شمارش اشخاص.

        ترتیب در حالت auto: REST (خروجی غنی) → در صورت شکست، SOAP (WSDL) →
        در صورت نبود SOAP، همان خطای REST با راهنمای دقیق برمی‌گردد.

        ⚠️ اگر خطای REST از جنس «اعتبار نادرست/قفل» باشد، SOAP هم با همان
        حساب شکست می‌خورد؛ بدون امتحان، همان خطای REST برمی‌گردد (رمزها در
        هر دو پروتکل یکی‌اند).

        رفع باگ: نسخهٔ قبلی ``_rest.verify()`` را تا ۳ بار صدا می‌زد (auth +
        ping + find_persons هر بار) که هم پرهزینه بود و هم می‌توانست باعث
        قفل موقت حساب (403 — تلاش زیاد) شود. حالا نتیجهٔ اول یک‌بار محاسبه و
        reused می‌شود.
        """
        rest_detail = ""
        if self._rest is not None:
            ok, rest_detail = await self._rest.verify()
            if ok:
                return True, rest_detail
            if self._settings.api_mode == "rest":
                return False, rest_detail
            if _is_credentials_error(rest_detail):
                # خطای اعتبارسنجی پروتکل‌مستقل است؛ SOAP هم با همان رمز
                # شکست می‌خورد — بی‌فایده امتحان نکنیم.
                return False, rest_detail
            logger.warning("تأیید REST ناموفق: %s — SOAP بررسی می‌شود", rest_detail)
        # SOAP (تنظیم صریح یا auto-fallback)
        soap_detail = await self._verify_soap()
        if soap_detail is not None:
            ok_soap, soap_msg = soap_detail
            if ok_soap:
                return True, f"{soap_msg} (حالت SOAP — REST در دسترس نبود)"
            if self._rest is None:
                return False, soap_msg
            # reuse نتیجهٔ REST که بالا محاسبه شد — بدون فراخوانی مجدد.
            return False, f"REST: {rest_detail} | SOAP: {soap_msg}"
        # نه REST جواب داد و نه SOAP قابل امتحان بود
        return False, rest_detail or (
            "هیچ مسیر اتصالی پیکربندی نشده است (base_url یا wsdl_url)."
        )

    async def _verify_soap(self) -> tuple[bool, str] | None:
        """تأیید SOAP — None یعنی SOAP قابل امتحان نیست (نشانی/وابستگی نبود)."""

        def _check() -> set[str]:
            _, operations = self._ensure_soap_client()
            return operations

        try:
            operations = await asyncio.to_thread(_check)
        except ImportError as exc:
            logger.info("SOAP در دسترس نیست: %s", exc)
            return None
        except Exception as exc:  # noqa: BLE001
            return False, f"بارگذاری WSDL ناموفق بود: {exc}"
        has_save = "SaveBusinessNote" in operations
        summary = ", ".join(sorted(operations)[:8]) or "(بدون سرویس)"
        if has_save:
            return True, (
                f"SOAP متصل است (WSDL معتبر، سرویس‌ها: {summary}) — اعتبار حساب"
                " در اولین ثبت واقعی قطعی می‌شود."
            )
        return False, f"WSDL بارگذاری شد اما SaveBusinessNote ندارد؛ سرویس‌ها: {summary}"

    # ---------------------------------------------------------------- support

    def _soap_wsdl_url(self) -> str | None:
        """نشانی WSDL: تنظیم صریح، یا ساخت از base_url با مسیر استاندارد."""
        if self._settings.wsdl_url:
            url = self._settings.wsdl_url.strip()
        elif self._settings.base_url:
            url = self._settings.base_url.rstrip("/") + _SOAP_BUSINESS_NOTE_PATH
        else:
            return None
        if "?" not in url and url.lower().endswith(".svc"):
            # WCF: wsdl کامل در ?singleWsdl (چندپرونده‌ای در ?wsdl)
            url += "?singleWsdl"
        return url

    def _ensure_soap_client(self) -> tuple[Any, set[str]]:
        """ساخت تنباً (lazy) کلاینت همگام zeep — فقط داخل thread فراخوانی شود."""
        if self._soap_client is not None:
            return self._soap_client, self._soap_operations
        with self._soap_lock:
            if self._soap_client is None:
                try:
                    import requests
                    from zeep import Client
                    from zeep.transports import Transport
                except ImportError as exc:  # pragma: no cover — extra نصب نیست
                    raise ImportError(
                        "برای حالت SOAP، extra مربوطه را نصب کنید: "
                        "pip install 'sales-hub-messaging[crm]' (zeep)"
                    ) from exc
                wsdl = self._soap_wsdl_url()
                if not wsdl:
                    raise ValueError("نشانی SOAP (wsdl_url/base_url) موجود نیست")
                session = requests.Session()
                session.verify = self._settings.verify_ssl
                # ⭐ operation_timeout برای فراخوانی‌های post (SaveBusinessNote و …)
                # در zeep 4.x تنظیم نشود و فقط timeout (WSDL-load) بسته شود،
                # postها بی‌نهایت معلق می‌مانند و thread-pool از thread پر می‌شود.
                client = Client(
                    wsdl,
                    transport=Transport(
                        timeout=self._settings.timeout_s,
                        operation_timeout=self._settings.timeout_s,
                        session=session,
                    ),
                )
                try:
                    operations = set(client.service._operations)
                except AttributeError:  # pragma: no cover — WSDL بدون سرویس
                    operations = set()
                self._soap_client, self._soap_operations = client, operations
        return self._soap_client, self._soap_operations

    def supports(self, operation: str) -> bool:
        """بهترین تلاش: اگر کلاینت هنوز ساخته نشده فقط False برمی‌گرداند."""
        return operation in self._soap_operations


def _soap_worth_trying(exc: CrmError) -> bool:
    """کدام خطاهای REST «سزاوار» fallback به SOAP هستند؟

    ⚠️ رفع باگ دوبل‌نویسی: نسخهٔ قبلی روی هر خطای «موقت» (timeout/5xx) به SOAP
    fallback می‌زد. ولی timeout به‌معنای «درخواست رفت، شاید یادداشت ثبت شد،
    پاسخ گم شد» است — یعنی fallback به SOAP یک یادداشتِ تکراریِ دوم می‌ساخت
    (دقیقاً همان باگ دوبل‌کسر SMS.ir، این‌بار در سمت CRM).

    فقط خطای «مسیر وجود ندارد» (404 endpoint) سزاوار fallback است چون قطعی
    نشان می‌دهد این endpoint روی این نصب نیست و SOAP جایگزین منطقی است.
    خطای اعتبارسنجی/401 هم پروتکل‌مستقل است و در verify_connection جدا رد
    می‌شود (اینجا کد قطعی غیر-404 هم fallback نمی‌شود).
    """
    return exc.code in ("crm_note_endpoint_not_found", "crm_endpoint_not_found")


def _is_credentials_error(detail: str) -> bool:
    """آیا جزئیات خطای REST از جنس «رمز اشتباه/قفل» است؟

    این خطاها پروتکل‌مستقل‌اند (همان حساب در SOAP هم استفاده می‌شود).
    """
    markers = ("401", "403", "رمز", "قفل")
    return any(marker in detail for marker in markers)


def _restyle_read_error(exc: CrmError) -> CrmError:
    """پیام خطای خواندن اشخاص را برای زمینهٔ سینک شفاف‌تر می‌کند."""
    if exc.code == "crm_invalid_credentials":
        return CrmError(
            exc.code,
            "نام کاربری/رمز پیام‌گستر برای سینک مخاطبین معتبر نیست (401).",
            transient=False,
        )
    return exc


# ---------------------------------------------------------------------- SOAP helpers


def _append_marker(subject: str, marker: str) -> str:
    """نشانهٔ dedup در انتهای Subject — retryها نوت تکراری را قابل تشخیص می‌کنند."""
    if marker in subject:
        return subject
    return f"{subject}{_DEDUP_NOTE_SUFFIX.format(marker=marker)}"


def _soap_note_exists(client: Any, settings: CrmSettings, identity_id: str, marker: str) -> bool:
    """بررسی best-effort برای جلوگیری از یادداشت تکراری در retry."""
    try:
        result = client.service.GetBusinessNote(
            userName=settings.username,
            password=settings.password,
            identityId=identity_id,
        )
    except Exception:  # noqa: BLE001
        return False  # استعلام ممکن نبود؛ در سمت ثبت ادامه می‌دهیم
    return marker in str(result)


def _rest_note_has_marker(notes: list[dict[str, Any]], marker: str) -> bool:
    """بررسی dedup برای REST: آیا marker در Subject/Content یادداشت‌های موجود است؟

    marker در ``_append_marker`` به Subject اضافه می‌شود؛ این تابع Subject و
    Content هر یادداشت برگشتی از ``find_notes_for_identity`` را جست‌وجو می‌کند.
    اگر ``find_notes`` لیست خالی برگرداند (endpoint پشتیبانی نمی‌شد) → False
    و ثبت ادامه می‌یابد (dedup خاموش، نه خطا).
    """
    if not marker or not notes:
        return False
    for note in notes:
        haystack = " ".join(
            str(note.get(k, ""))
            for k in ("Subject", "subject", "Content", "Description", "content", "description")
        )
        if marker in haystack:
            return True
    return False


def _to_crm_error(exc: Exception) -> CrmError:
    name = type(exc).__name__
    message = str(exc)[:300]
    if "Fault" in name:
        # خطای منطقی SOAP (اعتبارسنجی/مجوز) → تکرار بی‌فایده
        return CrmError(f"soap_fault:{name}", message, transient=False)
    if "Timeout" in name or "Connection" in name:
        # خطای شبکه/timeout → تکرار در صف CRM منطقی است
        return CrmError(f"soap_transport:{name}", message, transient=True)
    if "Transport" in name:
        # zeep TransportError: فقط 5xx/timeout موقت است؛ 4xx (مثل 404 endpoint)
        # قطعی و تکرار بی‌فایده است. بدون این شاخه، 4xx تا max_attempts تکرار
        # می‌شد و فراخوانی CRM را هدر می‌داد.
        status = getattr(exc, "status_code", None)
        if isinstance(status, int) and 400 <= status < 500:
            return CrmError(f"soap_transport_{status}:{name}", message, transient=False)
        return CrmError(f"soap_transport:{name}", message, transient=True)
    # خطای ساختار/schema/XML پاسخ قطعی است (سرور XML بد برگردانده)؛ تکرار تغییری
    # نمی‌کند — نسخهٔ قبلی همهٔ این‌ها را transient می‌کرد و تا max_attempts
    # فراخوانی هدر می‌داد.
    if any(tag in name for tag in ("Parse", "XML", "Schema", "Syntax")):
        return CrmError(f"soap_parse:{name}", message, transient=False)
    return CrmError(f"soap_error:{name}", message, transient=True)


# ---------------------------------------------------------------------- note render


def render_business_note(payload: dict[str, Any]) -> tuple[str, str]:
    """ساخت Subject/Content یادداشت CRM از payload صف همگام‌سازی."""
    platform = payload["platform"]
    result = payload["result"]
    files = payload.get("files", [])
    names = "، ".join(f.get("name", "") for f in files) or "—"

    subject = f"[{payload.get('marker', 'SH')}] ارسال محتوای فروش ({platform}) — نتیجه: {result}"

    lines = [
        f"کانال: {platform}",
        f"نتیجهٔ ارسال: {result}",
        f"فایل‌ها: {names}",
        f"متن پیام: {payload.get('message_text') or '—'}",
        f"کارشناس: {payload.get('created_by', '—')}",
    ]
    for f in files:
        parts = [f"  • {f.get('name')} — {f.get('status')}"]
        if f.get("external_message_id"):
            parts.append(f"شناسهٔ پیام: {f['external_message_id']}")
        if f.get("ref_code"):
            parts.append(f"کد پیگیری: {f['ref_code']}")
        lines.append(" | ".join(parts))
    if payload.get("crm_opportunity_id"):
        lines.append(f"فرصت فروش: {payload['crm_opportunity_id']}")
    if result == "UNKNOWN":
        lines.append("توجه: وضعیت ارسال «نامشخص» است؛ پیام ممکن است رسیده باشد.")
    return subject, "\n".join(lines)
