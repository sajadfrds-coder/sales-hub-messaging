"""اتصال SOAP به پیام‌گستر — سرویس BusinessNote (SaveBusinessNote).

⚠️ نکتهٔ حیاتی معماری (FR-036): «خطای CRM هرگز باعث ارسال مجدد پیام
نمی‌شود» — چرخهٔ عمر CRM کاملاً مستقل از چرخهٔ عمر ارسال است. این کلاس فقط
توسط ``CrmSyncWorker`` و از صف ``crm_activity_sync`` فراخوانی می‌شود؛
خطای آن فقط در همین صف retry می‌شود و هیچ تأثیری روی ``send_target_items``
ندارد.

مبنا (سند SRS، بخش ۸.۱ و مراجع [2] و [3]):
* پورتال توسعه‌دهندگان پیام‌گستر فهرست سرویس‌های SOAP از جمله
  ``IAuthentication.svc``، ``IIdentity.svc``، ``IUser.svc`` و ``IBusinessNote.svc``
  را مستند کرده است؛ متد ``SaveBusinessNote`` با فیلدهای Subject، Content،
  CrmObjectTypeCode و IdentityId و خروجی CrmId.
* احراز هویت با حساب سرویس کم‌اختیار (userName/password) انجام می‌شود؛
  رمز کاربران هرگز ذخیره نمی‌شود.

پیاده‌سازی: کلاینت zeep «همگام» است و کل فراخوانی SOAP (ساخت کلاینت +
فراخوانی متد) داخل ``asyncio.to_thread`` انجام می‌شود تا event loop
worker قفل نشود. zeep عمداً داخل متد import می‌شود تا نبود extra مربوطه
(``pip install 'sales-hub-messaging[crm]'``) با پیام فارسی روشن شود.

⚠️ نام دقیق پارامترها/namespace به WSDL نصب سازمان شما بستگی دارد؛
این کلاس «نقطهٔ اتصال» است و در فاز کشف فنی (فاز ۰) تطبیق داده می‌شود.
"""

from __future__ import annotations

import asyncio
import logging
import threading
from typing import Any

from sales_hub_messaging.config import CrmSettings
from sales_hub_messaging.domain.ports import CrmError, CrmGateway

logger = logging.getLogger(__name__)

_DEDUP_NOTE_SUFFIX = " [dedup:{marker}]"


class PayamgostarCrmGateway(CrmGateway):
    def __init__(self, settings: CrmSettings) -> None:
        if not settings.wsdl_url:
            raise ValueError("SHM_CRM__WSDL_URL تنظیم نشده است")
        self._settings = settings
        self._client: Any = None
        self._operations: set[str] = set()
        self._lock = threading.Lock()  # ساخت تنبها کلاینت zeep در to_thread

    # --------------------------------------------------------------------- api

    async def save_business_note(
        self,
        *,
        identity_id: str,
        subject: str,
        content: str,
        crm_object_type_code: str | None = None,
        dedup_marker: str | None = None,
    ) -> str | None:
        """ثبت یادداشت روی پروندهٔ هویت مشتری در پیام‌گستر (SaveBusinessNote).

        ``dedup_marker``: چون SOAP هم ممکن است timeout بدهد درحالی‌که یادداشت
        «ثبت شده» است، نشانهٔ یکتا (مثل ``SH:1A2B3C4D``) در «انتهای Subject»
        قرار می‌گیرد تا retryها نوتِ تکراری را قابل تشخیص بدهند؛ در صورت
        وجود متد استعلام (GetBusinessNote) پیش از ثبت تکراری چک می‌شود.
        """
        if dedup_marker:
            subject = _append_marker(subject, dedup_marker)

        def _call() -> str | None:
            client, operations = self._ensure_client()
            if (
                dedup_marker
                and "GetBusinessNote" in operations
                and _note_exists(client, self._settings, identity_id, dedup_marker)
            ):
                logger.info(
                    "یادداشت با marker=%s قبلاً ثبت شده؛ از ثبت تکراری صرف‌نظر شد",
                    dedup_marker,
                )
                return None
            code = crm_object_type_code or self._settings.crm_object_type_code
            try:
                result = client.service.SaveBusinessNote(
                    userName=self._settings.username,
                    password=self._settings.password,
                    subject=subject,
                    content=content,
                    identityId=identity_id,
                    crmObjectTypeCode=code,
                )
            except Exception as exc:
                raise _to_crm_error(exc) from exc
            crm_id = getattr(result, "CrmId", None) or result
            return str(crm_id) if crm_id else None

        return await asyncio.to_thread(_call)

    # ------------------------------------------------------------------ helper

    def _ensure_client(self) -> tuple[Any, set[str]]:
        """ساخت تنبها (lazy) کلاینت همگام zeep — فقط داخل thread فراخوانی شود."""
        if self._client is not None:
            return self._client, self._operations
        with self._lock:
            if self._client is None:
                try:
                    from zeep import Client
                    from zeep.transports import Transport
                except ImportError as exc:  # pragma: no cover
                    raise ImportError(
                        "برای اتصال به CRM، extra مربوطه را نصب کنید: "
                        "pip install 'sales-hub-messaging[crm]' (zeep)"
                    ) from exc
                transport = Transport(timeout=self._settings.timeout_s)
                client = Client(self._settings.wsdl_url, transport=transport)
                try:
                    operations = set(client.service._operations)
                except AttributeError:  # pragma: no cover — WSDL بدون سرویس
                    operations = set()
                self._client, self._operations = client, operations
        return self._client, self._operations

    def supports(self, operation: str) -> bool:
        """بهترین تلاش: اگر کلاینت هنوز ساخته نشده فقط False برمی‌گرداند."""
        return operation in self._operations

    async def verify_connection(self) -> tuple[bool, str]:
        """تأیید اتصال برای onboarding مستأجر (فاز R&D) — best-effort.

        ۱) WSDL بارگذاری می‌شود (نشانی سرور/گواهی/دسترسی شبکه تایید می‌شود).
        ۲) نام سرویس‌های موجود گزارش می‌شود (SaveBusinessNote و استعلام‌ها).

        ⚠️ «اعتبار username/password» فقط با اولین فراخوانی واقعی SOAP قطعی
        می‌شود؛ این متد اتصال/نشانی را تایید می‌کند و فهرست سرویس‌ها را
        برمی‌گرداند تا خطای پیکربندی واضح باشد. خطای احراز هویت در اولین
        ثبت سابقه با پیام روشن به NEEDS_REVIEW می‌رود (بدون retry).
        """
        def _check() -> set[str]:
            _, operations = self._ensure_client()
            return operations

        try:
            operations = await asyncio.to_thread(_check)
        except ImportError as exc:
            return False, str(exc)
        except Exception as exc:  # noqa: BLE001 — WSDL/شبکه/اعتبار
            return False, f"بارگذاری WSDL ناموفق بود: {exc}"

        has_save = "SaveBusinessNote" in operations
        summary = ", ".join(sorted(operations)[:8]) or "(بدون سرویس)"
        detail = f"WSDL معتبر است؛ سرویس‌ها: {summary}"
        if not has_save:
            detail += (
                " — ⚠️ سرویس SaveBusinessNote در WSDL یافت نشد؛ "
                "نشانی/نسخهٔ سرویس را بررسی کنید."
            )
        return True, detail


def _append_marker(subject: str, marker: str) -> str:
    """نشانهٔ dedup در انتهای Subject — retryهای SOAP نوت تکراری را قابل تشخیص می‌کنند."""
    if marker in subject:
        return subject
    return f"{subject}{_DEDUP_NOTE_SUFFIX.format(marker=marker)}"


def _note_exists(client: Any, settings: CrmSettings, identity_id: str, marker: str) -> bool:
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


def render_business_note(payload: dict[str, Any]) -> tuple[str, str]:
    """ساخت Subject/Content یادداشت CRM از payload صف همگام‌سازی."""
    platform = payload["platform"]
    result = payload["result"]
    files = payload.get("files", [])
    names = "، ".join(f.get("name", "") for f in files) or "—"

    subject = (
        f"[{payload.get('marker', 'SH')}] ارسال محتوای فروش ({platform}) — نتیجه: {result}"
    )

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


def _to_crm_error(exc: Exception) -> CrmError:
    name = type(exc).__name__
    message = str(exc)[:300]
    if "Fault" in name:
        # خطای منطقی SOAP (اعتبارسنجی/مجوز) → تکرار بی‌فایده
        return CrmError(f"soap_fault:{name}", message, transient=False)
    if "Timeout" in name or "Transport" in name or "Connection" in name:
        # خطای شبکه/timeout → تکرار در صف CRM منطقی است
        return CrmError(f"soap_transport:{name}", message, transient=True)
    return CrmError(f"soap_error:{name}", message, transient=True)
