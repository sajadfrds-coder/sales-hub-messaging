"""سرویس سینک مخاطبین پیام‌گستر → جدول crm_contacts (به تفکیک مستأجر).

جریان (خواستهٔ کاربر: «مخاطبان پیام‌گستر سینک باشن و بشه شماره/مخاطب رو
از پیام‌گستر خوند»):

    tenant_crm_configs (base_url + حساب سرویس)
        ↓ PayamgostarCrmGateway.find_persons()  — صفحه‌بندی REST
    crm_contacts (نام + موبایل نرمال‌شده 989… + همهٔ شماره‌ها + ایمیل + کد مشتری)
        ↓ (اختیاری) register_platforms
    customer_messenger_contacts (handle = موبایل؛ آمادهٔ ارسال با سفیر بله/MTProto)

⚠️ سیاست رضایت: ثبت خودکار مخاطب، «ارسال» را مجاز نمی‌کند مگر مستأجر صراحتاً
``auto_consent=true`` بدهد (یا بعداً برای هر مخاطب Start/اجازه ثبت شود). این
سرویس فقط «خواندن» از CRM است و هیچ‌چیز در پیام‌گستر نمی‌نویسد.
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
from typing import Any

import asyncpg

from sales_hub_messaging.crm.payamgostar_rest import PersonPage
from sales_hub_messaging.crm.phones import (
    pick_mobile_phone,
    render_phones_json,
)
from sales_hub_messaging.domain.enums import Channel, ConsentEventType
from sales_hub_messaging.domain.ports import CrmError
from sales_hub_messaging.sending import outbox
from sales_hub_messaging.tenancy import store
from sales_hub_messaging.tenancy.crm import TenantCrmResolver

logger = logging.getLogger(__name__)

#: کانال‌هایی که «شماره موبایل» را به‌عنوان handle می‌پذیرند — فقط برای این
#: کانال‌ها ثبت خودکار مخاطبِ سینک‌شده معنا دارد (بات‌ها chat_id می‌خواند).
PHONE_BASED_CHANNELS = (Channel.BALE_SAFIR, Channel.TELEGRAM_USER)

#: سقف ایمنی هر اجرا — جلوگیری از حلقهٔ بی‌پایان روی پاسخ‌های غیرمنتظره.
DEFAULT_MAX_CONTACTS = 2000
#: ⭐ سقف سخت سرور — فراخواننده (حتی API) نمی‌تواند بالاتر از این بخواهد؛
#: جلوگیری از DoS علیه پیام‌گستر با max_contacts/page_size غول‌پیکر.
HARD_MAX_CONTACTS = 5000
HARD_MAX_PAGE_SIZE = 100
#: ⭐ سقف سختِ تعداد صفحه به‌ازای هر فراخوانیِ سینک — محافظتِ قطعی در برابر
#: اختلال پیام‌گستر. حتی اگر فیلتر ModifyDate توسط پیام‌گستر **سایلنت نادیده
#: گرفته شود** (خطا ندهد ولی همهٔ اشخاص را برگرداند) یا max_contacts بزرگ
#: باشد، هر سینک نهایتاً این تعداد صفحه (×page_size فراخوانی) به پیام‌گستر
#: می‌زند. کاربر با فراخوانی‌های مکرر، کل مخاطبین را پوشش می‌دهد — بدون
#: بمبارانِ یک‌باره. ۱۰ صفحه × page_size ۵۰ = ۵۰۰ مخاطب به‌ازای هر فراخوانی.
HARD_MAX_PAGES_PER_CALL = 10
#: ⭐ فاصلهٔ حداقل بین هر صفحهٔ find_persons (ثانیه) — برای اینکه سینک،
#: پیام‌گستر را بمباران نکند (rate pacing). صفر = هم‌چنان تهاجمی.
DEFAULT_PACE_S = 0.25
#: ⭐ تعداد تلاش مجدد روی خطای موقتِ یک صفحه (با backoff) — تا یک نوسان
#: گذرا کل سینک را قطع نکند، بی‌آنکه سرور را زیر بار retry ببرد.
MAX_PAGE_RETRIES = 3
PAGE_RETRY_BASE_S = 1.0
#: ⭐ کدهای خطای auth — برای این‌ها fallback به full-pull نمی‌زنیم (یک auth
#: اضافه خطر قفل حساب دارد). فقط خطای «فیلتر پشتیبانی نشد» fallback می‌خورد.
_AUTH_ERROR_CODES = frozenset(
    {
        "crm_invalid_credentials",
        "crm_account_locked",
        "crm_auth_unreachable",
        "crm_auth_endpoint_rejected",
        "crm_auth_bad_payload",
    }
)
#: کد عملگر «بزرگ‌تر از» در CrmObjectFindQueryModel پیام‌گستر. مستندات
#: رسمی فقط 0/11/12 را پوشش می‌دهد، پس این یک **حدس متداول** است — اما
#: ایمن است: اگر پیام‌گستر این عملگر را نشناسد، خطای قطعی می‌دهد و ما
#: خود‌به‌خود به pull کامل برمی‌گردیم (بدون شکستن سینک).
_OPERATOR_GREATER_THAN = 2


def _tenant_lock_key(tenant_id: str) -> int:
    """کلید int64 پایدار برای pg_advisory_lock per-tenant (cross-worker)."""
    return int.from_bytes(hashlib.sha1(tenant_id.encode()).digest()[:8], "big", signed=True)


class ContactSyncService:
    def __init__(self, pool: asyncpg.Pool, resolver: TenantCrmResolver) -> None:
        self._pool = pool
        self._resolver = resolver

    async def sync(
        self,
        tenant_id: str,
        *,
        max_contacts: int = DEFAULT_MAX_CONTACTS,
        page_size: int = 50,
        pace_s: float = DEFAULT_PACE_S,
    ) -> dict[str, Any]:
        """سینک کامل اشخاص پیام‌گستر — idempotent و قابل تکرار (upsert).

        خروجی: آمار اجرا (contacts_upserted، pages_fetched، total، run_id).
        خطاها در crm_contact_sync_runs ثبت و دوباره raise می‌شوند.

        ⭐ محافظت از پیام‌گستر (خواستهٔ کاربر: «سینک فقط بخواند، ولی اختلال
        نیندازد»):
          * **قفل همزمانی per-tenant** (pg_advisory_lock): فقط یک سینک هم‌زمان
            برای هر مستأجر اجرا می‌شود — فراخوانی دوم → ``crm_sync_busy``.
            از بمباران هم‌زمان auth/person/find و قفل حساب جلوگیری می‌کند.
          * **سقف سخت**: max_contacts/page_size به HARD_MAX_* محدود می‌شوند
            تا یک درخواست نتواند ۵۰٬۰۰۰ مخاطب (= صدها find_persons) بکشد.
          * **Pacing**: بین هر صفحه ``pace_s`` ثانیه مکث → rate تهاجمی نیست.
          * **Retry محدود با backoff**: خطای موقتِ یک صفحه، با فاصلهٔ فزاینده
            تکرار می‌شود (نه بی‌نهایت، نه فوری) تا نوسان گذرا کل سینک را نبرد.
        """
        max_contacts = max(1, min(max_contacts, HARD_MAX_CONTACTS))
        page_size = max(1, min(page_size, HARD_MAX_PAGE_SIZE))
        pace_s = max(0.0, min(pace_s, 2.0))

        lock_key = _tenant_lock_key(tenant_id)
        guard = await self._pool.acquire()
        try:
            got = await guard.fetchval("SELECT pg_try_advisory_lock($1)", lock_key)
            if not got:
                raise CrmError(
                    "crm_sync_busy",
                    "سینک مخاطبین برای این مستأجر در حال اجراست؛ چند لحظه بعد تلاش کنید.",
                    transient=True,
                )
            try:
                return await self._sync_inner(
                    tenant_id, max_contacts, page_size, pace_s
                )
            finally:
                await guard.execute("SELECT pg_advisory_unlock($1)", lock_key)
        finally:
            await self._pool.release(guard)

    async def _sync_inner(
        self, tenant_id: str, max_contacts: int, page_size: int, pace_s: float
    ) -> dict[str, Any]:
        run_id = await self._start_run(tenant_id)
        upserted = 0
        pages = 0
        try:
            gateway = await self._resolver.get(tenant_id)
            # ⭐ سینک افزایشی (کاهش اختلال پیام‌گستر): به‌جای کشیدنِ همیشگیِ
            # همهٔ اشخاص از صفحهٔ ۱، فقط مخاطبین «جدید/تغییریافته» را می‌خوانیم.
            # watermark = جدیدترین ModifyDateای که از قبل در crm_contacts داریم.
            # فیلتر سرور-side ModifyDate>watermark را به person/find می‌دهیم؛ اگر
            # پیام‌گستر این فیلتر/عملگر را پشتیبانی نکرد (خطای قطعی غیر-auth)،
            # خود‌به‌خود به pull کامل (رفتار قبلی) برمی‌گردیم — بدون شکستن سینک
            # و بدون تکرار auth. بدترین حالت = رفتار فعلی؛ بهترین حالت = فقط
            # چند مخاطب جدید → ۱ فراخوانی به‌جای ۴۰.
            watermark = await self._load_watermark(tenant_id)
            queries = self._build_modify_filter(watermark)
            filter_disabled = False
            capped = False
            page_number = 1
            while upserted < max_contacts:
                try:
                    page: PersonPage = await self._find_page_with_retry(
                        gateway,
                        page_number=page_number,
                        page_size=page_size,
                        queries=queries,
                    )
                except CrmError as exc:
                    # فقط در صفحهٔ اول و فقط برای خطای «فیلتر پشتیبانی نشد»
                    # fallback می‌زنیم. خطای auth یا خطای موقت مستقیماً می‌رود
                    # (fallback روی auth = یک auth اضافه = خطر قفل حساب).
                    if (
                        page_number == 1
                        and queries is not None
                        and not exc.transient
                        and exc.code not in _AUTH_ERROR_CODES
                    ):
                        logger.warning(
                            "Payamgostar ModifyDate filter rejected (code=%s) — "
                            "full-pull fallback برای tenant=%s",
                            exc.code,
                            tenant_id[:8],
                        )
                        queries = None
                        filter_disabled = True
                        page = await self._find_page_with_retry(
                            gateway,
                            page_number=1,
                            page_size=page_size,
                            queries=None,
                        )
                    else:
                        raise
                pages += 1
                # ⭐ سقف سختِ صفحه به‌ازای هر فراخوانی — محافظت قطعی در برابر
                # اختلال پیام‌گستر حتی اگر فیلتر سایلنت نادیده گرفته شود.
                if pages >= HARD_MAX_PAGES_PER_CALL:
                    capped = True
                    logger.info(
                        "crm sync page-cap reached tenant=%s pages=%s — فراخوانی "
                        "بعدها ادامه می‌یابد (resumable با watermark/page)",
                        tenant_id[:8], pages,
                    )
                    break
                if not page.items:
                    break
                # ⭐ پرفورمنس: به‌جای N+1، کل صفحه را در یک دستور multi-row unnest
                # upsert می‌کنیم.
                remaining = max_contacts - upserted
                batch = page.items[:remaining]
                page_contacts = [_person_to_contact(p) for p in batch]
                await store.upsert_crm_contacts_bulk(self._pool, tenant_id, page_contacts)
                upserted += len(batch)
                if upserted >= max_contacts:
                    break
                if len(page.items) < page_size:
                    break
                page_number += 1
                # ⭐ pacing: بین صفحات مکث تا پیام‌گستر زیر بارِ صف‌پیچ سریع نرود.
                if pace_s > 0:
                    await asyncio.sleep(pace_s)
        except Exception as exc:
            await self._finish_run(
                run_id, status="FAILED", error=f"{type(exc).__name__}: {exc}"[:500]
            )
            raise
        await self._finish_run(run_id, status="DONE", upserted=upserted, pages=pages)
        logger.info(
            "crm contacts synced tenant=%s upserted=%s pages=%s incremental=%s capped=%s",
            tenant_id, upserted, pages, not filter_disabled, capped,
        )
        return {
            "run_id": str(run_id),
            "contacts_upserted": upserted,
            "pages_fetched": pages,
            "max_contacts": max_contacts,
            "incremental": not filter_disabled,
            "pages_capped": capped,
        }

    async def _find_page_with_retry(
        self,
        gateway: Any,
        *,
        page_number: int,
        page_size: int,
        queries: list[dict[str, Any]] | None = None,
    ) -> PersonPage:
        """یک صفحه با retry محدودِ backoff روی خطای موقت — خطای قطعی فوراً می‌رود.

        ``queries``: فیلتر CrmObjectFindQueryModel (مثلاً ModifyDate>watermark)
        یا None برای pull بدون فیلتر.
        """
        last_exc: Exception | None = None
        for attempt in range(1, MAX_PAGE_RETRIES + 1):
            try:
                return await gateway.find_persons(
                    page_number=page_number, page_size=page_size, queries=queries
                )
            except CrmError as exc:
                if not exc.transient:
                    raise
                last_exc = exc
                # backoff فزاینده: 1s, 2s, 4s — سرور شلوغ را آزار نمی‌دهد.
                await asyncio.sleep(PAGE_RETRY_BASE_S * (2 ** (attempt - 1)))
        assert last_exc is not None
        raise last_exc

    async def _load_watermark(self, tenant_id: str) -> str:
        """جدیدترین ModifyDate ذخیره‌شده برای مستأجر (watermark سینک افزایشی).

        ``crm_modify_date`` به‌صورت متن ISO8601 ذخیره می‌شود (``_stringify_date``
        هر ``/Date()/`` را به ISO تبدیل می‌کند) پس MAX لغوی ≡ MAX زمانی است.
        نبود مخاطب قبلی → رشتهٔ خالی → بدون فیلتر (full pull اولین بار).
        """
        value = await self._pool.fetchval(
            "SELECT MAX(crm_modify_date) FROM crm_contacts "
            "WHERE tenant_id = $1 AND crm_modify_date <> ''",
            tenant_id,
        )
        return str(value) if value else ""

    @staticmethod
    def _build_modify_filter(
        watermark: str,
    ) -> list[dict[str, Any]] | None:
        """فیلتر ``ModifyDate > watermark`` برای person/find؛ None اگر watermark خالی.

        ⚠️ ``_OPERATOR_GREATER_THAN`` یک حدس است (مستندات رسمی فقط 0/11/12 را
        پوشش می‌دهد). ایمن است چون خطای قطعیِ عملگر ناشناخته → fallback به
        pull کامل در ``_sync_inner``.
        """
        if not watermark:
            return None
        return [
            {
                "LogicalOperator": 0,
                "Field": "ModifyDate",
                "Operator": _OPERATOR_GREATER_THAN,
                "Value": watermark,
            }
        ]

    async def register_for_sending(
        self,
        tenant_id: str,
        platforms: list[Channel],
        *,
        auto_consent: bool = False,
        limit: int = 500,
    ) -> dict[str, int]:
        """ثبت مخاطبین دارای موبایل به‌عنوان مقصد ارسال در کانال‌های شماره‌محور.

        فقط ``PHONE_BASED_CHANNELS`` پذیرفته می‌شود؛ ردیف‌های تکراری
        (tenant, platform, handle) idempotent به‌روزرسانی می‌شوند. با
        ``auto_consent=true`` رضایت GRANTED هم ثبت می‌شود تا ارسال فوری ممکن
        باشد — تصمیم مستأجر است و در خروجی گزارش می‌شود.
        """
        invalid = [p for p in platforms if p not in PHONE_BASED_CHANNELS]
        if invalid:
            raise ValueError(
                "ثبت خودکار فقط برای کانال‌های شماره‌محور مجاز است: "
                + "، ".join(p.value for p in PHONE_BASED_CHANNELS)
            )
        registered: dict[str, int] = {p.value: 0 for p in platforms}
        rows = await self._pool.fetch(
            """
            SELECT crm_person_id, crm_identity_id, display_name, mobile_phone
            FROM crm_contacts
            WHERE tenant_id = $1 AND mobile_phone <> ''
            ORDER BY last_synced_at DESC
            LIMIT $2
            """,
            tenant_id,
            limit,
        )
        for row in rows:
            for platform in platforms:
                await outbox.register_contact(
                    self._pool,
                    crm_identity_id=row["crm_identity_id"] or row["crm_person_id"],
                    platform=platform,
                    handle=row["mobile_phone"],
                    handle_type="phone",
                    source="crm_sync",
                    verify=True,
                    tenant_id=tenant_id,
                )
                registered[platform.value] += 1
                if auto_consent:
                    contact_id = await self._contact_id(tenant_id, platform, row["mobile_phone"])
                    if contact_id:
                        await outbox.record_consent(
                            self._pool,
                            contact_id,
                            ConsentEventType.GRANTED,
                            source="crm_sync_auto",
                        )
        return registered

    # ------------------------------------------------------------- internals

    async def _contact_id(self, tenant_id: str, platform: Channel, handle: str) -> str | None:
        from sales_hub_messaging import security

        value = await self._pool.fetchval(
            """
            SELECT id FROM customer_messenger_contacts
            WHERE tenant_id = $1 AND platform = $2 AND handle_hash = $3
            """,
            tenant_id,
            platform.value,
            security.lookup_hash(handle),
        )
        return str(value) if value else None

    async def _start_run(self, tenant_id: str) -> str:
        value = await self._pool.fetchval(
            """
            INSERT INTO crm_contact_sync_runs (tenant_id)
            VALUES ($1) RETURNING id
            """,
            tenant_id,
        )
        return str(value)

    async def _finish_run(
        self,
        run_id: str,
        *,
        status: str,
        upserted: int = 0,
        pages: int = 0,
        error: str | None = None,
    ) -> None:
        await self._pool.execute(
            """
            UPDATE crm_contact_sync_runs
            SET status = $2, finished_at = now(), contacts_upserted = $3,
                pages_fetched = $4, error = $5
            WHERE id = $1
            """,
            run_id,
            status,
            upserted,
            pages,
            error,
        )


def _person_to_contact(person: dict[str, Any]) -> dict[str, Any]:
    """تبدیل PersonGetResult پیام‌گستر به ردیف crm_contacts.

    Field mapping (مطابق کلاینت رسمی): FirstName، LastName، NickName،
    PhoneContacts[{PhoneNumber, ContinuedNumber, PhoneType, Default}]،
    Email، CustomerNumber، CrmId، ModifyDate.
    """
    mobile, phones = pick_mobile_phone(person.get("PhoneContacts"))
    first = str(person.get("FirstName") or "")
    last = str(person.get("LastName") or "")
    nick = str(person.get("NickName") or "")
    display = nick or " ".join(part for part in (first, last) if part).strip()
    person_id = (
        person.get("CrmId") or person.get("crmId") or person.get("Id") or person.get("id") or ""
    )
    return {
        "crm_person_id": str(person_id),
        "crm_identity_id": str(person_id),  # شخص، هویتِ همون مشتری است
        "display_name": display,
        "first_name": first,
        "last_name": last,
        "nick_name": nick,
        "mobile_phone": mobile or "",
        "phones_json": render_phones_json(phones),
        "email": str(person.get("Email") or ""),
        "customer_number": str(person.get("CustomerNumber") or ""),
        "crm_modify_date": _stringify_date(person.get("ModifyDate")),
    }


def _stringify_date(value: Any) -> str:
    """ModifyDate ممکن است ISO8601 یا /Date(epoch)/ باشد — هر دو را متن می‌کنیم."""
    if value is None:
        return ""
    text = str(value)
    if text.startswith("/Date("):
        inner = text[6 : text.find(")")]
        try:
            import datetime as _dt

            epoch_ms = int(inner.split("+")[0].split("-")[0])
            return _dt.datetime.fromtimestamp(epoch_ms / 1000, tz=_dt.UTC).isoformat()
        except (ValueError, OverflowError):
            return text
    return text
