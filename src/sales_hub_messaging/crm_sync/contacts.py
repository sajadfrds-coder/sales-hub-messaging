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

import logging
from typing import Any

import asyncpg

from sales_hub_messaging.crm.payamgostar_rest import PersonPage
from sales_hub_messaging.crm.phones import (
    pick_mobile_phone,
    render_phones_json,
)
from sales_hub_messaging.domain.enums import Channel, ConsentEventType
from sales_hub_messaging.sending import outbox
from sales_hub_messaging.tenancy import store
from sales_hub_messaging.tenancy.crm import TenantCrmResolver

logger = logging.getLogger(__name__)

#: کانال‌هایی که «شماره موبایل» را به‌عنوان handle می‌پذیرند — فقط برای این
#: کانال‌ها ثبت خودکار مخاطبِ سینک‌شده معنا دارد (بات‌ها chat_id می‌خواهند).
PHONE_BASED_CHANNELS = (Channel.BALE_SAFIR, Channel.TELEGRAM_USER)

#: سقف ایمنی هر اجرا — جلوگیری از حلقهٔ بی‌پایان روی پاسخ‌های غیرمنتظره.
DEFAULT_MAX_CONTACTS = 2000


class ContactSyncService:
    def __init__(self, pool: asyncpg.Pool, resolver: TenantCrmResolver) -> None:
        self._pool = pool
        self._resolver = resolver

    async def sync(
        self, tenant_id: str, *, max_contacts: int = DEFAULT_MAX_CONTACTS, page_size: int = 50
    ) -> dict[str, Any]:
        """سینک کامل اشخاص پیام‌گستر — idempotent و قابل تکرار (upsert).

        خروجی: آمار اجرا (contacts_upserted، pages_fetched، total، run_id).
        خطاها در crm_contact_sync_runs ثبت و دوباره raise می‌شوند.
        """
        run_id = await self._start_run(tenant_id)
        upserted = 0
        pages = 0
        try:
            gateway = await self._resolver.get(tenant_id)
            page_number = 1
            while upserted < max_contacts:
                page: PersonPage = await gateway.find_persons(
                    page_number=page_number, page_size=page_size
                )
                pages += 1
                if not page.items:
                    break
                # ⭐ پرفورمنس: به‌جای N+1 (هر شخص یک pool.acquire + یک INSERT)،
                # کل صفحه را در یک دستور multi-row unnest upsert می‌کنیم. ۵۰
                # مخاطب: ۵۰ checkout → ۱. برای ۲۰۰۰ مخاطب: ~۴۰ صفحه × ۱ = ۴۰
                # دستور به‌جای ۲۰۰۰.
                remaining = max_contacts - upserted
                batch = page.items[:remaining]
                page_contacts = [_person_to_contact(p) for p in batch]
                n = await store.upsert_crm_contacts_bulk(self._pool, tenant_id, page_contacts)
                upserted += len(batch)
                if upserted >= max_contacts:
                    break
                if len(page.items) < page_size:
                    break
                page_number += 1
        except Exception as exc:
            await self._finish_run(
                run_id, status="FAILED", error=f"{type(exc).__name__}: {exc}"[:500]
            )
            raise
        await self._finish_run(run_id, status="DONE", upserted=upserted, pages=pages)
        logger.info(
            "crm contacts synced tenant=%s upserted=%s pages=%s", tenant_id, upserted, pages
        )
        return {
            "run_id": str(run_id),
            "contacts_upserted": upserted,
            "pages_fetched": pages,
            "max_contacts": max_contacts,
        }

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
