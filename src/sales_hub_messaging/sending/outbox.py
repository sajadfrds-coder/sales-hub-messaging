"""Outbox — صف پایدار ارسال مبتنی بر PostgreSQL (الگوی Transactional Outbox).

چرا صف در DB و نه Redis؟ چون «ایجاد درخواست»، «آیتم‌های ارسال» و «آیتم
همگام‌سازی CRM» باید در یک تراکنش اتمی ثبت شوند تا در هیچ شرایطی نتیجهٔ
ارسال بدون مسئول CRM sync گم نشود. چند Worker هم‌زمان با
``FOR UPDATE SKIP LOCKED`` بدون قفل‌شدگی کار می‌کنند.
"""

from __future__ import annotations

import json
import logging
import secrets
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from functools import lru_cache
from typing import Any

import asyncpg

from sales_hub_messaging import security
from sales_hub_messaging.adapters.smsir import fit_sms_caption
from sales_hub_messaging.domain.enums import (
    Channel,
    ConsentEventType,
    ItemStatus,
    RequestStatus,
)
from sales_hub_messaging.tenancy.store import SYSTEM_TENANT_ID

logger = logging.getLogger(__name__)


@lru_cache(maxsize=1)
def smsir_defaults() -> Any:
    """پیکربندی SMS.ir از env — سقف پارت کپشن پیامک (یک‌بار خوانده می‌شود).

    lazy import تا import این ماژول پیکربندی را اجباری نکند.
    """
    from sales_hub_messaging.config import SmsIrSettings

    return SmsIrSettings()


async def smsir_items_sent_today(pool: asyncpg.Pool, tenant_id: str) -> int:
    """شمارش آیتم‌های پیامکِ مصرف‌شدهٔ امروزِ این مستأجر — گیتِ بودجهٔ روزانه.

    مبنا «آیتم» است نه پارت (هر آیتم حداقل ۱ پیامک کسر می‌کند؛ پارت‌ها با
    ``fit_sms_caption`` از قبل سقف‌دار شده‌اند): ACCEPTED/UNKNOWN امروز
    (قطعی‌شده) + SENDING جاری (در حال کسر اعتبار).
    """
    async with pool.acquire() as conn:
        return int(
            await conn.fetchval(
                """
                SELECT count(*) FROM send_target_items
                WHERE platform = 'smsir' AND tenant_id = $1::uuid
                  AND (
                    (status IN ('ACCEPTED', 'UNKNOWN')
                     AND finalized_at >= date_trunc('day', now()))
                    OR
                    (status = 'SENDING' AND claimed_at >= date_trunc('day', now()))
                  )
                """,
                tenant_id,
            )
        )


class InvalidTargetError(ValueError):
    """مقصد انتخابی مجاز نیست (هویت/verify/رضایت نامعتبر)."""

    def __init__(self, contact_id: str, reason: str) -> None:
        super().__init__(f"contact {contact_id}: {reason}")
        self.contact_id = contact_id
        self.reason = reason


@dataclass(slots=True)
class TargetIn:
    platform: Channel
    contact_id: str


@dataclass(slots=True)
class FileIn:
    document_version_id: str
    storage_key: str
    file_name: str
    size_bytes: int


def new_ref_code() -> str:
    return f"SH-{secrets.token_hex(4).upper()}"


def decide_target_status(item_statuses: list[str]) -> str:
    """وضعیتِ مقصد را از روی وضعیتِ آیتم‌هایش محاسبه می‌کند (تابع خالص، قابل تست).

    ⭐ آیتم‌های CANCELLED (dedup triple-billing / لغو رضایت) از تصمیم خارجند:
    یک آیتمِ CANCELLED کنار یک ACCEPTED نباید مقصد را FAILED کند. در نسخهٔ
    قدیمی ``all(ACCEPTED)`` چک می‌شد و با یک CANCELLED شکست می‌خورد → FAILED،
    در حالی که پیام تحویل شده بود. حالا تصمیم روی آیتم‌های غیرِ CANCELLED
    گرفته می‌شود؛ اگر همه CANCELLED بودند → CANCELLED.
    """
    decidable = [s for s in item_statuses if s != "CANCELLED"]
    if not decidable:
        return "CANCELLED"
    if all(s == "ACCEPTED" for s in decidable):
        return "COMPLETED"
    if any(s == "UNKNOWN" for s in decidable):
        return "UNKNOWN"
    return "FAILED"


# ------------------------------------------------------------------------------
# سینک «سابقهٔ بله و پیامک» در پروندهٔ مشتری پیام‌گستر (crm_activity_sync)
# ------------------------------------------------------------------------------

#: کانال‌های مجاز سینک سابقه — خانوادهٔ بله + پیامک (SMS.ir).
#: ⭐ خواستهٔ کاربر (آپدیت سنگین دوم): «ربات بله + پیام‌گستر + اسمس» — پس
#: علاوه بر بله/سفیر، کانال پیامک GSM (smsir) هم مجاز شد. ایتا/روبیکا/تلگرام
#: هنوز هرگز عبور نمی‌کنند حتی اگر در پیکربندی فهرست شوند.
SYNC_ALLOWED_CHANNELS: frozenset[str] = frozenset({"bale", "bale_safir", "smsir"})

#: پیش‌فرض سینک: بله + سفیر + پیامک SMS.ir (همهٔ مسیرهای تماس با مشتری).
DEFAULT_SYNC_CHANNELS: frozenset[str] = frozenset({"bale", "bale_safir", "smsir"})

#: کانال‌هایی که «وضعیت قطعی» را با reconcile گزارش تحویل می‌گیرند — برای
#: این‌ها ردیف UNKNOWN فوراً سابقهٔ قطعی نمی‌گیرد؛ reconcile نتیجهٔ واقعی
#: را از API رسمی می‌پرسد و در نقطهٔ قطعی، سابقهٔ درست ساخته می‌شود
#: (در غیر این صورت سابقهٔ UNKNOWN در پرونده می‌نشست و هیچ هرگز اصلاح نمی‌شد).
RECONCILED_SYNC_CHANNELS: frozenset[str] = frozenset({"smsir"})


def gate_sync_channels(requested: str | list[str] | None) -> frozenset[str]:
    """فهرست کانال‌های درخواستی × خانوادهٔ مجاز — گاردِ کانال‌های سینک.

    ورودی رشتهٔ کاما-جداشده (پیکربندی) یا لیست؛ خروجی فقط عضوهای معتبرِ
    خانوادهٔ مجاز (بله/سفیر/پیامک). هیچ کانال دیگری هرگز عبور نمی‌کند.
    """
    if not requested:
        return DEFAULT_SYNC_CHANNELS
    parts = requested.split(",") if isinstance(requested, str) else list(requested)
    allowed = {p.strip().lower() for p in parts if p and p.strip()}
    return frozenset(allowed & SYNC_ALLOWED_CHANNELS) or DEFAULT_SYNC_CHANNELS


def crm_activity_payload(
    *,
    platform: str,
    result: str,
    message_text: str,
    created_by: str | None,
    crm_opportunity_id: str | None,
    items: list[asyncpg.Record],
) -> dict[str, Any]:
    """payload استاندارد سابقهٔ «خروجی» — قرارداد مشترک live/backfill/worker."""
    return {
        "direction": "outbound",
        "marker": "SH",
        "platform": platform,
        "result": result,
        "message_text": message_text or "",
        "created_by": created_by or "",
        "crm_opportunity_id": crm_opportunity_id or "",
        "files": [
            {
                "name": i["file_name"],
                "status": i["status"],
                "external_message_id": i["external_message_id"],
                "ref_code": i["ref_code"],
            }
            for i in items
        ],
    }


async def enqueue_crm_sync_row(
    conn: asyncpg.Connection,
    *,
    tenant_id: str,
    idempotency_key: str,
    crm_identity_id: str,
    payload: dict[str, Any],
    target_id: str | None = None,
) -> bool:
    """درج یک ردیف سابقه در صف ``crm_activity_sync`` (idempotent).

    ``ON CONFLICT (idempotency_key) DO NOTHING``: تکرارِ finalize/webhook/
    backfill هرگز ردیف دوباره نمی‌سازد — کلیدِ پایدار تنها نگهبان یکتایی است
    (بعد از migration 011 که UNIQUE(target_id) برداشته شد تا ردیف‌های «ورودی»
    بدون target هم ممکن شوند). True = ردیف جدید درج شد.
    """
    inserted = await conn.fetchval(
        """
        INSERT INTO crm_activity_sync
            (tenant_id, target_id, idempotency_key, crm_identity_id, payload)
        VALUES ($1, $2::uuid, $3, $4, $5::jsonb)
        ON CONFLICT (idempotency_key) DO NOTHING
        RETURNING id
        """,
        tenant_id,
        target_id,
        idempotency_key,
        crm_identity_id,
        json.dumps(payload, ensure_ascii=False, default=str),
    )
    return inserted is not None


async def enqueue_inbound_activity(
    pool: asyncpg.Pool,
    *,
    tenant_id: str,
    platform: str,
    handle: str,
    update_key: str,
    text: str,
    chat_id: str,
    occurred_at: str,
    ref_code: str | None = None,
    is_start: bool = False,
) -> bool:
    """ثبت «سابقهٔ ورودی» (پیام دریافتی مشتری در بله) در صف CRM.

    ⭐ این سابقه‌ها مهم‌ترین بخش پروندهٔ مشتری‌اند: سؤال/پاسخ واقعی مشتری که
    تا امروز فقط /start هندل می‌شد و هیچ ردی از متن پیام‌هایش در CRM نبود.

    فقط مخاطبِ «بسته‌شده» (VERIFIED + GRANTED + crm_identity_id ثبت‌شده)
    سابقه می‌گیرد؛ پیام از چت ناشناس/بدون رضایت ثبت نمی‌شود (هم‌راستا با
    قواعد compliance ارسال). تکرارِ تحویل وب‌هوک با کلید
    ``inbound:{tenant}:{platform}:{update_key}`` دفع می‌شود.
    """
    handle_hash = security.lookup_hash(handle)
    async with pool.acquire() as conn:
        contact = await conn.fetchrow(
            """
            SELECT id, crm_identity_id FROM customer_messenger_contacts
            WHERE tenant_id=$1 AND platform=$2 AND handle_hash=$3
              AND status='VERIFIED' AND consent_status='GRANTED'
              AND crm_identity_id IS NOT NULL
            """,
            tenant_id,
            platform,
            handle_hash,
        )
        if contact is None:
            return False
        payload = {
            "direction": "inbound",
            "marker": "SH",
            "platform": platform,
            "text": (text or "").strip(),
            "chat_id": chat_id,
            "update_key": update_key,
            "occurred_at": occurred_at,
            "ref_code": ref_code or "",
            "is_start": is_start,
        }
        return await enqueue_crm_sync_row(
            conn,
            tenant_id=tenant_id,
            idempotency_key=f"inbound:{tenant_id}:{platform}:{update_key}",
            crm_identity_id=contact["crm_identity_id"],
            payload=payload,
        )


async def find_contact_id(
    pool: asyncpg.Pool, tenant_id: str, platform: str, handle: str
) -> str | None:
    """شناسهٔ مخاطب با handle خام (بدون قید رضایت — برای دستورهای ربات مثل
    /stop که باید قبل از هر گیتِ رضایتی پردازش شوند)."""
    handle_hash = security.lookup_hash(handle)
    async with pool.acquire() as conn:
        return await conn.fetchval(
            """
            SELECT id FROM customer_messenger_contacts
            WHERE tenant_id=$1 AND platform=$2 AND handle_hash=$3
            """,
            tenant_id,
            platform,
            handle_hash,
        )


# --------------------------------------------------------------------------- contacts


async def register_contact(
    pool: asyncpg.Pool,
    *,
    crm_identity_id: str,
    platform: Channel,
    handle: str,
    handle_type: str = "chat_id",
    source: str = "crm_import",
    verify: bool = False,
    tenant_id: str = SYSTEM_TENANT_ID,
) -> str:
    """ثبت/به‌روزرسانی شناسهٔ ارتباطی مشتری — idempotent بر اساس
    (tenant, platform, handle). هر مستأجر فضای handle مستقل خودش را دارد."""
    handle_hash = security.lookup_hash(handle)
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            INSERT INTO customer_messenger_contacts
                (crm_identity_id, platform, handle_type, handle_encrypted,
                 handle_hash, status, source, verified_at, tenant_id)
            VALUES ($1, $2, $3, $4, $5, $6, $7,
                    CASE WHEN $6 = 'VERIFIED' THEN now() END, $8)
            ON CONFLICT (tenant_id, platform, handle_hash) DO UPDATE
                SET crm_identity_id = COALESCE(
                        NULLIF(customer_messenger_contacts.crm_identity_id, ''),
                        EXCLUDED.crm_identity_id
                    ),
                    status = CASE WHEN customer_messenger_contacts.status = 'BLOCKED'
                                  THEN customer_messenger_contacts.status
                                  ELSE EXCLUDED.status END,
                    verified_at = COALESCE(customer_messenger_contacts.verified_at,
                                           EXCLUDED.verified_at),
                    updated_at = now()
            RETURNING id
            """,
            crm_identity_id,
            platform.value,
            handle_type,
            security.encrypt(handle),
            handle_hash,
            "VERIFIED" if verify else "PENDING",
            source,
            tenant_id,
        )
        return row["id"]


async def seen_inbound_update(
    pool: asyncpg.Pool, tenant_id: str, platform: str, update_id: str
) -> bool:
    """⭐ دفع تحویل تکراری وب‌هوک — اتمیک با ON CONFLICT.

    تلگرام/بله در صورت تأخیر پاسخ 200، همان Update را تا ~۳ بار دوباره
    تحویل می‌دهند. این تابع اولین تحویل را INSERT می‌کند (و True برمی‌گرداند =
    «جدید، پردازش کن»)؛ تحویل‌های بعدی به UNIQUE(tenant_id, platform, update_id)
    می‌خورند و False برمی‌گردانند (=«تکراری، رد کن»). ``False`` یعنی «دیده‌شده».

    بازگشت:
      * True  → این update_id را قبلاً ندیده‌ایم → پردازش کن.
      * False → قبلاً ثبت شده → رد کن (200 فوری، بدون ساید‌افکت).
    """
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            INSERT INTO inbound_update_log (tenant_id, platform, update_id)
            VALUES ($1, $2, $3)
            ON CONFLICT (tenant_id, platform, update_id) DO NOTHING
            RETURNING id
            """,
            tenant_id,
            platform,
            update_id,
        )
    return row is not None


async def record_consent(
    pool: asyncpg.Pool, contact_id: str, event: ConsentEventType, source: str | None = None
) -> None:
    """ثبت رخداد رضایت/لغو (append-only) و به‌روزرسانی وضعیت جاری.

    رخداد STARTED علاوه بر رضایت، ``started_at`` را هم ثبت می‌کند تا worker
    از این به بعد «لینک استارت ربات» را به پیام‌های این مخاطب الصاق نکند
    (رفع مشکل کلد-استارت).
    """
    async with pool.acquire() as conn, conn.transaction():
        await conn.execute(
            """
                INSERT INTO consent_events (contact_id, event_type, source)
                VALUES ($1, $2, $3)
                """,
            contact_id,
            event.value,
            source,
        )
        if event is ConsentEventType.REVOKED or event is ConsentEventType.BLOCKED:
            await conn.execute(
                "UPDATE customer_messenger_contacts "
                "SET consent_status='REVOKED', status='BLOCKED', updated_at=now() "
                "WHERE id=$1",
                contact_id,
            )
        else:
            await conn.execute(
                "UPDATE customer_messenger_contacts "
                "SET consent_status='GRANTED', updated_at=now()"
                + (", started_at=now()" if event is ConsentEventType.STARTED else "")
                + " WHERE id=$1",
                contact_id,
            )


# --------------------------------------------------------------------------- requests


async def create_send_request(
    pool: asyncpg.Pool,
    *,
    idempotency_key: str,
    crm_identity_id: str,
    message_text: str,
    files: Sequence[FileIn],
    targets: Sequence[TargetIn],
    created_by: str,
    crm_opportunity_id: str | None = None,
    queue_now: bool = True,
    tenant_id: str = SYSTEM_TENANT_ID,
) -> tuple[str, bool]:
    """ایجاد درخواست + آیتم‌های صف در یک تراکنش.

    اگر ``files`` خالی باشد و ``message_text`` داشته باشیم، برای هر مقصد یک
    آیتم متنی (kind='text') ساخته می‌شود — پیامِ «فقط متن» (مثلاً دعوت به
    استارت ربات در کمپین‌های بدون فایل).

    idempotent: اگر کلید تکراری باشد، شناسهٔ درخواست موجود برگردانده می‌شود
    و هیچ ردیف جدیدی ساخته نمی‌شود (FR-028 / AT-09).

    tenant_id: همهٔ ردیف‌ها (targets/items/CRM sync) به این مستأجر گره
    می‌خورند؛ برای جلوگیری از برخورد بین مستأجران، idempotency_key در دامنهٔ
    هر مستأجر یکتاست — حالا در DB هم (UNIQUE (tenant_id, idempotency_key)،
    migration 012) و در همین تابع (SELECT تکراری با فیلتر tenant) مکانیکی است.
    """
    async with pool.acquire() as conn, conn.transaction():
        inserted = await conn.fetchrow(
            """
                INSERT INTO send_requests
                    (idempotency_key, crm_identity_id, crm_opportunity_id,
                     message_text, created_by, status, tenant_id)
                VALUES ($1, $2, $3, $4, $5, $6, $7)
                ON CONFLICT (tenant_id, idempotency_key) DO NOTHING
                RETURNING id
                """,
            idempotency_key,
            crm_identity_id,
            crm_opportunity_id,
            message_text,
            created_by,
            "QUEUED" if queue_now else "DRAFT",
            tenant_id,
        )
        if inserted is None:  # تکراری → درخواست موجود را برگردان
            existing = await conn.fetchrow(
                "SELECT id FROM send_requests WHERE idempotency_key=$1 AND tenant_id=$2",
                idempotency_key,
                tenant_id,
            )
            return existing["id"], False

        request_id: str = inserted["id"]

        # کمپین فقط-متن: بدون فایل، یک آیتم متنی synthesized می‌شود.
        if not files:
            files = [
                FileIn(
                    document_version_id=f"text:{uuid.uuid4().hex}",
                    storage_key="",
                    file_name="",
                    size_bytes=0,
                )
            ]

        # اعتبارسنجی مقصدها: مالکیت مستأجر + هویت + verified + رضایت فعال
        # (FR-021) — مقصد متعلق به مستأجر دیگر از دید این مستأجر «یافت‌نشده»
        # است تا شناسه‌های بین مستأجران قابل شمارش/نشتی نباشند.
        # ⭐ بهینه‌سازی (N+1 → ۱): به‌جای T فراخوانیِ fetchrow به‌ازای هر مقصد،
        # همهٔ مخاطبینِ هدف را در یک کوئری با ANY($1::uuid[]) می‌آوریم و در
        # Python اعتبارسنجی می‌کنیم. کمپین ۱۰۰تارگتی: ۱۰۰ کوئری → ۱.
        contact_ids = [t.contact_id for t in targets]
        if contact_ids:
            rows = await conn.fetch(
                """
                SELECT id, platform, status, consent_status
                FROM customer_messenger_contacts
                WHERE id = ANY($1::uuid[]) AND tenant_id = $2
                """,
                contact_ids,
                tenant_id,
            )
            contacts_by_id = {str(r["id"]): r for r in rows}
        else:
            contacts_by_id = {}
        for target in targets:
            contact = contacts_by_id.get(str(target.contact_id))
            if contact is None:
                raise InvalidTargetError(target.contact_id, "مقصد یافت نشد.")
            if contact["platform"] != target.platform.value:
                raise InvalidTargetError(target.contact_id, "پلتفرم مقصد هم‌خوان نیست.")
            if contact["status"] != "VERIFIED":
                raise InvalidTargetError(target.contact_id, "مقصد هنوز verify نشده است.")
            if contact["consent_status"] != "GRANTED":
                raise InvalidTargetError(
                    target.contact_id, "رضایت ارتباطی معتبر نیست (Start/اجازه)."
                )

        for seq, file in enumerate(files, start=1):
            await conn.execute(
                """
                    INSERT INTO send_request_items
                        (request_id, document_version_id, storage_key,
                         file_name, size_bytes, seq)
                    VALUES ($1, $2, $3, $4, $5, $6)
                    """,
                request_id,
                file.document_version_id,
                file.storage_key,
                file.file_name,
                file.size_bytes,
                seq,
            )

        for target in targets:
            target_row = await conn.fetchrow(
                """
                    INSERT INTO send_request_targets
                        (request_id, contact_id, platform, tenant_id)
                    VALUES ($1, $2, $3, $4)
                    ON CONFLICT (request_id, contact_id) DO UPDATE SET platform=$3
                    RETURNING id
                    """,
                request_id,
                target.contact_id,
                target.platform.value,
                tenant_id,
            )
            target_id = target_row["id"]

            for seq, file in enumerate(files, start=1):
                # متن پیام روی اولین فایل می‌نشیند؛ فایل‌های بعدی عنوان بخش دارند.
                ref = new_ref_code()
                caption = (
                    f"{message_text}\n(کد پیگیری: {ref})"
                    if seq == 1
                    else f"بخش {seq} از {len(files)} — {file.file_name}\n(کد پیگیری: {ref})"
                )
                # ⭐ کنترل اعتبار پیامک (آپدیت سنگین سوم): متن فارسی ۶۷
                # کاراکتر/پارت است؛ متن بلند بی‌سقف تا ۱۴ برابر کسر اعتبار
                # می‌شد. کپشن مقصدهای smsir به سقف پارتِ پیکربندی کوتاه
                # می‌شود — کد پیگیری (خط آخر) هرگز حذف نمی‌شود. کانال‌های
                # بله/سفیر سقف ندارند (هیچ کسر پارتی‌ای ندارند).
                if target.platform is Channel.SMSIR:
                    caption = fit_sms_caption(
                        caption, max_parts=smsir_defaults().max_parts
                    )
                # آیتم بدون storage_key = پیام متنی synthesized (کمپین فقط-متن)
                item_kind = "text" if not file.storage_key else "document"
                await conn.execute(
                    """
                        INSERT INTO send_target_items
                            (request_id, target_id, request_item_id, platform, kind,
                             caption, file_name, storage_key, size_bytes, ref_code,
                             status, tenant_id)
                        SELECT $1, $2, i.id, $3, $12, $4, $5, $6, $7, $8,
                               $9, $10
                        FROM send_request_items i
                        WHERE i.request_id = $1 AND i.document_version_id = $11
                        ON CONFLICT (target_id, request_item_id) DO NOTHING
                        """,
                    request_id,
                    target_id,
                    target.platform.value,
                    caption,
                    file.file_name,
                    file.storage_key,
                    file.size_bytes,
                    ref,
                    ItemStatus.PENDING.value,
                    tenant_id,
                    file.document_version_id,
                    item_kind,
                )
        return request_id, True


async def confirm_send_request(pool: asyncpg.Pool, request_id: str) -> None:
    """تأیید صریح کارشناس → آمادهٔ صف (FR-026)."""
    async with pool.acquire() as conn:
        await conn.execute(
            "UPDATE send_requests SET status='QUEUED', updated_at=now() "
            "WHERE id=$1 AND status='DRAFT'",
            request_id,
        )


# ------------------------------------------------------------------------------ claim


async def claim_due_items(
    pool: asyncpg.Pool, channels: Sequence[Channel], worker_id: str, limit: int
) -> list[asyncpg.Record]:
    """برداشت اتمی آیتم‌های سررسیدشده برای یک worker.

    * ``FOR UPDATE OF s SKIP LOCKED`` → دو worker هرگز یک آیتم را نمی‌گیرند.
    * بررسی «رضایت» در لحظهٔ claim تکرار می‌شود؛ اگر مشتری بین ثبت درخواست و
      ارسال، رضایت خود را لغو کرده باشد، آیتم هرگز claim نمی‌شود و بعداً
      توسط reaper به CANCELLED تبدیل می‌شود.
    """
    platforms = [ch.value for ch in channels]
    async with pool.acquire() as conn:
        return list(
            await conn.fetch(
                """
                WITH due AS (
                    SELECT s.id
                    FROM send_target_items s
                    JOIN send_request_targets t ON t.id = s.target_id
                    JOIN customer_messenger_contacts c ON c.id = t.contact_id
                    WHERE s.status = 'PENDING'
                      AND s.next_attempt_at <= now()
                      AND s.platform = ANY($1::text[])
                      AND c.status = 'VERIFIED'
                      AND c.consent_status = 'GRANTED'
                    ORDER BY s.next_attempt_at, s.id
                    LIMIT $3
                    FOR UPDATE OF s SKIP LOCKED
                )
                UPDATE send_target_items sti
                SET status = 'SENDING',
                    claimed_at = now(),
                    claimed_by = $2,
                    attempt_count = sti.attempt_count + 1,
                    updated_at = now()
                FROM send_request_targets t, customer_messenger_contacts c, due
                WHERE sti.id = due.id
                  AND t.id = sti.target_id
                  AND c.id = t.contact_id
                RETURNING sti.id, sti.request_id, sti.target_id, sti.platform,
                          sti.kind, sti.caption, sti.file_name, sti.storage_key,
                          sti.size_bytes, sti.ref_code, sti.attempt_count,
                          sti.tenant_id, c.handle_encrypted,
                          c.id AS contact_id,
                          c.started_at AS contact_started_at,
                          NOT EXISTS (
                              SELECT 1 FROM send_target_items x
                              WHERE x.target_id = sti.target_id AND x.id < sti.id
                          ) AS is_first_item
                """,
                platforms,
                worker_id,
                limit,
            )
        )


async def renew_lease(
    pool: asyncpg.Pool, sti_id: str, worker_id: str
) -> bool:
    """تمدید ``claimed_at`` برای یک ردیف SENDING در حال پردازش (heartbeat).

    ⭐ رفع race reaper↔worker: ``claim_due_items`` یک‌بار ``claimed_at=now()`` را
    ست می‌کند و دیگر هرگز. اگر فراخوانی آداپتور (آپلود فایل بزرگ/قفل pacing/
    FloodWait) طولانی‌تر از ``lease_s`` شود، reaper ردیف زنده را به UNKNOWN
    می‌برد و ردیف CRM sync stale می‌سازد. worker هنگام فراخوانی آداپتور هر
    ``lease_s/3`` این تابع را صدا می‌زند تا lease تمدید شود.

    فقط در صورتی تمدید می‌شود که ردیف هنوز ``SENDING`` و متعلق به همین worker
    (``claimed_by``) باشد؛ اگر reaper یا finalize پیش‌تر وضعیت را عوض کرده‌اند،
    heartbeat بی‌اثر می‌شود (False) و worker نتیجهٔ race را احترام می‌گذارد.
    """
    async with pool.acquire() as conn:
        result = await conn.execute(
            """
            UPDATE send_target_items
            SET claimed_at = now()
            WHERE id = $1 AND status = 'SENDING' AND claimed_by = $2
            """,
            sti_id,
            worker_id,
        )
    return result.endswith(" 1")


async def consent_active(pool: asyncpg.Pool, contact_id: str) -> bool:
    """بررسی زندهٔ رضایت در لحظهٔ ارسال.

    claim_due_items رضایت را در زمان برداشت چک می‌کند، ولی بین claim و فراخوانی
    واقعی API فاصله می‌افتد (pacing/قفل کانال). اگر مشتری در این پنجره رضایت خود
    را لغو کرده باشد، worker نباید پیام بفرستد (compliance/opt-out). این یک
    پرس‌وجوی سبک است که worker پیش از فراخوانی آداپتور انجام می‌دهد.
    """
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT status, consent_status FROM customer_messenger_contacts "
            "WHERE id=$1",
            contact_id,
        )
    if row is None:
        return False
    return row["status"] == "VERIFIED" and row["consent_status"] == "GRANTED"


# ------------------------------------------------------------------------ transitions


async def record_attempt(
    pool: asyncpg.Pool,
    *,
    sti_id: str,
    attempt_no: int,
    channel: str,
    outcome: str,
    error_class: str | None,
    error_code: str | None,
    retry_after_s: int | None,
    latency_ms: int,
    started_at: datetime,
    detail: dict[str, Any] | None = None,
) -> None:
    """ثبت append-only هر فراخوانی API (FR-033)."""
    async with pool.acquire() as conn:
        await conn.execute(
            """
            INSERT INTO delivery_attempts
                (sti_id, attempt_no, channel, outcome, error_class, error_code,
                 retry_after_s, latency_ms, detail, started_at, finished_at)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9::jsonb, $10, now())
            """,
            sti_id,
            attempt_no,
            channel,
            outcome,
            error_class,
            error_code,
            retry_after_s,
            latency_ms,
            json.dumps(detail or {}, ensure_ascii=False),
            started_at,
        )


async def schedule_retry(
    pool: asyncpg.Pool, sti_id: str, *, code: str, delay_s: float, retry_after_s: int | None
) -> None:
    async with pool.acquire() as conn:
        await conn.execute(
            """
            UPDATE send_target_items
            SET status = 'PENDING',
                next_attempt_at = now() + ($2 || ' seconds')::interval,
                claimed_at = NULL, claimed_by = NULL,
                last_error_class = 'transient', last_error_code = $3,
                last_retry_after_s = $4, updated_at = now()
            WHERE id = $1
            """,
            sti_id,
            round(delay_s, 3),
            code,
            retry_after_s,
        )


async def finalize_item(
    pool: asyncpg.Pool,
    sti_id: str,
    *,
    status: ItemStatus,
    external_message_id: str | None,
    error_class: str | None,
    error_code: str | None,
    sync_channels: frozenset[str] = DEFAULT_SYNC_CHANNELS,
) -> None:
    """نهایی‌سازی آیتم (ACCEPTED/FAILED/UNKNOWN) و به‌روزرسانی وضعیت مقصد/درخواست.

    ⭐ سینک «سابقهٔ بله» در پروندهٔ مشتری پیام‌گستر: پایانِ مقصد (همهٔ آیتم‌های
    آن پایانی) یک ردیف در ``crm_activity_sync`` درج می‌کند (فقط خانوادهٔ بله،
    فقط COMPLETED/UNKNOWN) تا CrmSyncWorker آن را در پروندهٔ مشتری ثبت کند.

    ⭐ مالکیت و سلسله‌مراتب تصمیم: به‌روزرسانی فقط وقتی ردیف هنوز ``SENDING``
    باشد یا reaper آن را به ``UNKNOWN`` (worker_lost) برده باشد اعمال می‌شود.
    بدین‌ترتیب:
      * worker کند ولی موفق → ``UNKNOWN→ACCEPTED`` بازنویسی می‌شود (حقیقت worker
        برنده است) و وضعیت target/request به‌روز می‌شود؛
      * ``CANCELLED`` (لغو رضایت) هرگز بازنویسی نمی‌شود (تطابق compliance)؛
      * تصمیم قطعی قبلی (``ACCEPTED``/``FAILED``) هم بازنویسی نمی‌شود.
    اگر ردیف در وضعیت غیرقابل‌بازنویسی باشد، ``target_id`` برابر None می‌شود و
    به‌روزرسانی مقصد/درخواست رد می‌گردد.
    """
    async with pool.acquire() as conn, conn.transaction():
        # RETURNING target_id ذخیره می‌کند یک SELECT جداگانه (M7).
        target_id = await conn.fetchval(
            """
            UPDATE send_target_items
            SET status = $2,
                external_message_id = COALESCE($3, external_message_id),
                sent_at = CASE WHEN $2 = 'ACCEPTED' THEN now() ELSE sent_at END,
                finalized_at = now(),
                claimed_at = NULL, claimed_by = NULL,
                last_error_class = $4,
                last_error_code = $5,
                updated_at = now()
            WHERE id = $1 AND status IN ('SENDING', 'UNKNOWN')
            RETURNING target_id
            """,
            sti_id,
            status.value,
            external_message_id,
            error_class,
            error_code,
        )
        if target_id is not None:
            await _maybe_create_crm_sync(conn, target_id, sync_channels=sync_channels)


async def _maybe_create_crm_sync(
    conn: asyncpg.Connection,
    target_id: str,
    *,
    sync_channels: frozenset[str] = DEFAULT_SYNC_CHANNELS,
) -> None:
    """پایانِ مقصد → به‌روزرسانی وضعیت + درج «سابقهٔ بله» در صف CRM.

    ⭐ سینک «سابقهٔ بله» در پروندهٔ مشتری پیام‌گستر (خواستهٔ کاربر: انتقال
    سوابق/ایجاد سابقه — فقط و فقط بله): وقتی همهٔ فایل‌های مقصد پایانی شدند و
    نتیجه COMPLETED/UNKNOWN است، یک ردیف در ``crm_activity_sync`` درج می‌شود
    (کلید ``target:{target_id}``؛ تکرار با ON CONFLICT دفع می‌شود). CrmSyncWorker
    آن را به‌صورت BusinessNote در پروندهٔ مشتری ثبت می‌کند. FAILED سابقه
    نمی‌گیرد (پیام نرفته؛ سابقهٔ کاذب در پرونده نمی‌خواهیم).

    گاردِ کانال: فقط خانوادهٔ بله و فقط عضوهای ``sync_channels`` (پیش‌فرض
    ``bale``). ``sync_channels`` از پیکربندی (settings.crm.sync_channels)
    توسط worker می‌آید؛ reaper با پیش‌فرض کار می‌کند.

    ⭐ مالکیت و سلسله‌مراتب تصمیم (در finalize_item اعمال می‌شود): به‌روزرسانی
    فقط وقتی ردیف هنوز ``SENDING`` باشد یا reaper آن را به ``UNKNOWN``
    (worker_lost) برده باشد اعمال می‌شود.
    """
    # ⭐ رفع باگ race: دو آیتم هم‌مقصد که هم‌زمان finalize می‌شوند، هرکدام در
    # تراکنش خودش has_open را چک می‌کند؛ زیر Read Committed، تراکنشِ A هنوز
    # آیتم B را SENDING (uncommitted در txB) می‌بیند و برعکس → هر دو skip
    # می‌کردند و صف CRM هرگز ساخته نمی‌شد و target در PROCESSING می‌ماند.
    # قفل روی ردیف target، finalizeهای هم‌مقصد را سریال می‌کند؛ دومی بعد از
    # commit اولی، has_open را با وضعیت به‌روز‌شده می‌بیند.
    await conn.execute(
        "SELECT id FROM send_request_targets WHERE id=$1 FOR UPDATE", target_id
    )
    # EXISTS به‌جای count(*) — در اولین تطابق short-circuit می‌کند (M8).
    has_open = await conn.fetchval(
        "SELECT EXISTS (SELECT 1 FROM send_target_items "
        "WHERE target_id=$1 AND status IN ('PENDING','SENDING'))",
        target_id,
    )
    if has_open:
        return

    info = await conn.fetchrow(
        """
        SELECT t.id AS target_id, t.platform, t.caption, t.kind,
               t.created_at AS target_created_at,
               r.id AS request_id,
               r.idempotency_key, r.crm_identity_id AS request_identity,
               c.crm_identity_id AS contact_identity,
               r.crm_opportunity_id, r.message_text, r.created_by, r.tenant_id
        FROM send_request_targets t
        JOIN send_requests r ON r.id = t.request_id
        JOIN customer_messenger_contacts c ON c.id = t.contact_id
        WHERE t.id = $1
        """,
        target_id,
    )
    items = await conn.fetch(
        """
        SELECT file_name, ref_code, status, external_message_id, size_bytes
        FROM send_target_items WHERE target_id=$1 ORDER BY created_at, id
        """,
        target_id,
    )

    # ⭐ تصمیمِ status از روی آیتم‌ها — CANCELLEDها خارجند (رفع باگ: یک CANCELLED
    # کنار ACCEPTED نباید FAILED کند؛ مبنای dedup triple-billing). تابع خالص
    # ``decide_target_status`` قابل تستِ مستقیم است.
    target_status = decide_target_status([i["status"] for i in items])
    await conn.execute(
        "UPDATE send_request_targets SET status=$2 WHERE id=$1",
        target_id,
        target_status,
    )

    # ⭐ درج «سابقهٔ بله/پیامک» در صف CRM — فقط کانال‌های مجاز و فقط نتیجهٔ
    # قطعی/نامشخص (COMPLETED/UNKNOWN). FAILED سابقه نمی‌گیرد (پیام نرفته) و
    # CANCELLED هم (لغو رضایت/dedup — تاریخچهٔ کاذب ممنوع).
    #
    # ⭐ استثنای reconcile (آپدیت سنگین دوم): برای کانال‌هایی که وضعیت واقعی
    # تحویلشان قابل استعلام است (smsir)، «UNKNOWN» فوراً سابقه نمی‌گیرد —
    # چون سابقهٔ UNKNOWN در پروندهٔ مشتری می‌نشست و هیچ هرگز اصلاح نمی‌شد.
    # reconcile نتایج UNKNOWN را با گزارش تحویل رسمی به ACCEPTED/FAILED
    # می‌رساند → finalize دوباره این تابع را صدا می‌زند و سابقهٔ «درست» ساخته
    # می‌شود. کانال‌های بله/سفیر API وضعیت ندارند → سابقهٔ UNKNOWN با هشدار
    # (رفتار قبلی).
    if (
        info["platform"] in sync_channels
        and target_status in ("COMPLETED", "UNKNOWN")
        and not (
            target_status == "UNKNOWN"
            and info["platform"] in RECONCILED_SYNC_CHANNELS
        )
    ):
        identity = info["contact_identity"] or info["request_identity"]
        if identity:
            await enqueue_crm_sync_row(
                conn,
                tenant_id=str(info["tenant_id"]),
                idempotency_key=f"target:{target_id}",
                crm_identity_id=str(identity),
                payload=crm_activity_payload(
                    platform=info["platform"],
                    result=target_status,
                    # caption متنِ نهاییِ ارسالی (شامل کد پیگیری) است —
                    # خواناترین محتوا برای پرونده؛ fallback متن خام درخواست.
                    message_text=info["caption"] or info["message_text"] or "",
                    created_by=info["created_by"],
                    crm_opportunity_id=info["crm_opportunity_id"],
                    items=items,
                ),
                target_id=str(target_id),
            )

    # وضعیت کل درخواست
    all_targets = await conn.fetch(
        "SELECT status FROM send_request_targets WHERE request_id=$1",
        info["request_id"],
    )
    statuses = [t["status"] for t in all_targets]
    if all(s == "COMPLETED" for s in statuses):
        request_status = RequestStatus.COMPLETED.value
    elif all(s == "CANCELLED" for s in statuses):
        # همهٔ مقاصد لغو شده‌اند (مثلاً رضایت همه لغو شده) → CANCELLED، نه FAILED.
        request_status = RequestStatus.CANCELLED.value
    elif any(s == "COMPLETED" for s in statuses):
        request_status = RequestStatus.PARTIAL.value
    elif any(s == "UNKNOWN" for s in statuses) or any(
            s in ("PENDING", "PROCESSING") for s in statuses):
        request_status = RequestStatus.PROCESSING.value
    else:
        request_status = RequestStatus.FAILED.value
    await conn.execute(
        "UPDATE send_requests SET status=$2, updated_at=now() WHERE id=$1",
        info["request_id"],
        request_status,
    )


# ------------------------------------------------------------------------------ reaper


async def requeue_stuck_items(
    pool: asyncpg.Pool, lease_s: int, *, batch_limit: int = 200,
) -> int:
    """آیتم‌های SENDING که Worker آن‌ها در زمان lease پاسخ نداده → UNKNOWN.

    چون نمی‌دانیم درخواست به API رسیده یا نه، محافظه‌کارانه UNKNOWN
    ثبت می‌شود (نه PENDING) تا ارسال مجدد خودکار رخ ندهد (FR-032).

    ⭐ سینک «سابقهٔ بله»: پایانِ مقصدِ UNKNOWN (داخل ``_maybe_create_crm_sync``)
    یک ردیف سابقه در صف CRM می‌سازد (فقط خانوادهٔ بله) — سابقه با هشدار
    «نامشخص» در پرونده می‌نشیند. اگر worker کند در نهایت نتیجهٔ واقعی را
    گزارش دهد، finalize ردیف UNKNOWN را به نتیجهٔ قطعی بازنویسی و وضعیت را
    نهایی می‌کند.

    ⭐ ``batch_limit``: هر sweep تنها این تعداد ردیف را در یک تراکنش می‌بندد تا
    در انبوهی از ردیف‌های گیر‌کرده (مثلاً بعد از قطعی طولانی worker) یک تراکنش
    غول‌پیکر قفل‌های claim را نگه ندارد؛ باقی‌مانده در tick بعدی reaper گرفته
    می‌شود.
    """
    async with pool.acquire() as conn, conn.transaction():
        stuck = await conn.fetch(
            """
                UPDATE send_target_items
                SET status='UNKNOWN', finalized_at=now(),
                    last_error_class='unknown', last_error_code='worker_lost',
                    claimed_at=NULL, claimed_by=NULL, updated_at=now()
                WHERE id IN (
                    SELECT id FROM send_target_items
                    WHERE status='SENDING'
                      AND claimed_at < now() - ($1||' seconds')::interval
                    LIMIT $2
                )
                RETURNING id, target_id
                """,
            lease_s,
            int(batch_limit),
        )
        for row in stuck:
            await _maybe_create_crm_sync(conn, row["target_id"])
        return len(stuck)


async def cancel_items_for_revoked_contacts(
    pool: asyncpg.Pool, *, batch_limit: int = 500
) -> int:
    """سپردن آیتم‌های PENDING مشتریانی که رضایتشان لغو شده → CANCELLED.

    پس از CANCELLED، اگر مقصد دیگر آیتمِ باز نداشته باشد، وضعیت target/request
    به‌روز می‌شود تا درخواست به وضعیت پایانی برسد. ⭐ سابقهٔ CRM: مقصدِ
    همه-CANCELLED هرگز ردیف سابقه نمی‌گیرد (گیت COMPLETED/UNKNOWN در
    ``_maybe_create_crm_sync``) — لغو رضایت تاریخچهٔ کاذب در پرونده نمی‌سازد.
    """
    async with pool.acquire() as conn, conn.transaction():
        # ⭐ رفع باگ: نسخهٔ قبلی UPDATE بدون LIMIT بود — لغو رضایت یک مخاطب با
        # هزاران آیتم PENDING، یک تراکنش غول‌پیکر با قفل‌های زیاد می‌ساخت (همان
        # lock-bloat که requeue_stuck_items با LIMIT 200 از آن پرهیز کرد). حالا
        # با CTE محدود می‌شود و فراخوانی تا تخلیهٔ کامل تکرار می‌شود.
        affected = await conn.fetch(
            """
            WITH candidates AS (
                SELECT sti.id, sti.target_id
                FROM send_target_items sti
                JOIN send_request_targets t ON t.id = sti.target_id
                JOIN customer_messenger_contacts c ON c.id = t.contact_id
                WHERE sti.status = 'PENDING'
                  AND (c.consent_status IS DISTINCT FROM 'GRANTED'
                    OR c.status IS DISTINCT FROM 'VERIFIED')
                LIMIT $1
            )
            UPDATE send_target_items sti
            SET status='CANCELLED', finalized_at=now(),
                last_error_class='permanent', last_error_code='consent_revoked',
                updated_at=now()
            FROM candidates
            WHERE sti.id = candidates.id
            RETURNING sti.target_id
            """,
            int(batch_limit),
        )
        seen: set[str] = set()
        for row in affected:
            tid = str(row["target_id"])
            if tid not in seen:
                seen.add(tid)
                await _maybe_create_crm_sync(conn, tid)
        return len(affected)


async def prune_inbound_update_log(
    pool: asyncpg.Pool, *, days: int = 7, batch_limit: int = 5000
) -> int:
    """هرود دوره‌ای ``inbound_update_log`` (جدول dedup وب‌هوک).

    migration 007 retentionِ ۷ روز را توصیه کرده ولی فقط «اگر pg_cron باشد».
    بدون آن، این جدول — که روی هر POST وب‌هوک یک ردیف می‌گیرد — بی‌نهایت رشد
    می‌کند (پررشدترین جدول روی یک باتِ پرترافیک). این تابع با LIMIT بسته‌بندی
    شده از reaper صدا زده می‌شود تا بدون lock-bloat پاک شود.
    """
    async with pool.acquire() as conn:
        result = await conn.execute(
            """
            DELETE FROM inbound_update_log
            WHERE id IN (
                SELECT id FROM inbound_update_log
                WHERE received_at < now() - ($1 || ' days')::interval
                LIMIT $2
            )
            """,
            days, batch_limit,
        )
        return int(result.split()[-1])


# ------------------------------------------------------------------------------ reads


async def get_request_view(
    pool: asyncpg.Pool, request_id: str, *, tenant_id: str | None = None
) -> dict[str, Any] | None:
    """نمای تجمعی برای API (نمونهٔ ۱۱.۲ سند).

    ⭐ ``tenant_id`` (اختیاری ولی توصیه‌شده): فیلتر دفاع‌در-عمق — حتی اگر caller
    فقط شناسهٔ خودش را پاس دهد، یک caller آینده با شناسهٔ نامطمئن نمی‌تواند
    وضعیت درخواست مستأجر دیگر را بخواند.
    """
    async with pool.acquire() as conn:
        if tenant_id is not None:
            request = await conn.fetchrow(
                "SELECT id, status, created_at FROM send_requests WHERE id=$1 AND tenant_id=$2",
                request_id,
                tenant_id,
            )
        else:
            request = await conn.fetchrow(
                "SELECT id, status, created_at FROM send_requests WHERE id=$1", request_id
            )
        if request is None:
            return None
        targets = await conn.fetch(
            """
            SELECT t.id, t.platform, t.status,
                   (SELECT count(*) FROM send_target_items i
                     WHERE i.target_id = t.id AND i.status IN ('PENDING','SENDING')
                   ) AS open_items
            FROM send_request_targets t WHERE t.request_id=$1 ORDER BY t.created_at
            """,
            request_id,
        )
        return {
            "request_id": str(request["id"]),
            "status": request["status"],
            "created_at": request["created_at"].isoformat(),
            "targets": [
                {
                    "platform": t["platform"],
                    "status": t["status"],
                    "open_items": t["open_items"],
                }
                for t in targets
            ],
        }
