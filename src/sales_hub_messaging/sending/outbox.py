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
from datetime import UTC, datetime
from typing import Any

import asyncpg

from sales_hub_messaging import security
from sales_hub_messaging.domain.enums import (
    Channel,
    ConsentEventType,
    ItemStatus,
    RequestStatus,
)
from sales_hub_messaging.tenancy.store import SYSTEM_TENANT_ID

logger = logging.getLogger(__name__)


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
    می‌خورند؛ برای جلوگیری از برخورد بین مستأجران، idempotency_key باید در
    دامنهٔ هر مستأجر یکتا باشد (کلید را با شناسهٔ مستأگر پیشوند کنید).
    """
    async with pool.acquire() as conn, conn.transaction():
        inserted = await conn.fetchrow(
            """
                INSERT INTO send_requests
                    (idempotency_key, crm_identity_id, crm_opportunity_id,
                     message_text, created_by, status, tenant_id)
                VALUES ($1, $2, $3, $4, $5, $6, $7)
                ON CONFLICT (idempotency_key) DO NOTHING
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
                "SELECT id FROM send_requests WHERE idempotency_key=$1",
                idempotency_key,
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
        # است تا شناسه‌های بین مستأجران قابل شمارش/نشت نباشند.
        for target in targets:
            contact = await conn.fetchrow(
                """
                    SELECT platform, status, consent_status
                    FROM customer_messenger_contacts
                    WHERE id = $1 AND tenant_id = $2
                    """,
                target.contact_id,
                tenant_id,
            )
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
    write_back_enabled: bool = True,
) -> None:
    """نهایی‌سازی آیتم (ACCEPTED/FAILED/UNKNOWN) و در صورت بسته‌شدن مقصد،
    ساخت ردیف «همگام‌سازی CRM» — دقیقاً یک‌بار برای هر مقصد (UNIQUE target_id).

    ``write_back_enabled``: وقتی False باشد (پیش‌فرض پروژه: READ-ONLY از
    پیام‌گستر)، وضعیت مقصد/درخواست همچنان به‌روز می‌شود ولی ردیفی در
    ``crm_activity_sync`` درج نمی‌شود — یعنی هیچ یادداشتی در پیام‌گستر ثبت
    نمی‌شود. صف CRM خالی می‌ماند و CrmSyncWorker در حالت no-op می‌نشیند.

    ⭐ مالکیت و سلسله‌مراتب تصمیم: به‌روزرسانی فقط وقتی ردیف هنوز ``SENDING``
    باشد یا reaper آن را به ``UNKNOWN`` (worker_lost) برده باشد اعمال می‌شود.
    بدین‌ترتیب:
      * worker کند ولی موفق → ``UNKNOWN→ACCEPTED`` بازنویسی می‌شود (حقیقت worker
        برنده است) و ردیف CRM sync با نتیجهٔ صحیح ساخته/به‌روز می‌شود؛
      * ``CANCELLED`` (لغو رضایت) هرگز بازنویسی نمی‌شود (تطابق compliance)؛
      * تصمیم قطعی قبلی (``ACCEPTED``/``FAILED``) هم بازنویسی نمی‌شود.
    اگر ردیف در وضعیت غیرقابل‌بازنویسی باشد، ``target_id`` برابر None می‌شود و
    ساخت ردیف CRM sync رد می‌گردد.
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
            await _maybe_create_crm_sync(
                conn, target_id, write_back_enabled=write_back_enabled
            )


async def _maybe_create_crm_sync(
    conn: asyncpg.Connection,
    target_id: str,
    *,
    write_back_enabled: bool = True,
    terminal: bool = True,
) -> None:
    """اگر همهٔ فایل‌های مقصد به وضعیت پایانی رسیده باشند، صف CRM ساخته می‌شود.

    ⚠️ قاعدهٔ طلایی (FR-036): این ردیف «نتیجهٔ ارسال» را ثبت می‌کند؛ اگر ثبت
    در پیام‌گستر خطا بدهد، فقط همین صف retry می‌شود و پیام مجدداً ارسال نمی‌شود.

    ⭐ READ-ONLY: وقتی ``write_back_enabled=False`` است، بخش «درج در
    crm_activity_sync» کاملاً حذف می‌شود (ولی به‌روزرسانی وضعیت مقصد/درخواست
    همچنان انجام می‌شود تا درخواست به وضعیت پایانی COMPLETED/FAILED برسد).

    ⭐ ``terminal``: نتیجهٔ قطعی worker (ACCEPTED/FAILED/UNKNOWN از سمت API)
    qualifies برای ثبت سابقه در CRM است؛ ولی UNKNOWN ناشی از «worker_lost»
    (reaper) qualified نیست چون معنایش «نمی‌دانیم worker اصلاً تلاش کرد یا نه»
    است و نوشتن آن در پیام‌گستر گمراه‌کننده است. در آن حالت فقط وضعیت
    target/request به‌روز می‌شود و صف CRM ساخته نمی‌شود تا worker کند در نهایت
    با نتیجهٔ واقعی (via finalize) ردیف را بسازد.

    ⭐ ON CONFLICT DO UPDATE: اگر ردیفی از قبل موجود باشد (مثلاً reaper قدیمی
    ساخته یا finalize دوبار شده)، payload/identity به‌روز می‌شود و status به
    ``PENDING`` بازمی‌گردد تا CrmSyncWorker با جدیدترین نتیجه sync کند — رفع
    باگ stale UNKNOWN که با ``DO NOTHING`` برای همیشه می‌ماند.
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
        SELECT t.id AS target_id, t.platform, r.id AS request_id,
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
    # ⭐ هویتِ «همان مشتریِ مقصد» ملاک ثبت سابقه است — نه هویت درخواست.
    # در کمپین‌ها request.crm_identity_id فقط صاحب/سازندهٔ کمپین است؛ اگر همان
    # مقدار قدیمی روی همهٔ مقاصد اعمال می‌شد، سابقهٔ همهٔ مشتریان کمپین به
    # پروندهٔ یک نفر می‌رفت. fallback فقط وقتی است که مخاطب هویتی ندارد.
    crm_identity_id = (info["contact_identity"] or info["request_identity"] or "").strip()
    items = await conn.fetch(
        """
        SELECT file_name, ref_code, status, external_message_id, size_bytes
        FROM send_target_items WHERE target_id=$1 ORDER BY created_at, id
        """,
        target_id,
    )

    target_status = (
        "COMPLETED"
        if all(i["status"] == "ACCEPTED" for i in items)
        else ("UNKNOWN" if any(i["status"] == "UNKNOWN" for i in items) else "FAILED")
    )
    await conn.execute(
        "UPDATE send_request_targets SET status=$2 WHERE id=$1",
        target_id,
        target_status,
    )

    # وضعیت کل درخواست
    all_targets = await conn.fetch(
        "SELECT status FROM send_request_targets WHERE request_id=$1",
        info["request_id"],
    )
    statuses = [t["status"] for t in all_targets]
    if all(s == "COMPLETED" for s in statuses):
        request_status = RequestStatus.COMPLETED.value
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

    payload = {
        "event": "send_target_result",
        "generated_at": datetime.now(UTC).isoformat(),
        "tenant_id": str(info["tenant_id"]),
        "crm_identity_id": crm_identity_id,
        "crm_opportunity_id": info["crm_opportunity_id"],
        "platform": info["platform"],
        "message_text": info["message_text"],
        "created_by": info["created_by"],
        "request_idempotency_key": info["idempotency_key"],
        "result": target_status,
        "files": [
            {
                "name": i["file_name"],
                "ref_code": i["ref_code"],
                "status": i["status"],
                "external_message_id": i["external_message_id"],
                "size_bytes": i["size_bytes"],
            }
            for i in items
        ],
    }
    # ⚠️ target_id از fetchval به‌صورت uuid.UUID می‌آید (asyncpg)؛ str() لازم است
    # — باگ تاریخی: اسلایس مستقیم UUID با TypeError کل تراکنش finalize را
    # برمی‌گرداند و آیتم در SENDING می‌ماند (reaper آن را UNKNOWN می‌کند).
    if not write_back_enabled or not terminal:
        # ⭐ READ-ONLY (write_back_enabled=False) یا نتیجهٔ غیرقطعی (terminal=False،
        # یعنی UNKNOWN ناشی از worker_lost): هیچ یادداشتی در پیام‌گستر ثبت
        # نمی‌شود؛ صف CRM خالی می‌ماند. وضعیت مقصد/درخواست بالا به‌روز شده و کافی
        # است. در حالت worker_lost، worker کند در نهایت با finalize واقعی ردیف
        # CRM sync را می‌سازد.
        logger.info(
            "crm sync row skipped — write_back=%s terminal=%s target=%s",
            write_back_enabled, terminal, target_id,
        )
        return
    marker = f"SH:{str(target_id)[:8]}"
    await conn.execute(
        """
        INSERT INTO crm_activity_sync
            (target_id, idempotency_key, crm_identity_id, payload, tenant_id)
        VALUES ($1, $2, $3, $4::jsonb, $5)
        ON CONFLICT (target_id) DO UPDATE SET
            idempotency_key = EXCLUDED.idempotency_key,
            crm_identity_id = EXCLUDED.crm_identity_id,
            payload = EXCLUDED.payload,
            status = 'PENDING',
            updated_at = now()
        """,
        target_id,
        f"target:{target_id}",
        crm_identity_id,
        json.dumps({"marker": marker, **payload}, ensure_ascii=False),
        info["tenant_id"],
    )


# ------------------------------------------------------------------------------ reaper


async def requeue_stuck_items(
    pool: asyncpg.Pool, lease_s: int, *, write_back_enabled: bool = True,
    batch_limit: int = 200,
) -> int:
    """آیتم‌های SENDING که Worker آن‌ها در زمان lease پاسخ نداده → UNKNOWN.

    چون نمی‌دانیم درخواست به API رسیده یا نه، محافظه‌کارانه UNKNOWN
    ثبت می‌شود (نه PENDING) تا ارسال مجدد خودکار رخ ندهد (FR-032).

    ⭐ ردیف CRM sync برای UNKNOWN ساخته نمی‌شود (``terminal=False``): نتیجهٔ
    «worker_lost» قطعی نیست و نوشتن آن در پیام‌گستر گمراه‌کننده است. اگر worker
    کند در نهایت نتیجهٔ واقعی را گزارش دهد، finalize ردیف UNKNOWN را به
    نتیجهٔ قطعی بازنویسی و سپس ردیف CRM sync را (با payload صحیح) می‌سازد.
    وضعیت target/request همچنان به‌روز می‌شود تا UI وضعیت UNKNOWN را نشان دهد.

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
            await _maybe_create_crm_sync(
                conn, row["target_id"],
                write_back_enabled=write_back_enabled,
                terminal=False,
            )
        return len(stuck)


async def cancel_items_for_revoked_contacts(
    pool: asyncpg.Pool, *, write_back_enabled: bool = True, batch_limit: int = 500
) -> int:
    """سپردن آیتم‌های PENDING مشتریانی که رضایتشان لغو شده → CANCELLED.

    پس از CANCELLED، اگر مقصد دیگر آیتمِ باز نداشته باشد، وضعیت target/request
    و صف CRM sync به‌روز می‌شود تا درخواست به وضعیت پایانی برسد.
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
                await _maybe_create_crm_sync(
                    conn, tid, write_back_enabled=write_back_enabled
                )
        return len(affected)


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
                "SELECT * FROM send_requests WHERE id=$1 AND tenant_id=$2",
                request_id,
                tenant_id,
            )
        else:
            request = await conn.fetchrow("SELECT * FROM send_requests WHERE id=$1", request_id)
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
