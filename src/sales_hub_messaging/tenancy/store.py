"""Store — دسترسی داده‌ای لایهٔ مستأجران (فاز R&D).

همهٔ اعتبارنامه‌ها با Fernet رمزنگاری و فقط «hash» آن‌ها قابل جست‌وجوست.
کلید API هر مستأجر فقط یک‌بار به‌صورت plaintext برگردانده می‌شود؛ پس از آن
تنها sha256 آن در جدول است (الگوی GitHub PAT).
"""

from __future__ import annotations

import hashlib
import json
import secrets
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import asyncpg

from sales_hub_messaging import security
from sales_hub_messaging.domain.enums import Channel

#: مستأجر سیستمی — استقرارهای تک‌کاربرهٔ قدیمی به این tenant نگاشت می‌شوند
#: (مقدار با migration 002 هم‌خوان است).
SYSTEM_TENANT_ID = "00000000-0000-0000-0000-000000000001"

_API_KEY_PREFIX = "shm_live_"


class TenantNotFound(LookupError):
    pass


class ConnectionNotFound(LookupError):
    pass


def _now() -> datetime:
    return datetime.now(UTC)


def new_api_key() -> str:
    """تولید کلید API — فقط plaintext هنگام صدور؛ در DB فقط hash می‌نشیند."""
    return _API_KEY_PREFIX + secrets.token_urlsafe(32)


def hash_api_key(key: str) -> str:
    return hashlib.sha256(key.encode()).hexdigest()


def _slugify(value: str) -> str:
    slug = "".join(
        c if c.isascii() and (c.isalnum() or c == "-") else "-" for c in value.strip().lower()
    )
    return slug.strip("-") or f"tenant-{secrets.token_hex(3)}"


# ------------------------------------------------------------------------ tenants


@dataclass(slots=True)
class Tenant:
    id: str
    slug: str
    display_name: str
    status: str


async def create_tenant(
    pool: asyncpg.Pool, *, display_name: str, slug: str | None = None
) -> tuple[Tenant, str]:
    """ساخت مستأجر + صدور اولین کلید API.

    خروجی: (tenant, api_key_plaintext) — کلید فقط همین یک‌بار قابل مشاهده است.
    """
    slug = slug or _slugify(display_name)
    if slug == "system":
        slug = f"tenant-{secrets.token_hex(3)}"
    async with pool.acquire() as conn, conn.transaction():
        row = await conn.fetchrow(
            """
            INSERT INTO tenants (slug, display_name)
            VALUES ($1, $2)
            ON CONFLICT (slug) DO NOTHING
            RETURNING id, slug, display_name, status
            """,
            slug,
            display_name,
        )
        if row is None:
            raise ValueError(f"slug «{slug}» قبلاً گرفته شده است.")
        key = new_api_key()
        await conn.execute(
            "INSERT INTO tenant_api_keys (tenant_id, label, key_hash) VALUES ($1,'initial',$2)",
            row["id"],
            hash_api_key(key),
        )
    return Tenant(str(row["id"]), row["slug"], row["display_name"], row["status"]), key


async def issue_api_key(pool: asyncpg.Pool, tenant_id: str, *, label: str = "manual") -> str:
    """صدور کلید جدید برای مستأجر (کلیدهای قبلی همچنان معتبرند تا revoke شوند)."""
    key = new_api_key()
    async with pool.acquire() as conn:
        await conn.execute(
            "INSERT INTO tenant_api_keys (tenant_id, label, key_hash) VALUES ($1,$2,$3)",
            tenant_id,
            label,
            hash_api_key(key),
        )
    return key


async def revoke_api_key(pool: asyncpg.Pool, tenant_id: str, key_id: str) -> None:
    async with pool.acquire() as conn:
        await conn.execute(
            "UPDATE tenant_api_keys SET revoked_at=now() "
            "WHERE id=$1 AND tenant_id=$2 AND revoked_at IS NULL",
            key_id,
            tenant_id,
        )


async def authenticate_api_key(pool: asyncpg.Pool, key: str) -> Tenant:
    """احراز هویت مستأجر با هدر X-API-Key — خطا یعنی کلید نامعتبر/لغوشده.

    ⭐ throttle ``last_used_at``: به‌جای UPDATE در هر فراخوانی (write amplification
    روی کلیدهای داغ)، فقط اگر آخرین به‌روزرسانی بیشتر از ۶۰ ثانیه پیش باشد یا
    NULL باشد UPDATE می‌شود. SELECT هم آخرین زمان را می‌آورد تا تصمیم گرفته شود.
    """
    kh = hash_api_key(key)
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            SELECT t.id, t.slug, t.display_name, t.status, k.last_used_at
            FROM tenant_api_keys k
            JOIN tenants t ON t.id = k.tenant_id
            WHERE k.key_hash = $1 AND k.revoked_at IS NULL
            """,
            kh,
        )
        if row is None:
            raise TenantNotFound("کلید API نامعتبر یا لغو شده است.")
        if row["status"] != "ACTIVE":
            raise TenantNotFound(f"وضعیت مستأجر «{row['status']}» فعال نیست.")
        last_used = row["last_used_at"]
        if last_used is None or (datetime.now(UTC) - last_used).total_seconds() > 60:
            await conn.execute(
                "UPDATE tenant_api_keys SET last_used_at=now() WHERE key_hash=$1",
                kh,
            )
    return Tenant(str(row["id"]), row["slug"], row["display_name"], row["status"])


async def get_tenant(pool: asyncpg.Pool, tenant_id: str) -> Tenant:
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT id, slug, display_name, status FROM tenants WHERE id=$1", tenant_id
        )
    if row is None:
        raise TenantNotFound(f"مستأجر {tenant_id} یافت نشد.")
    return Tenant(str(row["id"]), row["slug"], row["display_name"], row["status"])


async def list_tenants(pool: asyncpg.Pool) -> list[Tenant]:
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT id, slug, display_name, status FROM tenants ORDER BY created_at"
        )
    return [Tenant(str(r["id"]), r["slug"], r["display_name"], r["status"]) for r in rows]


# ------------------------------------------------------------------- connections

_PLATFORMS = {c.value for c in Channel}


async def upsert_connection(
    pool: asyncpg.Pool,
    tenant_id: str,
    platform: Channel,
    config: dict[str, Any],
    *,
    display_name: str | None = None,
) -> str:
    """ثبت/به‌روزرسانی اتصال کانال یک مستأجر (رمزنگاری کامل + idempotent).

    هر مستأجر حداکثر یک اتصال فعال در هر پلتفرم دارد (ایندکس unique جزئی)؛
    ثبت مجدد همان (tenant, platform) همان ردیف را بازنویسی می‌کند و وضعیت
    به CONFIGURED برمی‌گردد تا verify زنده دوباره انجام شود.

    ``bot_username`` از config جدا می‌شود و در ستون مخصوص (غیررمزی — مقدار
    عمومی) ذخیره می‌شود تا برای ساخت لینک استارت ربات خوانده شود.
    """
    if platform.value not in _PLATFORMS:
        raise ValueError(f"پلتفرم {platform} پشتیبانی نمی‌شود.")
    display_name = display_name or platform.value
    config = dict(config)
    bot_username = str(config.pop("bot_username", "") or "").strip().lstrip("@")
    # primary token برای lookup/hash؛ بقیهٔ پیکربندی در config_encrypted کامل است.
    token = config.get("token") or config.get("access_key") or config.get("session_string") or ""
    encrypted_config = security.encrypt(json.dumps(config, ensure_ascii=False))
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            INSERT INTO messenger_connections
                (tenant_id, platform, display_name, mode, token_encrypted,
                 token_hash, config_encrypted, bot_username, status)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'CONFIGURED')
            ON CONFLICT (tenant_id, platform) WHERE status <> 'DISABLED'
            DO UPDATE SET
                display_name = EXCLUDED.display_name,
                mode = EXCLUDED.mode,
                token_encrypted = EXCLUDED.token_encrypted,
                token_hash = EXCLUDED.token_hash,
                config_encrypted = EXCLUDED.config_encrypted,
                bot_username = EXCLUDED.bot_username,
                status = 'CONFIGURED',
                verified_at = NULL,
                last_error = NULL,
                updated_at = now()
            RETURNING id
            """,
            tenant_id,
            platform.value,
            display_name,
            _mode_of(platform, config),
            security.encrypt(token),
            security.lookup_hash(token),
            encrypted_config,
            bot_username,
        )
        if row is None:  # اتصال DISABLED قبلی → ردیف تازه
            row = await conn.fetchrow(
                """
                INSERT INTO messenger_connections
                    (tenant_id, platform, display_name, mode, token_encrypted,
                     token_hash, config_encrypted, bot_username, status)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'CONFIGURED')
                RETURNING id
                """,
                tenant_id,
                platform.value,
                display_name,
                _mode_of(platform, config),
                security.encrypt(token),
                security.lookup_hash(token),
                encrypted_config,
                bot_username,
            )
        return str(row["id"])


def _mode_of(platform: Channel, config: dict[str, Any]) -> str:
    if platform is Channel.BALE and config.get("business_mode"):
        return "business"
    if platform is Channel.BALE_SAFIR:
        return "official_org"
    return "bot"


async def mark_connection_verified(
    pool: asyncpg.Pool, connection_id: str, *, ok: bool, detail: str
) -> None:
    async with pool.acquire() as conn:
        await conn.execute(
            """
            UPDATE messenger_connections
            SET status = CASE WHEN $2 THEN 'HEALTHY' ELSE 'DEGRADED' END,
                verified_at = CASE WHEN $2 THEN now() END,
                last_error = CASE WHEN $2 THEN NULL ELSE $3 END,
                updated_at = now()
            WHERE id = $1
            """,
            connection_id,
            ok,
            detail[:500],
        )


async def get_connection_config(
    pool: asyncpg.Pool, tenant_id: str, platform: Channel
) -> dict[str, Any] | None:
    """پیکربندی «رمزگشایی‌شدهٔ» اتصال فعال — فقط برای ساخت آداپتور."""
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            SELECT config_encrypted FROM messenger_connections
            WHERE tenant_id = $1 AND platform = $2 AND status <> 'DISABLED'
            """,
            tenant_id,
            platform.value,
        )
    if row is None or row["config_encrypted"] is None:
        return None
    return json.loads(security.decrypt(row["config_encrypted"]))


async def list_connections(pool: asyncpg.Pool, tenant_id: str) -> list[dict[str, Any]]:
    """فهرست اتصال‌های مستأجر — بدون هیچ مقدار حساس."""
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT id, platform, display_name, mode, status,
                   verified_at, last_error, updated_at
            FROM messenger_connections
            WHERE tenant_id = $1 AND status <> 'DISABLED'
            ORDER BY platform
            """,
            tenant_id,
        )
    return [
        {
            "id": str(r["id"]),
            "platform": r["platform"],
            "display_name": r["display_name"],
            "mode": r["mode"],
            "status": r["status"],
            "verified_at": r["verified_at"].isoformat() if r["verified_at"] else None,
            "last_error": r["last_error"],
        }
        for r in rows
    ]


async def get_bot_username(pool: asyncpg.Pool, tenant_id: str, platform: Channel) -> str | None:
    """نام کاربری رباتِ کانال برای لینک استارت (بدون @؛ None = تنظیم نشده)."""
    async with pool.acquire() as conn:
        value = await conn.fetchval(
            """
            SELECT bot_username FROM messenger_connections
            WHERE tenant_id = $1 AND platform = $2 AND status <> 'DISABLED'
            """,
            tenant_id,
            platform.value,
        )
    return (value or "").strip() or None


async def set_webhook_secret(
    pool: asyncpg.Pool, tenant_id: str, platform: Channel
) -> tuple[str, str]:
    """ساخت/بازگرداندن راز یکتای وب‌هوک اتصال (idempotent).

    راز در URL وب‌هوک می‌نشیند (``/api/v1/webhooks/{platform}/{secret}``)؛
    اگر قبلاً ساخته شده باشد همان برگردانده می‌شود تا URL پایدار بماند.

    ⭐ اتمیسم: یک UPDATE با COALESCE(NULLIF(webhook_secret,''), $3) هم «ساخت
    اولیه» و هم «بازگرداندن مقدار موجود» را در یک گزاره انجام می‌دهد؛ رقابت
    دو فراخوان هم‌زمان (TOCTOU) را حذف می‌کند که در غیر این صورت راز اول را
    بی‌صدا بازنویسی می‌کرد و URL قبلی را می‌شکست.
    """
    secret = "whk_" + secrets.token_urlsafe(24)
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            UPDATE messenger_connections
            SET webhook_secret = COALESCE(NULLIF(webhook_secret, ''), $3),
                updated_at = now()
            WHERE tenant_id=$1 AND platform=$2 AND status <> 'DISABLED'
            RETURNING webhook_secret
            """,
            tenant_id,
            platform.value,
            secret,
        )
        if row is None:
            raise ConnectionNotFound(
                f"اتصال فعالی برای {platform.value} در این مستأجر ثبت نشده است."
            )
        return str(row["webhook_secret"]), platform.value


async def find_connection_by_webhook_secret(
    pool: asyncpg.Pool, secret: str
) -> tuple[str, Channel] | None:
    """شناسایی (مستأجر، کانال) از راز مسیر وب‌هوک — None یعنی نامعتبر."""
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            SELECT tenant_id, platform FROM messenger_connections
            WHERE webhook_secret=$1 AND status <> 'DISABLED'
            """,
            secret,
        )
    if row is None:
        return None
    return str(row["tenant_id"]), Channel(row["platform"])


async def disable_connection(pool: asyncpg.Pool, tenant_id: str, platform: Channel) -> None:
    async with pool.acquire() as conn:
        result = await conn.execute(
            "UPDATE messenger_connections SET status='DISABLED', updated_at=now() "
            "WHERE tenant_id=$1 AND platform=$2 AND status <> 'DISABLED'",
            tenant_id,
            platform.value,
        )
        if result == "UPDATE 0":
            raise ConnectionNotFound(
                f"اتصال فعالی برای {platform.value} در این مستأجر ثبت نشده است."
            )


# ------------------------------------------------------------------- CRM config


async def upsert_crm_config(
    pool: asyncpg.Pool,
    tenant_id: str,
    *,
    base_url: str = "",
    wsdl_url: str = "",
    username: str,
    password: str,
    crm_object_type_code: str = "",
    api_mode: str = "auto",
    verify_ssl: bool = True,
    note_endpoint: str = "",
    person_type_key: str = "person",
) -> None:
    """ثبت/به‌روزرسانی سرور پیام‌گستر خودِ مستأجر — رمزها Fernet-encrypted.

    دو مسیر پشتیبانی می‌شود:
      * REST (پیشنهادی): فقط base_url + username/password;
      * SOAP (legacy): wsdl_url (مثال …/Services/API/IBusinessNote.svc).
    """
    if not (base_url or wsdl_url):
        raise ValueError("base_url یا wsdl_url الزامی است.")
    if api_mode not in ("auto", "rest", "soap"):
        raise ValueError("api_mode باید auto | rest | soap باشد.")
    async with pool.acquire() as conn:
        await conn.execute(
            """
            INSERT INTO tenant_crm_configs
                (tenant_id, base_url, wsdl_url, username_encrypted,
                 password_encrypted, crm_object_type_code, api_mode,
                 verify_ssl, note_endpoint, person_type_key, status)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, 'UNVERIFIED')
            ON CONFLICT (tenant_id) DO UPDATE SET
                base_url = EXCLUDED.base_url,
                wsdl_url = EXCLUDED.wsdl_url,
                username_encrypted = EXCLUDED.username_encrypted,
                password_encrypted = EXCLUDED.password_encrypted,
                crm_object_type_code = EXCLUDED.crm_object_type_code,
                api_mode = EXCLUDED.api_mode,
                verify_ssl = EXCLUDED.verify_ssl,
                note_endpoint = EXCLUDED.note_endpoint,
                person_type_key = EXCLUDED.person_type_key,
                status = 'UNVERIFIED',
                verified_at = NULL,
                last_error = NULL,
                updated_at = now()
            """,
            tenant_id,
            base_url.strip(),
            wsdl_url.strip(),
            security.encrypt(username),
            security.encrypt(password),
            crm_object_type_code,
            api_mode,
            verify_ssl,
            note_endpoint.strip(),
            person_type_key.strip() or "person",
        )


async def mark_crm_verified(pool: asyncpg.Pool, tenant_id: str, *, ok: bool, detail: str) -> None:
    async with pool.acquire() as conn:
        await conn.execute(
            """
            UPDATE tenant_crm_configs
            SET status = CASE WHEN $2 THEN 'VERIFIED' ELSE 'FAILED' END,
                verified_at = CASE WHEN $2 THEN now() END,
                last_error = CASE WHEN $2 THEN NULL ELSE $3 END,
                updated_at = now()
            WHERE tenant_id = $1
            """,
            tenant_id,
            ok,
            detail[:500],
        )


async def get_crm_config(pool: asyncpg.Pool, tenant_id: str) -> dict[str, Any] | None:
    """پیکربندی CRM رمزگشایی‌شدهٔ مستأجر — فقط برای ساخت gateway."""
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            SELECT base_url, wsdl_url, username_encrypted, password_encrypted,
                   crm_object_type_code, api_mode, verify_ssl, note_endpoint,
                   person_type_key, status
            FROM tenant_crm_configs WHERE tenant_id = $1
            """,
            tenant_id,
        )
    if row is None:
        return None
    return {
        "base_url": row["base_url"],
        "wsdl_url": row["wsdl_url"],
        "username": security.decrypt(row["username_encrypted"]),
        "password": security.decrypt(row["password_encrypted"]),
        "crm_object_type_code": row["crm_object_type_code"],
        "api_mode": row["api_mode"],
        "verify_ssl": row["verify_ssl"],
        "note_endpoint": row["note_endpoint"],
        "person_type_key": row["person_type_key"],
        "status": row["status"],
    }


async def get_crm_status(pool: asyncpg.Pool, tenant_id: str) -> dict[str, Any] | None:
    """وضعیت CRM مستأجر بدون مقادیر حساس (برای نمایش در پنل)."""
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            SELECT base_url, wsdl_url, api_mode, verify_ssl, status,
                   verified_at, last_error, updated_at
            FROM tenant_crm_configs WHERE tenant_id = $1
            """,
            tenant_id,
        )
    if row is None:
        return None
    return {
        "base_url": row["base_url"] or None,
        "wsdl_url": row["wsdl_url"] or None,
        "api_mode": row["api_mode"],
        "verify_ssl": row["verify_ssl"],
        "status": row["status"],
        "verified_at": row["verified_at"].isoformat() if row["verified_at"] else None,
        "last_error": row["last_error"],
        "updated_at": row["updated_at"].isoformat(),
    }


# ------------------------------------------------------------- CRM contacts


async def upsert_crm_contact(pool: asyncpg.Pool, tenant_id: str, contact: dict[str, Any]) -> bool:
    """ثبت/به‌روزرسانی یک مخاطب سینک‌شده — idempotent روی (tenant, crm_person_id).

    ``contact`` کلیدهای: crm_person_id, crm_identity_id, display_name,
    first_name, last_name, nick_name, mobile_phone, phones_json, email,
    customer_number, crm_modify_date.
    """
    crm_person_id = (contact.get("crm_person_id") or "").strip()
    if not crm_person_id:
        # بدون شناسهٔ شخص، ردیف قابل upsert نیست (کلید conflict ناقص)؛ به‌جای
        # کرش کردن کل بچ سینک، ردیف رد می‌شود.
        return False
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            INSERT INTO crm_contacts
                (tenant_id, crm_person_id, crm_identity_id, display_name,
                 first_name, last_name, nick_name, mobile_phone, phones_json,
                 email, customer_number, crm_modify_date, last_synced_at)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, now())
            ON CONFLICT (tenant_id, crm_person_id) DO UPDATE SET
                crm_identity_id = EXCLUDED.crm_identity_id,
                display_name = EXCLUDED.display_name,
                first_name = EXCLUDED.first_name,
                last_name = EXCLUDED.last_name,
                nick_name = EXCLUDED.nick_name,
                mobile_phone = EXCLUDED.mobile_phone,
                phones_json = EXCLUDED.phones_json,
                email = EXCLUDED.email,
                customer_number = EXCLUDED.customer_number,
                crm_modify_date = EXCLUDED.crm_modify_date,
                last_synced_at = now()
            RETURNING (xmax = 0) AS inserted
            """,
            tenant_id,
            crm_person_id,
            contact.get("crm_identity_id", "") or "",
            contact.get("display_name", "") or "",
            contact.get("first_name", "") or "",
            contact.get("last_name", "") or "",
            contact.get("nick_name", "") or "",
            contact.get("mobile_phone", "") or "",
            contact.get("phones_json", "[]") or "[]",
            contact.get("email", "") or "",
            contact.get("customer_number", "") or "",
            contact.get("crm_modify_date", "") or "",
        )
    return bool(row["inserted"])


async def upsert_crm_contacts_bulk(
    pool: asyncpg.Pool, tenant_id: str, contacts: list[dict[str, Any]]
) -> int:
    """ثبت/به‌روزرسانی چند مخاطب در یک دستور (multi-row unnest) — idempotent.

    ⭐ پرفورمنس: نسخهٔ یک‌به‌یک هر مخاطب را با ``pool.acquire()`` جدا می‌زد
    (N+1) → ۲۰۰۰ مخاطب = ۲۰۰۰ checkout + ۲۰۰۰ دستور. این نسخه با ``unnest``
    همه را در یک INSERT می‌ریزد → ۱ checkout + ۱ دستور به‌ازای هر صفحه.
    مخاطبان بدون ``crm_person_id`` (کلید conflict ناقص) در Python فیلتر می‌شوند.
    خروجی: تعداد ردیف‌های واقعاً upsert‌شده.
    """
    rows = [
        (
            (c.get("crm_person_id") or "").strip(),
            (c.get("crm_identity_id") or "") or "",
            c.get("display_name") or "",
            c.get("first_name") or "",
            c.get("last_name") or "",
            c.get("nick_name") or "",
            c.get("mobile_phone") or "",
            c.get("phones_json") or "[]",
            c.get("email") or "",
            c.get("customer_number") or "",
            c.get("crm_modify_date") or "",
        )
        for c in contacts
        if (c.get("crm_person_id") or "").strip()
    ]
    if not rows:
        return 0
    # ستون به ستون unnest: هر فیلد یک آرایه با طول برابر.
    cols = list(zip(*rows, strict=True))  # 11 تاپل از طول N؛ strict گارد correctness
    async with pool.acquire() as conn:
        result = await conn.execute(
            """
            INSERT INTO crm_contacts
                (tenant_id, crm_person_id, crm_identity_id, display_name,
                 first_name, last_name, nick_name, mobile_phone, phones_json,
                 email, customer_number, crm_modify_date, last_synced_at)
            SELECT $1, t.cpid, t.iid, t.dn, t.fn, t.ln, t.nn, t.mp, t.pj,
                   t.em, t.cn, t.md, now()
            FROM unnest(
                $2::text[], $3::text[], $4::text[], $5::text[],
                $6::text[], $7::text[], $8::text[], $9::text[],
                $10::text[], $11::text[], $12::text[]
            ) AS t(cpid, iid, dn, fn, ln, nn, mp, pj, em, cn, md)
            ON CONFLICT (tenant_id, crm_person_id) DO UPDATE SET
                crm_identity_id = EXCLUDED.crm_identity_id,
                display_name = EXCLUDED.display_name,
                first_name = EXCLUDED.first_name,
                last_name = EXCLUDED.last_name,
                nick_name = EXCLUDED.nick_name,
                mobile_phone = EXCLUDED.mobile_phone,
                phones_json = EXCLUDED.phones_json,
                email = EXCLUDED.email,
                customer_number = EXCLUDED.customer_number,
                crm_modify_date = EXCLUDED.crm_modify_date,
                last_synced_at = now()
            """,
            tenant_id,
            list(cols[0]), list(cols[1]), list(cols[2]), list(cols[3]),
            list(cols[4]), list(cols[5]), list(cols[6]), list(cols[7]),
            list(cols[8]), list(cols[9]), list(cols[10]),
        )
        # asyncpg execute برمی‌گرداند "INSERT 0 N" که N تعداد ردیف‌های تحت‌تاثیر است.
        try:
            return int(result.split()[-1])
        except (ValueError, IndexError):
            return len(rows)


async def list_crm_contacts(
    pool: asyncpg.Pool, tenant_id: str, *, q: str = "", limit: int = 50, offset: int = 0
) -> dict[str, Any]:
    """فهرست/جست‌وجوی مخاطبین سینک‌شده (نام، شماره، کد مشتری)."""
    like = f"%{q.strip()}%" if q.strip() else None
    # ⭐ کف و سقف limit/offset: limit<=0 با LIMIT ALL کل جدول را برمی‌گرداند (DoS
    # حافظه) و offset نامحدود هم اسکن سنگین می‌سازد.
    try:
        limit_n = max(1, min(int(limit), 200))
        offset_n = min(max(int(offset), 0), 100_000)
    except (TypeError, ValueError):
        limit_n, offset_n = 50, 0
    async with pool.acquire() as conn:
        total = await conn.fetchval(
            """
            SELECT count(*) FROM crm_contacts
            WHERE tenant_id = $1
              AND ($2::text IS NULL OR display_name ILIKE $2
                   OR mobile_phone LIKE $2 OR customer_number LIKE $2)
            """,
            tenant_id,
            like,
        )
        rows = await conn.fetch(
            """
            SELECT id, crm_person_id, display_name, first_name, last_name,
                   nick_name, mobile_phone, email, customer_number,
                   crm_modify_date, last_synced_at
            FROM crm_contacts
            WHERE tenant_id = $1
              AND ($2::text IS NULL OR display_name ILIKE $2
                   OR mobile_phone LIKE $2 OR customer_number LIKE $2)
            ORDER BY display_name
            LIMIT $3 OFFSET $4
            """,
            tenant_id,
            like,
            limit_n,
            offset_n,
        )
    return {
        "total": total,
        "contacts": [
            {
                "id": str(r["id"]),
                "crm_person_id": r["crm_person_id"],
                "display_name": r["display_name"],
                "mobile_phone": r["mobile_phone"] or None,
                "email": r["email"] or None,
                "customer_number": r["customer_number"] or None,
                "last_synced_at": r["last_synced_at"].isoformat(),
            }
            for r in rows
        ],
    }


async def get_crm_contact(
    pool: asyncpg.Pool, tenant_id: str, contact_id: str
) -> dict[str, Any] | None:
    """جزئیات کامل یک مخاطب سینک‌شده (همراه همهٔ شماره‌ها)."""
    import json as _json

    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            SELECT id, crm_person_id, crm_identity_id, display_name, first_name,
                   last_name, nick_name, mobile_phone, phones_json, email,
                   customer_number, crm_modify_date, last_synced_at
            FROM crm_contacts WHERE id = $1 AND tenant_id = $2
            """,
            contact_id,
            tenant_id,
        )
    if row is None:
        return None
    return {
        "id": str(row["id"]),
        "crm_person_id": row["crm_person_id"],
        "crm_identity_id": row["crm_identity_id"] or None,
        "display_name": row["display_name"],
        "first_name": row["first_name"],
        "last_name": row["last_name"],
        "nick_name": row["nick_name"] or None,
        "mobile_phone": row["mobile_phone"] or None,
        "phones": _json.loads(row["phones_json"] or "[]"),
        "email": row["email"] or None,
        "customer_number": row["customer_number"] or None,
        "crm_modify_date": row["crm_modify_date"] or None,
        "last_synced_at": row["last_synced_at"].isoformat(),
    }
