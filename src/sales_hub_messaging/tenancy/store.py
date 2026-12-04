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
    slug = "".join(c if c.isascii() and (c.isalnum() or c == "-") else "-"
                   for c in value.strip().lower())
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


async def issue_api_key(
    pool: asyncpg.Pool, tenant_id: str, *, label: str = "manual"
) -> str:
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
    """احراز هویت مستأجر با هدر X-API-Key — خطا یعنی کلید نامعتبر/لغوشده."""
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            SELECT t.id, t.slug, t.display_name, t.status
            FROM tenant_api_keys k
            JOIN tenants t ON t.id = k.tenant_id
            WHERE k.key_hash = $1 AND k.revoked_at IS NULL
            """,
            hash_api_key(key),
        )
        if row is None:
            raise TenantNotFound("کلید API نامعتبر یا لغو شده است.")
        if row["status"] != "ACTIVE":
            raise TenantNotFound(f"وضعیت مستأجر «{row['status']}» فعال نیست.")
        await conn.execute(
            "UPDATE tenant_api_keys SET last_used_at=now() WHERE key_hash=$1",
            hash_api_key(key),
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
    """
    if platform.value not in _PLATFORMS:
        raise ValueError(f"پلتفرم {platform} پشتیبانی نمی‌شود.")
    display_name = display_name or platform.value
    # primary token برای lookup/hash؛ بقیهٔ پیکربندی در config_encrypted کامل است.
    token = (config.get("token") or config.get("access_key")
             or config.get("session_string") or "")
    encrypted_config = security.encrypt(json.dumps(config, ensure_ascii=False))
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            INSERT INTO messenger_connections
                (tenant_id, platform, display_name, mode, token_encrypted,
                 token_hash, config_encrypted, status)
            VALUES ($1, $2, $3, $4, $5, $6, $7, 'CONFIGURED')
            ON CONFLICT (tenant_id, platform) WHERE status <> 'DISABLED'
            DO UPDATE SET
                display_name = EXCLUDED.display_name,
                mode = EXCLUDED.mode,
                token_encrypted = EXCLUDED.token_encrypted,
                token_hash = EXCLUDED.token_hash,
                config_encrypted = EXCLUDED.config_encrypted,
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
        )
        if row is None:  # اتصال DISABLED قبلی → ردیف تازه
            row = await conn.fetchrow(
                """
                INSERT INTO messenger_connections
                    (tenant_id, platform, display_name, mode, token_encrypted,
                     token_hash, config_encrypted, status)
                VALUES ($1, $2, $3, $4, $5, $6, $7, 'CONFIGURED')
                RETURNING id
                """,
                tenant_id,
                platform.value,
                display_name,
                _mode_of(platform, config),
                security.encrypt(token),
                security.lookup_hash(token),
                encrypted_config,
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
    wsdl_url: str,
    username: str,
    password: str,
    crm_object_type_code: str = "",
) -> None:
    """ثبت/به‌روزرسانی سرور پیام‌گستر خودِ مستأجر — رمزها Fernet-encrypted."""
    async with pool.acquire() as conn:
        await conn.execute(
            """
            INSERT INTO tenant_crm_configs
                (tenant_id, wsdl_url, username_encrypted, password_encrypted,
                 crm_object_type_code, status)
            VALUES ($1, $2, $3, $4, $5, 'UNVERIFIED')
            ON CONFLICT (tenant_id) DO UPDATE SET
                wsdl_url = EXCLUDED.wsdl_url,
                username_encrypted = EXCLUDED.username_encrypted,
                password_encrypted = EXCLUDED.password_encrypted,
                crm_object_type_code = EXCLUDED.crm_object_type_code,
                status = 'UNVERIFIED',
                verified_at = NULL,
                last_error = NULL,
                updated_at = now()
            """,
            tenant_id,
            wsdl_url,
            security.encrypt(username),
            security.encrypt(password),
            crm_object_type_code,
        )


async def mark_crm_verified(
    pool: asyncpg.Pool, tenant_id: str, *, ok: bool, detail: str
) -> None:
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
            SELECT wsdl_url, username_encrypted, password_encrypted,
                   crm_object_type_code, status
            FROM tenant_crm_configs WHERE tenant_id = $1
            """,
            tenant_id,
        )
    if row is None:
        return None
    return {
        "wsdl_url": row["wsdl_url"],
        "username": security.decrypt(row["username_encrypted"]),
        "password": security.decrypt(row["password_encrypted"]),
        "crm_object_type_code": row["crm_object_type_code"],
        "status": row["status"],
    }


async def get_crm_status(pool: asyncpg.Pool, tenant_id: str) -> dict[str, Any] | None:
    """وضعیت CRM مستأجر بدون مقادیر حساس (برای نمایش در پنل)."""
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            SELECT wsdl_url, status, verified_at, last_error, updated_at
            FROM tenant_crm_configs WHERE tenant_id = $1
            """,
            tenant_id,
        )
    if row is None:
        return None
    return {
        "wsdl_url": row["wsdl_url"],
        "status": row["status"],
        "verified_at": row["verified_at"].isoformat() if row["verified_at"] else None,
        "last_error": row["last_error"],
        "updated_at": row["updated_at"].isoformat(),
    }
