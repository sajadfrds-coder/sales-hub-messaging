"""اتصال PostgreSQL (asyncpg) — صف ارسال بر پایهٔ Outbox در DB است
تا «ثبت درخواست»، «نتیجهٔ ارسال» و «ایجاد آیتم همگام‌سازی CRM» در یک
تراکنش اتمی انجام شوند (الگوی Transactional Outbox).
"""

from __future__ import annotations

import os

import asyncpg

from sales_hub_messaging.config import DatabaseSettings


async def create_pool(db: DatabaseSettings | str) -> asyncpg.Pool:
    """ساخت connection pool.

    پذیرندهٔ ``DatabaseSettings`` (پیشنهادی — اندازه/timeout از محیط) یا
    رشتهٔ DSN (برای نسخه‌های قدیمی caller).
    """
    if isinstance(db, str):
        # backward-compat: مقادیر پیش‌فرض پرفورمنس بهتر از hardcode قبلی.
        url, pool_min, pool_max = db, 2, 20
        command_timeout, max_inactive = 30.0, 300.0
    else:
        url = db.url
        pool_min, pool_max = db.pool_min, db.pool_max
        command_timeout = db.command_timeout
        max_inactive = db.max_inactive_conn_lifetime
    # ⭐ TLS: پیش‌فرض ``prefer`` (در صورت امکان رمزگذاری، وگرنه plaintext برای
    # dev محلی). در production با ``SHM_DB_SSL=require`` اعتبارنامه‌ها/دادهٔ
    # مستأجر همیشه رمزگذاری‌شده روی سیم منتقل می‌شود. مقادیر مجاز مطابق asyncpg:
    # disable | allow | prefer | require | verify-ca | verify-full.
    ssl = os.environ.get("SHM_DB_SSL", "prefer")
    # ⭐ پرفورمنس: max_inactive_connection_lifetime اتصال‌های بی‌کار بین ترافیک
    # را پس می‌گیرد؛ command_timeout کوتاه‌تر (30s) از قفل‌شدن طولانی جلوگیری
    # می‌کند؛ max_size=20 همزمانی بالاتر را (send gather + crm-sync gather) پشتیبانی
    # می‌کند بدون اینکه Postgres را اشباع کند.
    return await asyncpg.create_pool(
        dsn=url,
        min_size=pool_min,
        max_size=pool_max,
        command_timeout=command_timeout,
        max_inactive_connection_lifetime=max_inactive,
        ssl=ssl,
    )
