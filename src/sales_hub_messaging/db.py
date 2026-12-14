"""اتصال PostgreSQL (asyncpg) — صف ارسال بر پایهٔ Outbox در DB است
تا «ثبت درخواست»، «نتیجهٔ ارسال» و «ایجاد آیتم همگام‌سازی CRM» در یک
تراکنش اتمی انجام شوند (الگوی Transactional Outbox).
"""

from __future__ import annotations

import os

import asyncpg


async def create_pool(url: str) -> asyncpg.Pool:
    # ⭐ TLS: پیش‌فرض ``prefer`` (در صورت امکان رمزگذاری، وگرنه plaintext برای
    # dev محلی). در production با ``SHM_DB_SSL=require`` اعتبارنامه‌ها/دادهٔ
    # مستأجر همیشه رمزگذاری‌شده روی سیم منتقل می‌شود. مقادیر مجاز مطابق asyncpg:
    # disable | allow | prefer | require | verify-ca | verify-full.
    ssl = os.environ.get("SHM_DB_SSL", "prefer")
    return await asyncpg.create_pool(
        dsn=url, min_size=2, max_size=10, command_timeout=60, ssl=ssl
    )
