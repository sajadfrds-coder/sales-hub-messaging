"""اتصال PostgreSQL (asyncpg) — صف ارسال بر پایهٔ Outbox در DB است
تا «ثبت درخواست»، «نتیجهٔ ارسال» و «ایجاد آیتم همگام‌سازی CRM» در یک
تراکنش اتمی انجام شوند (الگوی Transactional Outbox).
"""

from __future__ import annotations

import asyncpg


async def create_pool(url: str) -> asyncpg.Pool:
    return await asyncpg.create_pool(dsn=url, min_size=2, max_size=10, command_timeout=60)
