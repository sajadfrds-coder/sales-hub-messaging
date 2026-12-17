"""Runner مایگریشن‌ها — جایگزین حلقهٔ دستی psql (حرفه‌ای‌سازی، دور ۴).

* جدول tracking ``schema_migrations``: هر فایل SQL حداکثر یک‌بار اجرا می‌شود
  (idempotent — اجرای مکرر/هم‌زمان بی‌خطر است).
* هر مایگریشن در «یک تراکنش» اعمال و ثبت می‌شود؛ شکست نیمه‌کاره باقی نمی‌ماند.
* استثنا: ``CREATE INDEX CONCURRENTLY`` داخل تراکنش مجاز نیست — اگر SQL آن را
  داشته باشد، به‌صورت autocommit اجرا می‌شود (فایل‌های فعلی این مخزن ندارند،
  ولی runner آینده‌پذیر است).
"""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

import asyncpg

logger = logging.getLogger(__name__)

_TRACKING_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS schema_migrations (
    filename   TEXT PRIMARY KEY,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
)
"""


async def apply_migrations(
    pool: asyncpg.Pool, migrations_dir: Path
) -> dict[str, Any]:
    """اعمال مایگریشن‌های ``*.sql`` مرتب‌شده با جدول tracking.

    خروجی خلاصه برای CLI/API: ``{applied: [...], skipped: n, total: n}``.
    """
    if not migrations_dir.is_dir():
        raise FileNotFoundError(
            f"پوشهٔ migrations یافت نشد: {migrations_dir} — از ریشهٔ مخزن اجرا کنید "
            "یا با --dir مسیر بدهید"
        )
    files = sorted(p.name for p in migrations_dir.glob("*.sql"))
    async with pool.acquire() as conn:
        await conn.execute(_TRACKING_TABLE_SQL)
        applied_rows = await conn.fetch("SELECT filename FROM schema_migrations")
        already = {r["filename"] for r in applied_rows}
        applied: list[str] = []
        for name in files:
            if name in already:
                continue
            sql = (migrations_dir / name).read_text(encoding="utf-8")
            # CREATE INDEX CONCURRENTLY نمی‌تواند داخل تراکنش اجرا شود؛ در
            # این حالت خاص autocommit (بدون transaction block) لازم است.
            if "concurrently" in sql.lower():
                await conn.execute(sql)
                await conn.execute(
                    "INSERT INTO schema_migrations (filename) VALUES ($1)", name
                )
            else:
                async with conn.transaction():
                    await conn.execute(sql)
                    await conn.execute(
                        "INSERT INTO schema_migrations (filename) VALUES ($1)", name
                    )
            applied.append(name)
            logger.info("migration applied: %s", name)
        return {
            "applied": applied,
            "skipped": len(already),
            "total": len(files),
        }
