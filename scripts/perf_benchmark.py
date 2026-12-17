"""بنچمارک پرفورمنس — نشان‌دهندهٔ برد اصلاحات این دور.

سه سناریو با زمان‌بندی واقعی asyncio:
  1) CRM note write: سریال vs gather+semaphore (مدل crm-sync worker)
  2) Contact upsert: N+1 per-row vs bulk unnest (شمارش round-trip)
  3) پیکربندی نهایی: batch_size / pool / httpx limits

نیازی به Postgres ندارد — I/O شبیه‌سازی‌شده با asyncio.sleep.
"""
from __future__ import annotations

import asyncio
import time


def _fmt(seconds: float) -> str:
    return f"{seconds * 1000:.0f}ms" if seconds < 1 else f"{seconds:.2f}s"


async def _fake_note_write() -> None:
    """شبیه‌سازی یک فراخوانی REST به پیام‌گستر (~120ms شبکه)."""
    await asyncio.sleep(0.12)


async def _serial_process(n: int) -> float:
    """مدل قدیمی crm-sync: for row in rows: await _process(row)."""
    t0 = time.monotonic()
    for _ in range(n):
        await _fake_note_write()
    return time.monotonic() - t0


async def _gather_process(n: int, concurrency: int) -> float:
    """مدل جدید: gather با سمافور (concurrency=8)."""
    sem = asyncio.Semaphore(concurrency)

    async def _one() -> None:
        async with sem:
            await _fake_note_write()

    t0 = time.monotonic()
    await asyncio.gather(*(_one() for _ in range(n)))
    return time.monotonic() - t0


async def bench_crm_sync_gather() -> dict:
    """سناریو: بچ 50 یادداشت، هر کدام 120ms REST."""
    n = 50
    serial = await _serial_process(n)
    gathered = await _gather_process(n, concurrency=8)
    speedup = serial / gathered if gathered > 0 else 0
    return {
        "scenario": "CRM note write (50 notes × 120ms REST)",
        "serial_old": _fmt(serial),
        "gather_new": _fmt(gathered),
        "speedup": f"{speedup:.1f}x",
        "note": "gather+semaphore(8) همزمانی را بدون غرق کردن سرور محدود می‌کند",
    }


def bench_bulk_upsert_rts() -> dict:
    """سناریو: سینک 2000 مخاطب (40 صفحه × 50).

    قدیم: 2000 pool.acquire + 2000 INSERT (N+1).
    جدید: 40 checkout + 40 INSERT (1 به‌ازای هر صفحه با unnest).
    """
    contacts = 2000
    page_size = 50
    pages = contacts // page_size
    old_rts = contacts  # یک acquire + یک execute به‌ازای هر مخاطب
    new_rts = pages  # یک acquire + یک execute به‌ازای هر صفحه
    return {
        "scenario": f"Contact sync {contacts} contacts ({pages} pages × {page_size})",
        "old_round_trips": old_rts,
        "new_round_trips": new_rts,
        "reduction": f"{old_rts / new_rts:.0f}x fewer DB round-trips",
    }


def bench_config_summary() -> dict:
    """خلاصهٔ پیکربندی نهایی."""
    from sales_hub_messaging.config import Settings

    s = Settings(api={"api_rate_limit_rps": 0, "view_cache_enabled": False})
    return {
        "scenario": "Final config (defaults)",
        "worker.batch_size": s.worker.batch_size,
        "db.pool_max": s.database.pool_max,
        "db.command_timeout": s.database.command_timeout,
        "db.max_inactive_conn_lifetime": s.database.max_inactive_conn_lifetime,
        "httpx.max_connections": 256,
        "httpx.max_keepalive": 64,
        "httpx.http2": True,
    }


async def main() -> None:
    print("=== Sales Hub Messaging — Performance Benchmark ===\n")
    r1 = await bench_crm_sync_gather()
    print(f"[1] {r1['scenario']}")
    print(f"    قدیم (سریال):   {r1['serial_old']}")
    print(f"    جدید (gather):  {r1['gather_new']}")
    print(f"    ⚡ {r1['speedup']} سریع‌تر — {r1['note']}\n")

    r2 = bench_bulk_upsert_rts()
    print(f"[2] {r2['scenario']}")
    print(f"    قدیم: {r2['old_round_trips']} round-trip (N+1)")
    print(f"    جدید: {r2['new_round_trips']} round-trip (bulk unnest)")
    print(f"    ⚡ {r2['reduction']}\n")

    r3 = bench_config_summary()
    print(f"[3] {r3['scenario']}")
    for k, v in r3.items():
        if k != "scenario":
            print(f"    {k}: {v}")
    print("\n=== done ===")


if __name__ == "__main__":
    asyncio.run(main())
