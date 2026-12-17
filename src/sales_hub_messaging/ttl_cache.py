"""کش TTL+LRU در-فرایندی برای خوانش‌های داغ API — دور ۱۵ (اپگرید سنگین v1.4.0).

ویژگی‌ها:
  * TTL per-entry با ساعت مونوتونیک؛ انقضا تنبل هنگام خوانش.
  * LRU eviction با ``maxsize`` — حافظهٔ محدود و قابل‌پیش‌بینی.
  * singleflight در ``get_or_load``: N فراخوان هم‌زمان روی یک کلید = یک بار
    loader (بقیه روی قفلِ همان کلید صف می‌شوند و نتیجه را coalesce می‌کنند).
  * متریک ``shm_ttl_cache_ops_total{cache,result}`` — hit/miss/expired/
    evicted/coalesced برای رصد نرخ اصابت در /metrics.

نکتهٔ چندفرایندی (مهم): کش per-process است — مثل ``InProcessTokenBucket``.
مرز «عدم‌تازگی» را TTL تعیین می‌کند، نه invalidation بین‌فرایندی؛ پس فقط برای
خوانش‌هایی به‌کار می‌رود که کهنگی کوتاه (حدود ۲ ثانیه) قابل‌قبول است و با
invalidate در مسیرهای تغییردهندهٔ همان فرایند جفت می‌شود.
"""

from __future__ import annotations

import asyncio
import time
from collections import OrderedDict
from collections.abc import Awaitable, Callable
from typing import Any

from sales_hub_messaging import metrics

__all__ = ["TTLCache"]


class TTLCache:
    """کش async-دوست با TTL per-entry + LRU + singleflight."""

    def __init__(self, name: str, ttl_s: float = 2.0, maxsize: int = 256) -> None:
        self._name = name
        self._ttl = max(float(ttl_s), 0.001)
        self._maxsize = max(int(maxsize), 1)
        self._data: OrderedDict[str, tuple[Any, float]] = OrderedDict()
        self._locks: dict[str, asyncio.Lock] = {}

    # ------------------------------------------------------------ همگام
    def get(self, key: str) -> Any | None:
        entry = self._data.get(key)
        if entry is None:
            metrics.TTL_CACHE_OPS.labels(cache=self._name, result="miss").inc()
            return None
        value, expires_at = entry
        if expires_at <= time.monotonic():
            del self._data[key]
            metrics.TTL_CACHE_OPS.labels(cache=self._name, result="expired").inc()
            return None
        self._data.move_to_end(key)  # LRU touch
        metrics.TTL_CACHE_OPS.labels(cache=self._name, result="hit").inc()
        return value

    def set(self, key: str, value: Any) -> None:
        self._data[key] = (value, time.monotonic() + self._ttl)
        self._data.move_to_end(key)
        while len(self._data) > self._maxsize:
            self._data.popitem(last=False)  # کهن‌ترین (LRU)
            metrics.TTL_CACHE_OPS.labels(cache=self._name, result="evicted").inc()
        # قفل‌های singleflight برای کلیدهای غیب‌شده جمع می‌شوند؛ سقف سخت برای
        # جلوگیری از رشد بی‌کران (کلیدهای یک‌بارمصرف). پاک‌سازی قفلِ درحال‌اجرا
        # بی‌خطر است: منتظرِ جدید قفل تازه می‌سازد → حداکثر یک load اضافی.
        if len(self._locks) > max(self._maxsize * 4, 512):
            self._locks.clear()

    def invalidate(self, key: str) -> bool:
        """حذف صریح (مسیرهای تغییردهنده) → True اگر واقعاً در کش بود."""
        existed = key in self._data
        self._data.pop(key, None)
        return existed

    def __len__(self) -> int:
        return len(self._data)

    # ------------------------------------------------------------ async
    async def get_or_load(self, key: str, loader: Callable[[], Awaitable[Any]]) -> Any:
        """خوانش با singleflight — loader فقط یک بار برای کلید داغ اجرا می‌شود."""
        cached = self.get(key)
        if cached is not None:
            return cached
        lock = self._locks.setdefault(key, asyncio.Lock())
        async with lock:
            cached = self.get(key)  # دوبارچک: شاید هم‌صف قبلی لود کرده
            if cached is not None:
                metrics.TTL_CACHE_OPS.labels(cache=self._name, result="coalesced").inc()
                return cached
            value = await loader()
            self.set(key, value)
            return value
