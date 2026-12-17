"""محدودیت نرخ قابل تعویض (rate limiting) — در-فرایندی یا توزیع‌شده (Redis).

⭐ انگیزه: وب‌هوک از یک راز یکتا در مسیر محافظت می‌شود ولی در برابر طوفان
Update جعلی یا retry loop نامحدود پیام‌رسان ضعیف است. token bucket per-secret
این را محدود می‌کند.

دو بک‌اند:
  * ``InProcessTokenBucket`` — پیش‌فرض؛ برای یک نمونه یا LB sticky کافی است.
  * ``RedisTokenBucket``      — توزیع‌شده؛ برای چند نمونه پشت LB معمولی.
    با یک اسکریپت Lua اتمیک تخصیص توکن می‌دهد. ``redis`` یک وابستگی اختیاری
    است؛ اگر نصب نباشد یا اتصال نشد، factory به در-فرایندی برمی‌گردد (با هشدار).

انتخاب با کانفیگ: ``settings.api.rate_limit_redis_url`` خالی → در-فرایندی.
"""

from __future__ import annotations

import asyncio
import logging
import time
from typing import Any, Protocol

from sales_hub_messaging.config import ApiSettings

logger = logging.getLogger(__name__)


class RateLimiter(Protocol):
    """قرارداد محدودیت نرخ — ``allow(key)`` → True یعنی مجاز، False یعنی 429."""

    async def allow(self, key: str) -> bool: ...


# ------------------------------------------------------------------ in-process


class InProcessTokenBucket:
    """Token bucket ساده per-key (در-فرایندی).

    برای دفاع در برابر طوفان از یک راز مشخص کافی است؛ توزیع‌شده نیست.
    """

    def __init__(self, rps: int, burst: int) -> None:
        self._capacity = max(int(burst), 1)
        self._rate = max(float(rps), 0.0)
        self._tokens: dict[str, tuple[float, float]] = {}  # key -> (tokens, ts)
        self._lock = asyncio.Lock()

    async def allow(self, key: str) -> bool:
        if self._rate <= 0:
            return True
        now = time.monotonic()
        async with self._lock:
            tokens, ts = self._tokens.get(key, (self._capacity, now))
            tokens = min(self._capacity, tokens + (now - ts) * self._rate)
            if tokens >= 1.0:
                tokens -= 1.0
                self._tokens[key] = (tokens, now)
                return True
            self._tokens[key] = (tokens, now)
            return False

    def retry_after(self, key: str) -> float:
        """⭐ دور ۱۵: ثانیه تا آماده‌شدن توکن بعدی — برای هدر Retry-After پاسخ 429.

        خوانش best-effort بدون قفل (فقط اطلاع‌رسانی، نه تضمین اتمیک).
        """
        if self._rate <= 0:
            return 0.0
        tokens, _ts = self._tokens.get(key, (self._capacity, time.monotonic()))
        if tokens >= 1.0:
            return 0.0
        return max(0.0, (1.0 - tokens) / self._rate)


# --------------------------------------------------------------------- redis

# اسکریپت Lua اتمیک: تخصیص یک توکن با منطق refill بر اساس زمان مونوتونیک کلاینت.
#   KEYS[1] = هش bucket: {tokens, ts}
#   ARGV    = capacity, rate, now, cost(1)
#   بازگشت: 1 = مجاز، 0 = رد
_REDIS_BUCKET_LUA = """
local cap = tonumber(ARGV[1])
local rate = tonumber(ARGV[2])
local now = tonumber(ARGV[3])
local cost = tonumber(ARGV[4])
local tokens = tonumber(redis.call('HGET', KEYS[1], 't')) or cap
local last = tonumber(redis.call('HGET', KEYS[1], 'ts')) or now
local elapsed = now - last
if elapsed < 0 then elapsed = 0 end
tokens = math.min(cap, tokens + elapsed * rate)
local allowed = 0
if tokens >= cost then
  tokens = tokens - cost
  allowed = 1
end
redis.call('HSET', KEYS[1], 't', tokens, 'ts', now)
redis.call('EXPIRE', KEYS[1], math.max(60, math.floor(cap * 2)))
return allowed
"""


class RedisTokenBucket:
    """Token bucket توزیع‌شده با Redis + Lua اتمیک.

    اگر اتصال Redis قطع شود، ``allow`` یک‌بار به fallback (در-فرایندی)
    برمی‌گردد تا در دسترس‌بودن (availability) فدای correctness نشود؛ بعد از
    بازیابی اتصال، دوباره Redis استفاده می‌شود.
    """

    _KEY_PREFIX = "shm:rl:"

    def __init__(self, redis_client: Any, rps: int, burst: int) -> None:
        self._redis = redis_client
        self._capacity = max(int(burst), 1)
        self._rate = max(float(rps), 0.0)
        self._sha: str | None = None
        self._fallback = InProcessTokenBucket(rps, burst)

    async def allow(self, key: str) -> bool:
        if self._rate <= 0:
            return True
        # ⭐ رفع باگ: نسخهٔ قبلی time.monotonic() می‌فرستاد که epoch آن per-process
        # و تصادفی است. در چند نمونه، ts ذخیره‌شده در Redis با now نمونهٔ دیگر
        # غیرقابل‌مقایسه می‌شود → elapsed منفی/غول‌پیکر → bucket خراب. حالا
        # time.time() (wall-clock) مشترک بین همهٔ نمونه‌ها استفاده می‌شود.
        now = time.time()
        try:
            if self._sha is None:
                self._sha = await self._redis.script_load(_REDIS_BUCKET_LUA)
            res = await self._redis.evalsha(
                self._sha, 1, f"{self._KEY_PREFIX}{key}",
                self._capacity, self._rate, now, 1,
            )
            return int(res) == 1
        except Exception as exc:  # noqa: BLE001 — قطعی Redis نباید وب‌هوک را بشکند
            # ⭐ رفع باگ: SHA را باطل کنیم تا بعد از بازیابی اتصال یا SCRIPT FLUSH،
            # دوباره script_load شود. نسخهٔ قبلی SHA stale را نگه می‌داشت و برای
            # همیشه روی fallback در-فرایندی می‌ماند (auto-recovery نداشت).
            self._sha = None
            logger.warning(
                "rate-limit Redis در دسترس نیست (%s)؛ fallback در-فرایندی فعال شد",
                type(exc).__name__,
            )
            return await self._fallback.allow(key)


# --------------------------------------------------------------------- factory


async def build_rate_limiter(settings: ApiSettings) -> RateLimiter:
    """ساخت rate limiter بر اساس کانفیگ.

    * ``rate_limit_redis_url`` خالی → ``InProcessTokenBucket``.
    * غیر خالی → ``RedisTokenBucket`` (اگر lib ``redis`` موجود باشد)؛ در غیر این
      صورت با هشدار به در-فرایندی برمی‌گردد.
    """
    rps = settings.webhook_rate_limit_rps
    burst = settings.webhook_rate_limit_burst
    redis_url = getattr(settings, "rate_limit_redis_url", "") or ""
    if not redis_url:
        return InProcessTokenBucket(rps, burst)
    try:
        import redis.asyncio as aioredis  # type: ignore[import-not-found]
    except ImportError:
        logger.warning(
            "rate_limit_redis_url تنظیم شده ولی پکیج redis نصب نیست؛ "
            "fallback به در-فرایندی. نصب: pip install redis"
        )
        return InProcessTokenBucket(rps, burst)
    client = aioredis.from_url(redis_url)
    try:
        await client.ping()
    except Exception as exc:  # noqa: BLE001
        logger.warning(
            "اتصال Redis ناموفق (%s)؛ fallback به در-فرایندی rate limiter", exc
        )
        await client.aclose()
        return InProcessTokenBucket(rps, burst)
    logger.info("rate limiter توزیع‌شده با Redis فعال شد")
    return RedisTokenBucket(client, rps, burst)
