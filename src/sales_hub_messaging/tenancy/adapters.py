"""Factory/Registry آداپتورهای «هر مستأجر» (فاز R&D).

هر مستأجر اعتبارنامه‌های خودش را وارد می‌کند (``tenancy.store``)؛ این ماژول
از همان پیکربندی رمزگشایی‌شده، آداپتور «اختصاصی همان مستأجر» را می‌سازد —
بدون هیچ تداخل بین مستأجران (توکن، proxy، سقف‌ها و نرخ ارسال مستقل).

معماری:
* ``build_adapter`` — ساخت stateless از dict پیکربندی (merge با پیش‌فرض‌های
  سراسری؛ مقادیر مستأجر همیشه برنده‌اند).
* ``TenantAdapterRegistry`` — کش (tenant, platform) → adapter با ساخت تنباً
  (lazy)؛ آداپتورهای MTProto فقط در اولین استفادهٔ واقعی start می‌شوند.
  ثبت مجدد اتصال توسط مستأجر → ``invalidate`` → ساخت تازه در claim بعدی.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any

import asyncpg

from sales_hub_messaging.config import Settings
from sales_hub_messaging.domain.enums import Channel
from sales_hub_messaging.domain.ports import (
    MessagingAdapter,
    PermanentSendError,
)
from sales_hub_messaging.net_guard import UrlValidationError, validate_outbound_url
from sales_hub_messaging.tenancy import store

logger = logging.getLogger(__name__)

# کلیدهای مربوط به «مقصد شبکه» که مستأجر می‌تواند تنظیم کند ولی باید از گارد
# SSRF عبور کنند (نه نقاط داخلی/خصوصی). بقیهٔ فیلدها فقط اعتبارنامه/سقف‌ها هستند.
_NET_FIELDS = ("base_url", "proxy", "note_endpoint")


def build_adapter(
    platform: Channel, config: dict[str, Any], defaults: Settings
) -> MessagingAdapter:
    """ساخت آداپتور از پیکربندی مستأجر.

    «پیش‌فرض‌های سراسری» (base_url و …) از Settings خوانده می‌شوند؛ فقط
    مقادیری که مستأجر وارد کرده (توکن، proxy، سقف‌ها …) جایگزین می‌شوند.
    خطای اعتبار ناقص → PermanentSendError (آیتم صف FAILED می‌شود، نه retry).
    """
    try:
        if platform is Channel.BALE:
            from sales_hub_messaging.adapters.bale import BaleAdapter

            s = _overlay(defaults.bale, config)
            if not s.token:
                raise _missing("token")
            return BaleAdapter(s)

        if platform is Channel.BALE_SAFIR:
            from sales_hub_messaging.adapters.bale_safir import BaleSafirAdapter

            s = _overlay(defaults.bale_safir, config)
            if not s.access_key or not s.bot_id:
                raise _missing("access_key و bot_id")
            return BaleSafirAdapter(s)

        if platform is Channel.SMSIR:
            from sales_hub_messaging.adapters.smsir import SmsIrAdapter

            s = _overlay(defaults.smsir, config)
            if not s.api_key or not s.line_number:
                raise _missing("api_key و line_number")
            return SmsIrAdapter(s)

        if platform is Channel.EITAA:
            from sales_hub_messaging.adapters.eitaa import EitaaAdapter

            s = _overlay(defaults.eitaa, config)
            if not s.token:
                raise _missing("token")
            return EitaaAdapter(s)

        if platform is Channel.RUBIKA:
            from sales_hub_messaging.adapters.rubika import RubikaAdapter

            s = _overlay(defaults.rubika, config)
            if not s.token:
                raise _missing("token")
            return RubikaAdapter(s)

        if platform is Channel.TELEGRAM_BOT:
            from sales_hub_messaging.adapters.telegram_bot import TelegramBotAdapter

            s = _overlay(defaults.telegram_bot, config)
            if not s.token:
                raise _missing("token")
            return TelegramBotAdapter(s)

        if platform is Channel.TELEGRAM_USER:
            from sales_hub_messaging.adapters.telegram_user import TelegramUserAdapter

            s = _overlay(defaults.telegram_user, config)
            if not (s.api_id and s.api_hash and s.session_string):
                raise _missing("api_id و api_hash و session_string")
            return TelegramUserAdapter(s)
    except PermanentSendError:
        raise
    except Exception as exc:  # پیکربندی بد مستأجر = خطای قطعی
        raise PermanentSendError(
            "tenant_adapter_build_failed",
            f"ساخت آداپتور {platform.value} از پیکربندی مستأجر ناموفق بود: {exc}",
        ) from exc
    raise PermanentSendError(
        "unsupported_platform", f"پلتفرم {platform} پشتیبانی نمی‌شود."
    )


def _missing(fields: str) -> PermanentSendError:
    return PermanentSendError(
        "tenant_credentials_incomplete",
        f"پیکربندی مستأگر ناقص است؛ فیلدهای الزامی: {fields}.",
    )


def _overlay(defaults: Any, config: dict[str, Any]) -> Any:
    """merge: مقادیر مستأجر برندهٔ پیش‌فرض‌های سراسری.

    قواعد:
      * ``None`` یعنی «تنظیم نشده» → همان پیش‌فرض.
      * رشتهٔ خالی (empty string) یعنی «تنظیم نشده» → همان پیش‌فرض (توکن/proxy/base_url).
      * سایر مقادیر falsy معتبر (``False``، ``0``) پذیرفته می‌شوند تا مستأجر
        بتواند مثلاً ``business_mode=False`` یا ``min_interval_s=0`` را صریح
        ارسال کند (رفع باگ: نسخهٔ قبلی همهٔ falsyها را دور می‌ریخت).
    کلیدهای ناشناخته نادیده گرفته می‌شوند (schema ثابت pydantic).
    """
    data = defaults.model_dump()
    for key in data:
        if key not in config:
            continue
        val = config[key]
        if val is None:
            continue
        if isinstance(val, str) and val == "":
            continue  # رشتهٔ خالی = «تنظیم نشده» برای فیلدهای متنی
        # ⭐ SSRF guard: base_url/proxy/note_endpoint از ورودی مستأجر فقط اگر به
        # یک مقصد عمومی معتبر اشاره کنند پذیرفته می‌شوند (نه localhost/metadata).
        if key in _NET_FIELDS and isinstance(val, str):
            try:
                validate_outbound_url(val, field=key)
            except UrlValidationError as exc:
                raise PermanentSendError(
                    "tenant_adapter_ssrf",
                    f"پیکربندی مستأجر نامعتبر است: {exc}",
                ) from exc
        data[key] = val
    return type(defaults).model_validate(data)


class TenantAdapterRegistry:
    """کش (tenant_id, platform) → adapter با ساخت تنباً از DB.

    ساخت آداپتور با قفل per-key محافظت می‌شود (double-checked): اگر چند
    کوروتین هم‌زمان اولین ارسالِ یک (مستأجر، پلتفرم) را پردازش کنند، فقط یکی
    آداپتور را می‌سازد/start می‌کند — ساخت دوتایی هم‌زمان یعنی دو اتصال
    MTProto/httpx باز که یکی از آن‌ها بدون بسته‌شدن نشت می‌کند.
    """

    def __init__(self, pool: asyncpg.Pool, settings: Settings) -> None:
        self._pool = pool
        self._settings = settings
        self._cache: dict[tuple[str, Channel], MessagingAdapter] = {}
        self._locks: dict[tuple[str, Channel], asyncio.Lock] = {}

    async def get(self, tenant_id: str, platform: Channel) -> MessagingAdapter:
        """آداپتور اختصاصی مستأجر؛ نبود اتصال = خطای قطعی (FAILED, نه retry)."""
        key = (tenant_id, platform)
        adapter = self._cache.get(key)
        if adapter is not None:
            return adapter
        lock = self._locks.get(key)
        if lock is None:
            lock = asyncio.Lock()
            self._locks[key] = lock
        async with lock:
            adapter = self._cache.get(key)  # double-check زیر قفل
            if adapter is not None:
                return adapter
            config = await store.get_connection_config(self._pool, tenant_id, platform)
            if config is None:
                raise PermanentSendError(
                    "tenant_channel_not_configured",
                    f"مستأجر برای پلتفرم {platform.value} اتصال فعالی ثبت نکرده است؛ "
                    "ابتدا از پنل/API اتصال را ثبت و verify کنید.",
                )
            adapter = build_adapter(platform, config, self._settings)
            await adapter.start()  # MTProto: اتصال lazy فقط در اولین استفادهٔ واقعی
            self._cache[key] = adapter
        logger.info(
            "tenant adapter built tenant=%s platform=%s",
            _short(tenant_id),
            platform.value,
        )
        return adapter

    async def invalidate(self, tenant_id: str, platform: Channel) -> None:
        """بازنویسی اتصال مستأجر → آداپتور قبلی دور ریخته می‌شود."""
        key = (tenant_id, platform)
        self._locks.pop(key, None)  # قفل تازه برای ساختِ بعدی
        adapter = self._cache.pop(key, None)
        if adapter is not None:
            try:
                await adapter.close()
            except Exception:  # بستن نباید invalidate را بشکند
                logger.warning("بستن آداپتور invalidated ناموفق بود", exc_info=True)

    async def close_all(self) -> None:
        for (tenant_id, platform), adapter in list(self._cache.items()):
            try:
                await adapter.close()
            except Exception:  # noqa: BLE001
                logger.warning(
                    "بستن آداپتور ناموفق tenant=%s platform=%s",
                    _short(tenant_id),
                    platform.value,
                )
            self._cache.pop((tenant_id, platform), None)
        self._locks.clear()


def _short(tenant_id: str) -> str:
    return tenant_id[:8]
