"""Resolver گیت‌وی CRM «هر مستأجر» (فاز R&D).

هر مستأگر سرور پیام‌گستر خودش را وارد می‌کند (WSDL + حساب سرویس). این
ماژول در ``CrmSyncWorker`` برای هر ردیف صف، گیت‌وی مربوط به «همان مستأجر»
را می‌سازد/کش می‌کند. اگر مستأجر CRM ثبت نکرده باشد و CRM سراسری هم
پیکربندی نشده باشد، خطا به‌عنوان NEEDS_REVIEW ثبت می‌شود — نه retry بی‌پایان.

⚠️ قاعدهٔ طلایی حفظ می‌شود: خطای CRM هرگز باعث ارسال مجدد پیام نمی‌شود؛
این resolver فقط «مقصد ثبت سابقه» را تعیین می‌کند.
"""

from __future__ import annotations

import asyncio
import logging

import asyncpg

from sales_hub_messaging.config import CrmSettings, Settings
from sales_hub_messaging.crm.payamgostar import PayamgostarCrmGateway
from sales_hub_messaging.domain.ports import CrmError, CrmGateway
from sales_hub_messaging.net_guard import UrlValidationError, validate_outbound_url
from sales_hub_messaging.tenancy import store
from sales_hub_messaging.tenancy.store import SYSTEM_TENANT_ID

logger = logging.getLogger(__name__)


class TenantCrmResolver:
    """(tenant_id) → CrmGateway با کش درون‌پردازشی."""

    def __init__(self, pool: asyncpg.Pool, settings: Settings) -> None:
        self._pool = pool
        self._settings = settings
        self._cache: dict[str, CrmGateway] = {}
        self._locks: dict[str, asyncio.Lock] = {}

    async def get(self, tenant_id: str) -> CrmGateway:
        """گیت‌وی CRM مستأجر؛ نبود پیکربندی = CrmError قطعی (NEEDS_REVIEW)."""
        gateway = self._cache.get(tenant_id)
        if gateway is not None:
            return gateway
        lock = self._locks.setdefault(tenant_id, asyncio.Lock())
        async with lock:
            gateway = self._cache.get(tenant_id)  # double-check under lock
            if gateway is not None:
                return gateway
            config = await store.get_crm_config(self._pool, tenant_id)
            if config is not None:
                # ⭐ رفع باگ SSRF: URLهای CRM مستأجر (base_url/wsdl_url/note_endpoint)
                # مستقیماً در PayamgostarCrmGateway می‌روند که با username/password
                # به آن نشانی درخواست می‌زند. بدون اعتبارسنجی، مستأجر می‌تواند
                # http://169.254.169.254 یا نشانی داخلی ثبت کند → سرور با اعتبار
                # به آن درخواست می‌زد (SSRF + نشت اعتبار). مسیر write (onboarding)
                # اعتبارسنجی می‌کند ولی این لایهٔ defense-in-depth در read است تا
                # ردیف‌های قدیمی/مستقیم-INSERTشده را هم بگیرد.
                for _f in ("base_url", "wsdl_url", "note_endpoint"):
                    _v = (config.get(_f) or "").strip()
                    if _v:
                        try:
                            validate_outbound_url(_v, field=_f)
                        except UrlValidationError as exc:
                            raise CrmError(
                                "crm_ssrf_blocked",
                                f"نشانی CRM مستأجر برای {_f} رد شد: {exc}. "
                                "نشانی داخلی/خصوصی مجاز نیست.",
                                transient=False,
                            ) from exc
                gateway = PayamgostarCrmGateway(
                    CrmSettings(
                        base_url=config.get("base_url", ""),
                        # ⭐ همهٔ فیلدها با .get خوانده شوند تا یک ردیف ناقص/در حال
                        # drift کل resolver را برای آن مستأجر کرش نکند.
                        username=config.get("username", ""),
                        password=config.get("password", ""),
                        verify_ssl=config.get("verify_ssl", True),
                        person_type_key=config.get("person_type_key", "person"),
                        timeout_s=self._settings.crm.timeout_s,
                        # ⭐ سینک سابقهٔ بله: فیلدهای نوشتنی per-tenant — مسیر/سبک
                        # ثبت یادداشت و کلیدهای سینک می‌توانند به‌ازای هر مستأجر
                        # متفاوت باشند (نصب‌های مختلف پیام‌گستر). اگر مستأجر
                        # تنظیم نکرده باشد، پیش‌فرض سراسری می‌آید.
                        write_back_enabled=config.get(
                            "write_back_enabled", self._settings.crm.write_back_enabled
                        ),
                        sync_channels=config.get(
                            "sync_channels", self._settings.crm.sync_channels
                        ),
                        sync_inbound_enabled=config.get(
                            "sync_inbound_enabled", self._settings.crm.sync_inbound_enabled
                        ),
                        wsdl_url=config.get("wsdl_url", ""),
                        api_mode=config.get("api_mode", self._settings.crm.api_mode),
                        note_endpoint=config.get("note_endpoint", ""),
                        crm_object_type_code=config.get("crm_object_type_code", ""),
                    )
                )
            elif tenant_id == SYSTEM_TENANT_ID and self._settings.crm.base_url:
                gateway = PayamgostarCrmGateway(self._settings.crm)
            else:
                raise CrmError(
                    "crm_not_configured",
                    f"مستأجر {tenant_id[:8]} پیکربندی CRM ثبت نکرده است؛ "
                    "از پنل/API (PUT /api/v1/me/crm-config) ثبت و verify کنید.",
                    transient=False,
                )
            self._cache[tenant_id] = gateway
            return gateway

    async def invalidate(self, tenant_id: str) -> None:
        gateway = self._cache.pop(tenant_id, None)
        self._locks.pop(tenant_id, None)
        if gateway is not None:
            try:
                await gateway.close()
            except Exception:
                logger.warning("بستن گیت‌وی CRM invalidated ناموفق بود", exc_info=True)

    async def close_all(self) -> None:
        for gateway in list(self._cache.values()):
            try:
                await gateway.close()
            except Exception:
                logger.warning("بستن گیت‌وی CRM ناموفق بود", exc_info=True)
        self._cache.clear()
        self._locks.clear()
