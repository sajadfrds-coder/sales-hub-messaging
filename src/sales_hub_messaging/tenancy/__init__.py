"""لایهٔ مستأجری (فاز R&D) — هر کاربر با API خودش و سرور پیام‌گستر خودش.

اجزا:
* ``store``      — مستأجران، کلیدهای API، اتصال‌های کانال و CRM رمزنگاری‌شده.
* ``adapters``   — ساخت/کش آداپتور اختصاصی هر (مستأجر، پلتفرم).
* ``crm``        — ساخت/کش گیت‌وی SOAP اختصاصی هر مستأجر.
"""

from sales_hub_messaging.tenancy.adapters import TenantAdapterRegistry, build_adapter
from sales_hub_messaging.tenancy.crm import TenantCrmResolver
from sales_hub_messaging.tenancy.store import (
    SYSTEM_TENANT_ID,
    ConnectionNotFound,
    Tenant,
    TenantNotFound,
)

__all__ = [
    "SYSTEM_TENANT_ID",
    "ConnectionNotFound",
    "Tenant",
    "TenantAdapterRegistry",
    "TenantCrmResolver",
    "TenantNotFound",
    "build_adapter",
]
