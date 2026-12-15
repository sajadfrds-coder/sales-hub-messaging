"""گیت‌وی فقط‌خواندنی پیام‌گستر — REST برای خواندن اشخاص/مخاطبین.

⭐ خواستهٔ کاربر: «سینک با پیام‌گستر فقط بخواند و هیچ‌جا به پیام‌گستر دست
نزند.» این گیت‌وی **ساختاری فقط‌خواندنی** است — هیچ متد نوشتن (ثبت یادداشت/
BusinessNote، SaveBusinessNote، create_note) وجود ندارد. مسیر SOAP که منحصراً
برای ``SaveBusinessNote`` بود به‌طور کامل حذف شده است.

آنچه باقی مانده (همه READ):
* ``find_persons`` / ``get_person`` — خواندن اشخاص (مبنای سینک مخاطبین)؛
* ``verify_connection`` — احراز هویت + GET /api + شمارش اشخاص (تأیید واقعی).

⚠️ قاعدهٔ طلایی (FR-036) همچنان برقرار است: خطای CRM هرگز باعث ارسال مجدد
پیام نمی‌شود — حالا بیش از پیش، چون هیچ مسیر نوشتنی وجود ندارد.
"""

from __future__ import annotations

import logging
from typing import Any

from sales_hub_messaging.config import CrmSettings
from sales_hub_messaging.crm.payamgostar_rest import (
    PayamgostarRestClient,
    PersonPage,
)
from sales_hub_messaging.domain.ports import CrmError, CrmGateway

logger = logging.getLogger(__name__)


class PayamgostarCrmGateway(CrmGateway):
    """گیت‌وی فقط‌خواندنی پیام‌گستر (REST) برای یک مستأجر.

    ساخت این گیت‌وی به ``base_url`` + ``username`` + ``password`` نیاز دارد
    (همان ورود CRM). هیچ قابلیت نوشتن در پیام‌گستر暴露 نیست.
    """

    def __init__(self, settings: CrmSettings) -> None:
        if not settings.base_url:
            raise ValueError(
                "برای اتصال فقط‌خواندنی به پیام‌گستر، base_url (REST) تنظیم شود. "
                "مثال: SHM_CRM__BASE_URL=https://crm.company.ir"
            )
        self._settings = settings
        self._rest = PayamgostarRestClient(
            base_url=settings.base_url,
            username=settings.username,
            password=settings.password,
            timeout_s=settings.timeout_s,
            verify_ssl=settings.verify_ssl,
            person_type_key=settings.person_type_key,
        )

    async def close(self) -> None:
        await self._rest.close()

    # --------------------------------------------------------- persons (read)

    async def find_persons(
        self,
        *,
        page_number: int = 1,
        page_size: int = 50,
        queries: list[dict[str, Any]] | None = None,
    ) -> PersonPage:
        """صفحهٔ اشخاص — مبنای سینک مخاطبین (فقط خواندن)."""
        try:
            return await self._rest.find_persons(
                page_number=page_number, page_size=page_size, queries=queries
            )
        except CrmError as exc:
            raise _restyle_read_error(exc) from exc

    async def get_person(self, person_id: str) -> dict[str, Any]:
        """جزئیات کامل یک شخص (PhoneContacts و…) — فقط خواندن."""
        try:
            return await self._rest.get_person(person_id)
        except CrmError as exc:
            raise _restyle_read_error(exc) from exc

    # ------------------------------------------------------------------ verify

    async def verify_connection(self) -> tuple[bool, str]:
        """تأیید «واقعی» اتصال فقط‌خواندنی: احراز هویت + GET /api + شمارش اشخاص.

        رفع باگ: نسخهٔ قبلی ``_rest.verify()`` را تا ۳ بار صدا می‌زد (auth +
        ping + find_persons هر بار) که هم پرهزینه بود و هم می‌توانست باعث
        قفل موقت حساب (403 — تلاش زیاد) شود. حالا نتیجهٔ اول یک‌بار محاسبه و
        reused می‌شود.
        """
        return await self._rest.verify()


def _restyle_read_error(exc: CrmError) -> CrmError:
    """پیام خطای خواندن اشخاص را برای زمینهٔ سینک شفاف‌تر می‌کند."""
    if exc.code == "crm_invalid_credentials":
        return CrmError(
            exc.code,
            "نام کاربری/رمز پیام‌گستر برای سینک مخاطبین معتبر نیست (401).",
            transient=False,
        )
    return exc
