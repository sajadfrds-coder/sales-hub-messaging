"""Onboarding خودخدمت مستأجران (فاز R&D).

جریان کامل «هر کس با API خودش و سرور پیام‌گستر خودش وصل شود»:

    ۱) مدیر پلتفرم یک مستأجر می‌سازد (X-Internal-Token):
         POST /api/v1/tenants  →  tenant_id + api_key (یک‌بار نمایش)
    ۲) مستأجر اعتبارنامه‌های کانال‌های خودش را وارد می‌کند (X-API-Key):
         PUT  /api/v1/me/connections   →  ذخیرهٔ رمزنگاری‌شده + verify زنده
    ۳) مستأگر سرور پیام‌گستر خودش را وارد می‌کند (X-API-Key):
         PUT  /api/v1/me/crm-config    →  ذخیرهٔ رمزنگاری‌شده + verify واقعی
                                          (REST-first؛ SOAP پشتیبان)
    ۴) مستأگر مخاطبین پیام‌گستر خودش را سینک می‌کند (X-API-Key):
         POST /api/v1/me/crm/contacts/sync      → اشخاص + شماره‌ها → crm_contacts
         GET  /api/v1/me/crm/contacts            → فهرست/جست‌وجو
         POST /api/v1/me/crm/contacts/register   → آمادهٔ ارسال (کانال‌های شماره‌محور)
    ۵) مستأجر کمپین هوشمند خودش را اجرا می‌کند و سابقه در «CRM همان مستأجر»
       ثبت می‌شود.

امنیت:
* کلید API فقط به‌صورت sha256 ذخیره می‌شود؛ plaintext فقط هنگام صدور.
* اعتبارنامه‌های کانال و CRM با Fernet (MASTER_KEY) رمزنگاری می‌شوند.
* هیچ endpoint مقدار حساس را برنمی‌گرداند.
"""

from __future__ import annotations

import logging
from typing import Any

from fastapi import APIRouter, Depends, Header, HTTPException, Response, status

from sales_hub_messaging.config import CrmSettings, Settings
from sales_hub_messaging.crm.payamgostar import PayamgostarCrmGateway
from sales_hub_messaging.crm_sync.contacts import ContactSyncService
from sales_hub_messaging.domain.enums import Channel
from sales_hub_messaging.domain.ports import CrmError
from sales_hub_messaging.net_guard import UrlValidationError, validate_outbound_url
from sales_hub_messaging.sending import campaign, outbox
from sales_hub_messaging.tenancy import store
from sales_hub_messaging.tenancy.adapters import build_adapter
from sales_hub_messaging.tenancy.crm import TenantCrmResolver
from sales_hub_messaging.tenancy.store import Tenant

logger = logging.getLogger(__name__)

# ⭐ محافظت از قفل حساب پیام‌گستر: هر فراخوانی PUT /me/crm-config یک verify
# زنده (auth واقعی) می‌زند. اگر رمز اشتباه باشد یا کاربر پشت‌سرهم retry کند،
# پیام‌گستر حساب را بعد از چند تلاش قفل می‌کند (403). این cooldown در-فرآیندی
# (per-tenant) حداقل فاصلهٔ بین verifyها را نگه می‌دارد.
# ⚠️ تک‌پردازسه‌ای است؛ برای چند worker به Redis/DB-based limiter نیاز است.
_VERIFY_COOLDOWN_S = 15.0
_VERIFY_CREDFAIL_COOLDOWN_S = 60.0  # خطای اعتبار → backoff طولانی‌تر
_last_verify_at: dict[str, float] = {}
_last_verify_credfail_at: dict[str, float] = {}


def _verify_cooldown_remaining(tenant_id: str) -> float:
    """ثانیهٔ باقی‌مانده تا مجاز بودن verify بعدی؛ 0 یعنی اکنون مجاز است."""
    import time

    now = time.monotonic()
    cf = _last_verify_credfail_at.get(tenant_id)
    if cf is not None and now - cf < _VERIFY_CREDFAIL_COOLDOWN_S:
        return _VERIFY_CREDFAIL_COOLDOWN_S - (now - cf)
    last = _last_verify_at.get(tenant_id)
    if last is not None and now - last < _VERIFY_COOLDOWN_S:
        return _VERIFY_COOLDOWN_S - (now - last)
    return 0.0


def _mark_verify_done(tenant_id: str, credentials_failed: bool) -> None:
    """ثبت زمان verify پس از اجرا؛ اگر اعتبار رد شده backoff طولانی‌تر."""
    import time

    now = time.monotonic()
    _last_verify_at[tenant_id] = now
    if credentials_failed:
        _last_verify_credfail_at[tenant_id] = now


def build_onboarding_router(
    pool: Any, settings: Settings, require_internal_token: Any
) -> APIRouter:
    """ساخت router onboarding — به app اصلی متصل می‌شود.

    ``require_internal_token`` همان dependency توکن مدیر پلتفرم است که در
    ``api.app`` تعریف شده (تکرار منطق احراز هویت در دو جا ممنوع).
    """
    router = APIRouter(prefix="/api/v1", tags=["tenancy"])

    async def require_tenant(
        x_api_key: str | None = Header(default=None, alias="X-API-Key"),
    ) -> Tenant:
        """احراز هویت مستأجر با کلید API خودش."""
        if not x_api_key:
            raise HTTPException(
                status.HTTP_401_UNAUTHORIZED, "هدر X-API-Key الزامی است"
            )
        try:
            return await store.authenticate_api_key(pool, x_api_key)
        except store.TenantNotFound as exc:
            raise HTTPException(status.HTTP_401_UNAUTHORIZED, str(exc)) from exc

    # -------------------------------------------------- مدیر پلتفرم (admin)

    @router.post(
        "/tenants",
        status_code=201,
        summary="ساخت مستأجر جدید (مدیر پلتفرم) و صدور اولین کلید API",
    )
    async def create_tenant(
        body: dict[str, Any], _: None = Depends(require_internal_token)
    ) -> dict[str, Any]:
        display_name = str(body.get("display_name") or "").strip()
        if not display_name:
            raise HTTPException(422, "display_name الزامی است")
        try:
            tenant, api_key = await store.create_tenant(
                pool,
                display_name=display_name,
                slug=body.get("slug"),
            )
        except ValueError as exc:
            raise HTTPException(status.HTTP_409_CONFLICT, str(exc)) from exc
        # ⚠️ plaintext کلید فقط همین یک‌بار برمی‌گردد؛ در DB فقط sha256 است.
        return {
            "tenant_id": tenant.id,
            "slug": tenant.slug,
            "display_name": tenant.display_name,
            "api_key": api_key,
            "warning": "این کلید فقط یک‌بار نمایش داده می‌شود؛ آن را ذخیره کنید.",
        }

    @router.get("/tenants", summary="فهرست مستأجران (مدیر پلتفرم)")
    async def list_tenants(_: None = Depends(require_internal_token)) -> dict[str, Any]:
        tenants = await store.list_tenants(pool)
        return {
            "tenants": [
                {
                    "id": t.id,
                    "slug": t.slug,
                    "display_name": t.display_name,
                    "status": t.status,
                }
                for t in tenants
            ]
        }

    @router.post(
        "/tenants/{tenant_id}/api-keys",
        status_code=201,
        summary="صدور کلید API جدید برای مستأجر (مدیر پلتفرم)",
    )
    async def issue_key(
        tenant_id: str,
        body: dict[str, Any],
        _: None = Depends(require_internal_token),
    ) -> dict[str, Any]:
        try:
            await store.get_tenant(pool, tenant_id)
        except store.TenantNotFound as exc:
            raise HTTPException(404, str(exc)) from exc
        key = await store.issue_api_key(
            pool, tenant_id, label=str(body.get("label") or "manual")
        )
        return {"api_key": key, "warning": "این کلید فقط یک‌بار نمایش داده می‌شود."}

    # ------------------------------------------------ مستأجر: اتصال کانال‌ها

    @router.put(
        "/me/connections",
        summary="ثبت/به‌روزرسانی اعتبارنامهٔ یک کانال + verify زنده",
    )
    async def upsert_connection(
        body: dict[str, Any], tenant: Tenant = Depends(require_tenant)
    ) -> dict[str, Any]:
        try:
            platform = Channel(str(body["platform"]))
        except (KeyError, ValueError) as exc:
            raise HTTPException(422, "platform نامعتبر است") from exc
        credentials = body.get("credentials") or {}
        if not isinstance(credentials, dict) or not credentials:
            raise HTTPException(422, "credentials (object) الزامی است")

        connection_id = await store.upsert_connection(
            pool,
            tenant.id,
            platform,
            credentials,
            display_name=body.get("display_name"),
        )

        # verify زنده: آداپتور واقعی از «همان پیکربندی» ساخته می‌شود و
        # متد بدون-هزینهٔ رسمی آن کانال (getMe و…) صدا زده می‌شود.
        ok, detail = False, ""
        try:
            adapter = build_adapter(platform, credentials, settings)
            try:
                ok, detail = await adapter.verify_credentials()
            finally:
                await adapter.close()
        except Exception as exc:  # noqa: BLE001 — خطای پیکربندی = DEGRADED
            ok, detail = False, f"ساخت/تست آداپتور ناموفق بود: {exc}"
        await store.mark_connection_verified(pool, connection_id, ok=ok, detail=detail)
        return {
            "connection_id": connection_id,
            "platform": platform.value,
            "verified": ok,
            "detail": detail,
        }

    @router.get("/me/connections", summary="فهرست اتصال‌های کانال من")
    async def list_my_connections(
        tenant: Tenant = Depends(require_tenant),
    ) -> dict[str, Any]:
        return {"connections": await store.list_connections(pool, tenant.id)}

    @router.delete("/me/connections/{platform}", summary="غیرفعال‌سازی یک کانال من")
    async def disable_my_connection(
        platform: str, tenant: Tenant = Depends(require_tenant)
    ) -> dict[str, Any]:
        try:
            await store.disable_connection(pool, tenant.id, Channel(platform))
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from exc
        except store.ConnectionNotFound as exc:
            raise HTTPException(404, str(exc)) from exc
        return {"disabled": platform}

    # ---------------------------------------------- مستأجر: سرور پیام‌گستر

    @router.put(
        "/me/crm-config",
        summary="ثبت/به‌روزرسانی سرور پیام‌گستر خودم + verify واقعی (سینک سابقهٔ بله)",
    )
    async def upsert_crm(
        body: dict[str, Any], tenant: Tenant = Depends(require_tenant)
    ) -> dict[str, Any]:
        base_url = str(body.get("base_url") or "").strip().rstrip("/")
        wsdl_url = str(body.get("wsdl_url") or "").strip()
        username = str(body.get("username") or "").strip()
        password = str(body.get("password") or "")
        api_mode = str(body.get("api_mode") or "auto").strip() or "auto"
        # ⭐ سینک «سابقهٔ بله»: ثبت BusinessNote در پروندهٔ مشتری فعال است —
        # REST-first (note/create خودکار تشخیص داده می‌شود) و SOAP پشبان برای
        # نصب‌های قدیمی (wsdl_url). این فیلدها مسیرِ ثبت سابقه را تعیین می‌کنند.
        if not base_url:
            raise HTTPException(
                422,
                "base_url (REST — مثال https://crm.mycompany.ir) الزامی است؛ "
                "برای نصب‌های قدیمی بدون REST-note، wsdl_url را هم برای fallback "
                "SOAP ثبت کنید.",
            )
        if not (username and password):
            raise HTTPException(
                422, "username و password الزامی‌اند (همان حساب ورود به CRM)"
            )
        # ⭐ SSRF guard: مستأجر نمی‌تواند CRM را به سمت نقاط داخلی هدایت کند.
        for _f, _v in (("base_url", base_url), ("wsdl_url", wsdl_url)):
            if _v:
                try:
                    validate_outbound_url(_v, field=_f)
                except UrlValidationError as exc:
                    raise HTTPException(422, str(exc)) from exc
        crm_object_type_code = str(body.get("crm_object_type_code") or "")
        # ⭐ verify_ssl از ورودی مستأجر نادیده گرفته می‌شود؛ TLS همیشه اجباری است
        # تا یک attacker نتواند اعتبارنامهٔ CRM را در مسیر MITM کند. فقط در حالت
        # توسعه (SHM_ALLOW_PRIVATE_NET) پیام راهنما می‌دهیم.
        if bool(body.get("verify_ssl", True)) is False:
            logger.warning(
                "tenant=%s verify_ssl=False نادیده گرفته شد (TLS اجباری)",
                tenant.id,
            )
        verify_ssl = True
        note_endpoint = str(body.get("note_endpoint") or "").strip()
        if note_endpoint:
            try:
                validate_outbound_url(note_endpoint, field="note_endpoint")
            except UrlValidationError as exc:
                raise HTTPException(422, str(exc)) from exc
        person_type_key = str(body.get("person_type_key") or "").strip() or "person"
        await store.upsert_crm_config(
            pool,
            tenant.id,
            base_url=base_url,
            wsdl_url=wsdl_url,
            username=username,
            password=password,
            crm_object_type_code=crm_object_type_code,
            api_mode=api_mode,
            verify_ssl=verify_ssl,
            note_endpoint=note_endpoint,
            person_type_key=person_type_key,
        )
        gateway = PayamgostarCrmGateway(
            CrmSettings(
                base_url=base_url,
                username=username,
                password=password,
                verify_ssl=verify_ssl,
                person_type_key=person_type_key,
                timeout_s=settings.crm.timeout_s,
                # مسیر ثبت سابقه (بله) — همان چیزی که worker استفاده می‌کند
                wsdl_url=wsdl_url,
                api_mode=api_mode,
                note_endpoint=note_endpoint,
                crm_object_type_code=crm_object_type_code,
            )
        )
        # verify واقعی: auth + فراخوانی زنده + شمارش اشخاص (REST → SOAP پشبان).
        # ⭐ cooldown per-tenant: اگر verify اخیراً زده شده، شبکه را نمی‌زنیم تا
        # پیام‌گستر با تلاش‌های زیاد حساب را قفل نکند. پیکربندی ذخیره شده ولی
        # وضعیت UNVERIFIED می‌ماند تا بعد از cooldown دوباره تلاش کند.
        ok, detail = False, ""
        wait = _verify_cooldown_remaining(tenant.id)
        if wait > 0:
            ok, detail = False, (
                f"تأیید اتصال هم‌اکنون مجاز نیست؛ {wait:.0f} ثانیه دیگر تلاش کنید "
                "(cooldown برای جلوگیری از قفل حساب پیام‌گستر). پیکربندی ذخیره شد."
            )
            await gateway.close()
        else:
            cred_fail = False
            try:
                ok, detail = await gateway.verify_connection()
            except CrmError as exc:
                ok, detail = False, f"verify ناموفق: {exc}"
                cred_fail = exc.code in ("crm_invalid_credentials", "crm_account_locked")
            except Exception as exc:  # noqa: BLE001 — خطای ساخت آداپتور/شبکه
                ok, detail = False, f"verify ناموفق: {exc}"
            finally:
                await gateway.close()
            _mark_verify_done(tenant.id, cred_fail)
        await store.mark_crm_verified(pool, tenant.id, ok=ok, detail=detail)
        return {"verified": ok, "detail": detail}

    @router.get("/me/crm-config", summary="وضعیت سرور پیام‌گستر من (بدون رمزها)")
    async def get_my_crm(tenant: Tenant = Depends(require_tenant)) -> dict[str, Any]:
        view = await store.get_crm_status(pool, tenant.id)
        if view is None:
            raise HTTPException(404, "پیکربندی CRM هنوز ثبت نشده است")
        return view

    # ----------------------------------- مستأجر: سینک مخاطبین پیام‌گستر

    @router.post(
        "/me/crm/contacts/sync",
        summary="سینک اشخاص پیام‌گستر من (خواندن شماره‌ها/مخاطبین → crm_contacts)",
    )
    async def sync_my_crm_contacts(
        body: dict[str, Any] | None = None, tenant: Tenant = Depends(require_tenant)
    ) -> dict[str, Any]:
        body = body or {}
        try:
            # ⭐ سقف سخت (محافظت از پیام‌گستر): max_contacts ≤ 5000 و page_size
            # ≤ 100 — یک درخواست نتواند صدها find_persons بکشد (DoS/قفل حساب).
            max_contacts = max(1, min(int(body.get("max_contacts", 2000)), 5000))
            page_size = max(1, min(int(body.get("page_size", 50)), 100))
        except (TypeError, ValueError) as exc:
            raise HTTPException(422, "max_contacts/page_size باید عدد باشد") from exc
        service = ContactSyncService(pool, TenantCrmResolver(pool, settings))
        try:
            result = await service.sync(
                tenant.id, max_contacts=max_contacts, page_size=page_size
            )
        except CrmError as exc:
            # خطای موقتِ سرور پیام‌گستر → 502؛ خطای پیکربندی/اعتبار → 400
            code = 502 if exc.transient else 400
            raise HTTPException(code, f"سینک مخاطبین پیام‌گستر ناموفق: {exc}") from exc
        return result

    @router.get("/me/crm/contacts", summary="فهرست/جست‌وجوی مخاطبین سینک‌شدهٔ من")
    async def list_my_crm_contacts(
        q: str = "",
        limit: int = 50,
        offset: int = 0,
        tenant: Tenant = Depends(require_tenant),
    ) -> dict[str, Any]:
        return await store.list_crm_contacts(
            pool, tenant.id, q=q, limit=limit, offset=offset
        )

    @router.get(
        "/me/crm/contacts/{contact_id}", summary="جزئیات یک مخاطب سینک‌شدهٔ من"
    )
    async def get_my_crm_contact(
        contact_id: str, tenant: Tenant = Depends(require_tenant)
    ) -> dict[str, Any]:
        view = await store.get_crm_contact(pool, tenant.id, contact_id)
        if view is None:
            raise HTTPException(404, "مخاطب یافت نشد")
        return view

    @router.post(
        "/me/crm/contacts/register",
        summary=(
            "ثبت مخاطبین سینک‌شده به‌عنوان مقصد ارسال "
            "(فقط کانال‌های شماره‌محور: سفیر بله، تلگرام MTProto)"
        ),
    )
    async def register_my_crm_contacts(
        body: dict[str, Any], tenant: Tenant = Depends(require_tenant)
    ) -> dict[str, Any]:
        try:
            platforms = [Channel(p) for p in body.get("platforms", [])]
        except ValueError as exc:
            raise HTTPException(422, f"platform نامعتبر: {exc}") from exc
        if not platforms:
            raise HTTPException(422, "platforms (آرایه) الزامی است")
        auto_consent = bool(body.get("auto_consent", False))
        try:
            limit = max(1, min(int(body.get("limit", 500)), 5000))
        except (TypeError, ValueError) as exc:
            raise HTTPException(422, "limit باید عدد باشد") from exc
        service = ContactSyncService(pool, TenantCrmResolver(pool, settings))
        try:
            registered = await service.register_for_sending(
                tenant.id, platforms, auto_consent=auto_consent, limit=limit
            )
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from exc
        return {
            "registered": registered,
            "auto_consent": auto_consent,
            "note": (
                "ثبت مخاطب «اجازهٔ ارسال» نیست؛ برای ارسال، رضایت (consent) لازم است."
                if not auto_consent
                else "رضایت GRANTED برای این مخاطبین خودکار ثبت شد (تصمیم مستأجر)."
            ),
        }

    # -------------------------------- مستأجر: کمپین هوشمند (مسیریابی خودکار)

    @router.post(
        "/me/campaigns",
        status_code=202,
        summary=(
            "کمپین هوشمند: ارسال به مخاطبین CRM من با انتخاب خودکار کانال "
            "(بات اگر استارت کرده؛ وگرنه پیامک + لینک استارت)"
        ),
    )
    async def create_my_campaign(
        body: dict[str, Any],
        response: Response,
        idempotency_key: str = Header(alias="Idempotency-Key"),
        tenant: Tenant = Depends(require_tenant),
    ) -> dict[str, Any]:
        try:
            spec = campaign.parse_campaign_body(body)
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from exc
        try:
            result = await campaign.create_campaign(
                pool,
                tenant_id=tenant.id,
                idempotency_key=f"{tenant.id}:{idempotency_key}",
                spec=spec,
            )
        except outbox.InvalidTargetError as exc:
            raise HTTPException(409, str(exc)) from exc
        if not result["created"]:
            response.status_code = status.HTTP_200_OK
        return result

    # -------------------------------- مستأجر: ارسال به یک مخاطب خاص

    @router.post(
        "/me/send-single",
        status_code=202,
        summary="ارسال پیام به یک مخاطب خاص با crm_person_id (رفع باگ «همیشه به یک نفر»)",
    )
    async def send_single(
        body: dict[str, Any],
        response: Response,
        idempotency_key: str = Header(alias="Idempotency-Key"),
        tenant: Tenant = Depends(require_tenant),
    ) -> dict[str, Any]:
        crm_person_id = str(body.get("crm_person_id") or "").strip()
        message_text = str(body.get("message_text") or "").strip()
        if not crm_person_id:
            raise HTTPException(422, "crm_person_id الزامی است")
        if not message_text:
            raise HTTPException(422, "message_text الزامی است")
        auto_consent = bool(body.get("auto_consent", False))
        try:
            bot_channel = Channel(str(body.get("bot_platform") or "bale"))
            sms_channel = Channel(str(body.get("sms_platform") or "bale_safir"))
        except ValueError as exc:
            raise HTTPException(422, f"platform نامعتبر: {exc}") from exc
        try:
            result = await campaign.send_to_single_contact(
                pool,
                tenant_id=tenant.id,
                idempotency_key=f"{tenant.id}:{idempotency_key}",
                crm_person_id=crm_person_id,
                message_text=message_text,
                bot_channel=bot_channel,
                sms_channel=sms_channel,
                auto_consent=auto_consent,
            )
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from exc
        except outbox.InvalidTargetError as exc:
            raise HTTPException(409, str(exc)) from exc
        if not result["created"]:
            response.status_code = status.HTTP_200_OK
        return result

    # -------------------------------- مستأجر: وب‌هوک استارت ربات

    @router.post(
        "/me/connections/{platform}/webhook",
        summary=(
            "ساخت/بازگرداندن URL وب‌هوک استارت ربات من "
            "(bale / telegram_bot) — با setWebhook زنده اگر public_base_url تنظیم شده باشد"
        ),
    )
    async def setup_my_webhook(
        platform: str, tenant: Tenant = Depends(require_tenant)
    ) -> dict[str, Any]:
        try:
            channel = Channel(platform)
        except ValueError as exc:
            raise HTTPException(422, "platform نامعتبر است") from exc
        if channel not in (Channel.BALE, Channel.TELEGRAM_BOT):
            raise HTTPException(
                422, "وب‌هوک استارت فقط برای کانال‌های bale و telegram_bot معنا دارد."
            )
        try:
            secret, _ = await store.set_webhook_secret(pool, tenant.id, channel)
        except store.ConnectionNotFound as exc:
            raise HTTPException(404, str(exc)) from exc

        base = settings.api.public_base_url.rstrip("/")
        url = (
            f"{base}/api/v1/webhooks/{channel.value}/{secret}"
            if settings.api.public_base_url
            else None
        )

        registered = False
        detail = (
            "SHM_API__PUBLIC_BASE_URL تنظیم نشده؛ URL ساخته شد اما setWebhook "
            "خودکار انجام نشد — آن را از BotFather/زیرساخت خودتان set کنید."
        )
        if url:
            # setWebhook زنده با همان اعتبارنامهٔ اتصال
            config = await store.get_connection_config(pool, tenant.id, channel)
            if config:
                try:
                    adapter = build_adapter(channel, config, settings)
                    try:
                        registered, detail = await adapter.set_webhook(url)
                    finally:
                        await adapter.close()
                except Exception as exc:  # noqa: BLE001
                    detail = f"ساخت/تست آداپتور ناموفق بود: {exc}"
        return {
            "platform": channel.value,
            "webhook_url": url or f"/api/v1/webhooks/{channel.value}/{secret}",
            "registered": registered,
            "detail": detail,
            "note": (
                "روی لینک استارت پیامک‌ها کلیک شود، /start با ref_code به این "
                "URL می‌آید و chat_id کاربر خودکار به مشتری CRM متصل می‌شود."
            ),
        }

    # ------------------------------------- مستأجر: مشتریان و رضایت (scoped)

    @router.post(
        "/me/contacts",
        status_code=201,
        summary="ثبت شناسهٔ ارتباطی مشتری در کانال من",
    )
    async def register_my_contact(
        body: dict[str, Any], tenant: Tenant = Depends(require_tenant)
    ) -> dict[str, Any]:
        try:
            platform = Channel(body["platform"])
        except (KeyError, ValueError) as exc:
            raise HTTPException(422, "platform نامعتبر است") from exc
        handle = str(body.get("handle") or "").strip()
        if not handle:
            raise HTTPException(422, "handle الزامی است")
        crm_identity_id_raw = body.get("crm_identity_id")
        if crm_identity_id_raw is None:
            raise HTTPException(422, "crm_identity_id الزامی است")
        crm_identity_id = str(crm_identity_id_raw).strip()
        if not crm_identity_id:
            raise HTTPException(422, "crm_identity_id نمی‌تواند خالی باشد")
        contact_id = await outbox.register_contact(
            pool,
            crm_identity_id=crm_identity_id,
            platform=platform,
            handle=handle,
            handle_type=body.get("handle_type") or _default_handle_type(platform),
            source=body.get("source", "tenant_api"),
            verify=bool(body.get("verify", False)),
            tenant_id=tenant.id,
        )
        return {"contact_id": contact_id}

    @router.post(
        "/me/contacts/{contact_id}/consent",
        summary="ثبت رضایت/لغو مشتری (Start / اجازه / بلوک)",
    )
    async def my_contact_consent(
        contact_id: str,
        body: dict[str, Any],
        tenant: Tenant = Depends(require_tenant),
    ) -> dict[str, Any]:
        from sales_hub_messaging.domain.enums import ConsentEventType

        try:
            event = ConsentEventType(body["action"])
        except (KeyError, ValueError) as exc:
            raise HTTPException(422, "action باید grant|revoke|started|block باشد") from exc
        if not await _contact_belongs_to_tenant(pool, tenant.id, contact_id):
            raise HTTPException(404, "مقصد یافت نشد")
        await outbox.record_consent(pool, contact_id, event, body.get("source"))
        return {"contact_id": contact_id, "consent": event.value}

    return router


async def _contact_belongs_to_tenant(pool: Any, tenant_id: str, contact_id: str) -> bool:
    async with pool.acquire() as conn:
        return await conn.fetchval(
            "SELECT 1 FROM customer_messenger_contacts WHERE id=$1 AND tenant_id=$2",
            contact_id,
            tenant_id,
        ) is not None


def _default_handle_type(platform: Channel) -> str:
    return {
        Channel.BALE_SAFIR: "phone",
        Channel.SMSIR: "phone",
        Channel.RUBIKA: "user_guid",
        Channel.TELEGRAM_USER: "phone",
    }.get(platform, "chat_id")
