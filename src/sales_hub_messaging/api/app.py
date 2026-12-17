"""API داخلی Sales Hub Messaging — قرارداد عملیات ارسال (بخش ۱۱ سند SRS).

این API «لانچر» است و مستقیماً API پیام‌رسان‌ها را expose نمی‌کند؛ همهٔ
endpointها زیر ``/api/v1`` و پشت هدر ``X-Internal-Token`` هستند (در صورت
پیکربندی). اجرای نمونه:

    uvicorn sales_hub_messaging.api.app:build_app --factory --port 8080
"""

from __future__ import annotations

import json
import logging
import secrets
import time
import uuid
from importlib.metadata import PackageNotFoundError
from importlib.metadata import version as _pkg_version
from pathlib import Path
from typing import Any

from fastapi import Depends, FastAPI, Header, HTTPException, Response, status
from fastapi.exceptions import RequestValidationError
from fastapi.openapi.utils import get_openapi
from fastapi.responses import HTMLResponse, JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

from sales_hub_messaging import metrics as _metrics
from sales_hub_messaging import security
from sales_hub_messaging.api.onboarding import build_onboarding_router
from sales_hub_messaging.api.webhooks import build_webhook_router
from sales_hub_messaging.config import Settings
from sales_hub_messaging.crm_sync import backfill
from sales_hub_messaging.domain.enums import Channel, ConsentEventType
from sales_hub_messaging.logging_json import request_id_var
from sales_hub_messaging.rate_limit import InProcessTokenBucket
from sales_hub_messaging.sending import campaign, outbox
from sales_hub_messaging.tenancy.store import SYSTEM_TENANT_ID, TenantNotFound, authenticate_api_key
from sales_hub_messaging.ttl_cache import TTLCache

logger = logging.getLogger(__name__)

# ⭐ دور ۱۳: قرارداد خطای یکپارچه — کد پایدار ماشینی + پیام فارسی انسانی.
# کلاینت روی ``error.code`` شاخه می‌زند (بدون پارس متن)؛ ``detail`` هم برای
# سازگاری رو به عقب حفظ می‌شود؛ ``request_id`` برای پیگیری با پشتیبانی.
_STATUS_CODES: dict[int, str] = {
    400: "bad_request",
    401: "unauthorized",
    403: "forbidden",
    404: "not_found",
    405: "method_not_allowed",
    409: "conflict",
    413: "payload_too_large",
    422: "validation_error",
    429: "rate_limited",
    500: "internal_error",
    503: "unavailable",
}
_DEFAULT_MESSAGES: dict[int, str] = {
    404: "مسیر درخواستی یافت نشد",
    405: "متد HTTP برای این مسیر مجاز نیست",
    422: "اعتبارسنجی ورودی ناموفق — فیلدهای خطا در error.fields",
    500: "خطای داخلی سرور — درخواست با request_id به پشتیبانی گزارش شود",
    503: "سرویس موقتاً آماده نیست — کمی بعد دوباره تلاش کنید",
}
# متن‌های پیش‌فرض انگلیسی Starlette — باید به پیام فارسی استاندارد برسند نه pass-through
_ENGLISH_DEFAULT_DETAILS = {"Not Found", "Method Not Allowed", "Internal Server Error"}


def _error_body(
    status_code: int, detail: object, request_id: str, fields: list[dict] | None = None
) -> dict[str, object]:
    error: dict[str, object] = {
        "code": _STATUS_CODES.get(status_code, "error"),
        "message": (
            detail
            if isinstance(detail, str) and detail
            else _DEFAULT_MESSAGES.get(status_code, "خطای پردازش درخواست")
        ),
    }
    if fields:
        error["fields"] = fields
    body: dict[str, object] = {
        "ok": False,
        "error": error,
        # سازگاری رو به عقب: کلاینت‌های قدیمی ``detail`` می‌خوانند.
        "detail": (
            detail if isinstance(detail, (str, list))
            else _DEFAULT_MESSAGES.get(status_code, "خطا")
        ),
        "request_id": request_id,
    }
    return body


def _package_version() -> str:
    """نسخهٔ محصول — منبع حقیقت: pyproject.toml مخزن (⭐ دور ۱۵ رفع).

    ⚠ باگ قبلی: metadata پکیج نصب‌شده خوانده می‌شد؛ در استقرارهایی که پکیج
    نصب‌شده از مخزن قدیمی‌تر بود (اینجا: 1.1.0)، API نسخهٔ غلط گزارش می‌داد.
    حالا pyproject اول؛ metadata فقط fallback وقتی مخزن در دسترس نیست.
    """
    try:
        import tomllib as _tl

        text = Path("pyproject.toml").read_text(encoding="utf-8")
        version = _tl.loads(text)["project"]["version"]
        if isinstance(version, str) and version:
            return version
    except (FileNotFoundError, KeyError, OSError):
        pass
    try:
        return _pkg_version("sales-hub-messaging")
    except PackageNotFoundError:
        return "0.0.0-dev"


def _token_matches(provided: str | None, expected: str) -> bool:
    """مقایسهٔ ثابت‌زمانی توکن برای جلوگیری از timing attack."""
    return bool(provided) and secrets.compare_digest(provided, expected)


def _scope_header(scope: dict[str, Any], name: bytes) -> str | None:
    """خواندن یک هدر از ASGI scope (بدون وابستگی به کلاس Headers)."""
    for key, value in scope.get("headers") or []:
        if key == name:
            return value.decode("latin-1")
    return None


class SecurityHeadersMiddleware:
    """⭐ دور ۱۵: هدرهای امنیتی پایه روی همهٔ پاسخ‌های HTTP.

    * ``X-Content-Type-Options: nosniff`` — جلوگیری از MIME-sniffing.
    * ``Referrer-Policy: no-referrer`` — نشت URL (که راز وب‌هوک در مسیر دارد)
      به سایت‌های بیرونی ممنوع.
    * ``Cache-Control: no-store`` — پاسخ API (حاوی دادهٔ مشتری) کش‌شدنی نیست.
    """

    def __init__(self, app: Any) -> None:
        self.app = app

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        async def send_with_headers(message: dict[str, Any]) -> None:
            if message["type"] == "http.response.start":
                headers = list(message.setdefault("headers", []))
                headers += [
                    (b"x-content-type-options", b"nosniff"),
                    (b"referrer-policy", b"no-referrer"),
                    (b"cache-control", b"no-store"),
                ]
                message["headers"] = headers
            await send(message)

        await self.app(scope, receive, send_with_headers)


class RequestContextMiddleware:
    """⭐ دور ۱۲: correlation ID + متریک تأخیر API — middleware خالص ASGI.

    * ``X-Request-ID`` ورودی پذیرفته وگرنه تولید می‌شود؛ در پاسخ echo می‌شود و
      برای همهٔ لاگ‌های همان درخواست (``request_id_var``) در دسترس است — ردیابی
      سرتاسری در لاگ ساخت‌یافته بدون جست‌وجوی دستی.
    * تأخیر هر درخواست در ``shm_api_request_duration_seconds`` ثبت می‌شود؛
      برچسب مسیر فقط endpointهای شناخته‌شده (محدود و کم‌کاردینالیتی) است؛
      مسیرهای ناشناخته (۴۰۴ و اسکن) تحت ``unmatched`` تجمیع می‌شوند تا
      مهاجم با مسیرهای تصادفی نتواند سری‌های Prometheus را منفجر کند.
    """

    def __init__(self, app: Any) -> None:
        self._app = app

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return
        rid = _scope_header(scope, b"x-request-id") or uuid.uuid4().hex[:12]
        token = request_id_var.set(rid)
        t0 = time.perf_counter()
        status_holder = {"status": 500}

        async def _send_wrapper(message: dict[str, Any]) -> None:
            if message["type"] == "http.response.start":
                status_holder["status"] = message["status"]
                headers = list(message.get("headers") or [])
                headers.append((b"x-request-id", rid.encode("latin-1")))
                message["headers"] = headers
            await send(message)

        try:
            await self._app(scope, receive, _send_wrapper)
        finally:
            request_id_var.reset(token)
            endpoint = getattr(scope.get("endpoint"), "__name__", None)
            path = endpoint or "unmatched"
            _metrics.API_REQUEST_DURATION.labels(
                method=str(scope.get("method", "-")),
                path=path,
                status=str(status_holder["status"]),
            ).observe(max(0.0, time.perf_counter() - t0))


class _LazyPool:
    """پروکسی تنباً به pool — router از قبل از startup ساخته می‌شود."""

    def __init__(self, app: FastAPI) -> None:
        self._app = app

    def __getattr__(self, name: str) -> Any:
        return getattr(self._app.state.pool, name)


class Requester:
    """هرم کد درخواست: مدیر پلتفرم (توکن داخلی) یا مستأجر (کلید API)."""

    def __init__(self, *, admin: bool, tenant_id: str) -> None:
        self.admin = admin
        self.tenant_id = tenant_id


def build_app(settings: Settings | None = None) -> FastAPI:
    import sales_hub_messaging.db as db_mod

    settings = settings or Settings()  # type: ignore[assignment]
    security.init(settings.security.master_key)

    async def require_token(
        x_internal_token: str | None = Header(default=None, alias="X-Internal-Token"),
    ) -> None:
        if not settings.api.internal_token:
            # fail-closed: بدون توکنِ پیکربندی‌شده، API در محیط تولید نباید
            # باز باشد. حالت dev با SHM_API__ALLOW_NO_AUTH=true فعال می‌شود.
            if not _allow_no_auth(settings):
                raise HTTPException(
                    status.HTTP_503_SERVICE_UNAVAILABLE,
                    "SHM_API__INTERNAL_TOKEN تنظیم نشده است؛ API غیرفعال است. "
                    "برای محیط توسعه SHM_API__ALLOW_NO_AUTH=true تنظیم کنید.",
                    headers={"Retry-After": "30"},
                )
            return
        if not _token_matches(x_internal_token, settings.api.internal_token):
            raise HTTPException(status.HTTP_401_UNAUTHORIZED, "توکن داخلی نامعتبر است")

    async def _api_rate_gate(key: str, tenant_label: str) -> None:
        """⭐ دور ۱۵: سقف نرخ per-key — پاسخ 429 قراردادی + هدر Retry-After.

        مسیرهای مدیریتی (توکن داخلی) عمداً از این گیت عبور می‌کنند: عملیات
        نباید خودش را قفل کند؛ محافظت روی مسیر مستأجر/توسعه است.
        """
        limiter = getattr(app.state, "api_rate_limiter", None)
        if limiter is None or await limiter.allow(key):
            return
        _metrics.API_RATE_LIMITED.labels(tenant=tenant_label[:8]).inc()
        retry_s = max(1, int(limiter.retry_after(key)) + 1)
        raise HTTPException(
            status.HTTP_429_TOO_MANY_REQUESTS,
            "نرخ درخواست بیش از حد مجاز است؛ کمی بعد دوباره تلاش کنید.",
            headers={"Retry-After": str(retry_s)},
        )

    async def require_requester(
        x_api_key: str | None = Header(default=None, alias="X-API-Key"),
        x_internal_token: str | None = Header(default=None, alias="X-Internal-Token"),
    ) -> Requester:
        """احراز هویت دووجهی: کلید API مستأجر (فاز R&D) یا توکن مدیر."""
        if x_api_key:
            if settings.api.internal_token and _token_matches(
                x_internal_token, settings.api.internal_token
            ):
                pass  # مدیر همزمان کلید هم فرستاده → مدیر می‌ماند
            else:
                try:
                    tenant = await authenticate_api_key(app.state.pool, x_api_key)
                except TenantNotFound as exc:
                    raise HTTPException(status.HTTP_401_UNAUTHORIZED, str(exc)) from exc
                await _api_rate_gate(f"tenant:{tenant.id}", tenant.id)
                return Requester(admin=False, tenant_id=tenant.id)
        if not settings.api.internal_token:
            if not _allow_no_auth(settings):
                raise HTTPException(
                    status.HTTP_503_SERVICE_UNAVAILABLE,
                    "SHM_API__INTERNAL_TOKEN تنظیم نشده است؛ API غیرفعال است.",
                    headers={"Retry-After": "30"},
                )
            await _api_rate_gate("dev", "dev")
            return Requester(admin=True, tenant_id=SYSTEM_TENANT_ID)
        if not _token_matches(x_internal_token, settings.api.internal_token):
            raise HTTPException(status.HTTP_401_UNAUTHORIZED, "احراز هویت الزامی است")
        return Requester(admin=True, tenant_id=SYSTEM_TENANT_ID)

    app = FastAPI(
        title="Sales Hub Messaging — Internal API",
        # ⭐ دور ۱۲: نسخه از پکیج نصب‌شده (importlib.metadata) — دیگر از نسخهٔ
        # pyproject جدا نمی‌ماند؛ fallback برای اجرای بدون نصب.
        version=_package_version(),
        docs_url=None,
        redoc_url=None,
        # ⭐ دور ۱۵: schema/openapi سراسری هم خاموش — ``docs_url=None`` فقط UI را
        # می‌بندد و ``/openapi.json`` پیش‌فرض بدون احراز هویت نقشهٔ کامل نقاط
        # پایانی را لو می‌داد. ارائه‌دهندهٔ تنها: روت گیت‌شدهٔ مدیر پایین‌تر.
        openapi_url=None,
    )
    app.state.settings = settings
    # ⭐ دور ۱۵: rate limit سطح API (per-tenant) + کش نمای درخواست (polling).
    app.state.api_rate_limiter = (
        InProcessTokenBucket(
            settings.api.api_rate_limit_rps, settings.api.api_rate_limit_burst
        )
        if settings.api.api_rate_limit_rps > 0
        else None
    )
    app.state.view_cache = (
        TTLCache(
            "send_request_view",
            ttl_s=settings.api.view_cache_ttl_s,
            maxsize=settings.api.view_cache_maxsize,
        )
        if settings.api.view_cache_enabled
        else None
    )
    # ⭐ دور ۱۲: correlation ID + متریک تأخیر — خارج‌ترین لایه (روی همهٔ مسیرها).
    app.add_middleware(RequestContextMiddleware)
    # ⭐ دور ۱۵: هدرهای امنیتی پایهٔ پاسخ‌ها.
    app.add_middleware(SecurityHeadersMiddleware)

    # ⭐ دور ۱۳: هندلرهای خطای یکپارچه — 404/405 انگلیسی پیش‌فرض Starlette،
    # شکل پیش‌فرض 422 فست‌اپی و نشت متن استثنا در 500 همه به یک قرارداد
    # فارسی/کدپایدار می‌رسند. هدرهای استثنا (مثل Retry-After) عبور می‌کنند.
    @app.exception_handler(StarletteHTTPException)
    async def _http_error_handler(request: Any, exc: StarletteHTTPException) -> JSONResponse:
        rid = request_id_var.get("")
        # متن‌های پیش‌فرض انگلیسی Starlette را با پیام فارسی استاندارد جایگزین
        # می‌کنیم؛ جزئیات واقعی raise-siteها (فارسی) دست‌نخورده می‌مانند.
        detail = (
            exc.detail
            if isinstance(exc.detail, str) and exc.detail not in _ENGLISH_DEFAULT_DETAILS
            else None
        )
        body = _error_body(exc.status_code, detail, rid)
        if exc.status_code >= 500:
            logger.warning(
                "HTTP %s در %s rid=%s detail=%s",
                exc.status_code, request.url.path, rid, exc.detail,
            )
        return JSONResponse(
            status_code=exc.status_code,
            content=body,
            headers=dict(getattr(exc, "headers", None) or {}),
        )

    @app.exception_handler(RequestValidationError)
    async def _validation_error_handler(request: Any, exc: RequestValidationError) -> JSONResponse:
        rid = request_id_var.get("")
        # فیلدها بدون loc[0] (body/header/query خودش در issue می‌آید) —
        # بدون نشت مقدار خام سنستیو: فقط نوع خطا و مسیر فیلد.
        fields = [
            {
                "field": ".".join(str(part) for part in err.get("loc", [])[1:]),
                "location": str(err.get("loc", [""])[0]),
                "issue": str(err.get("type", "invalid")),
            }
            for err in exc.errors()[:20]
        ]
        body = _error_body(422, exc.errors()[:20], rid, fields=fields)
        return JSONResponse(status_code=422, content=body)

    @app.exception_handler(Exception)
    async def _unhandled_error_handler(request: Any, exc: Exception) -> JSONResponse:
        # ⭐ نشت اطلاعات: متن استثنای خام هرگز به مصرف‌کننده نمی‌رسد؛
        # جزئیات کامل با request_id در لاگ است (خطای قابل‌جست‌وجو).
        rid = request_id_var.get("")
        logger.error(
            "unhandled exception rid=%s path=%s",
            rid, request.url.path, exc_info=exc,
        )
        return JSONResponse(status_code=500, content=_error_body(500, None, rid))

    @app.on_event("startup")
    async def _startup() -> None:
        if not settings.api.internal_token and not _allow_no_auth(settings):
            logger.error(
                "SHM_API__INTERNAL_TOKEN خالی است و SHM_API__ALLOW_NO_AUTH=true "
                "نیست؛ همهٔ endpointهای محافظت‌شده 503 برمی‌گردند."
            )
        app.state.pool = await db_mod.create_pool(settings.database)
        # ⭐ rate limiter وب‌هوک: در-فرایندی (پیش‌فرض) یا Redis توزیع‌شده اگر
        # SHM_API__RATE_LIMIT_REDIS_URL تنظیم شده باشد. receive از app.state می‌خواند.
        from sales_hub_messaging.rate_limit import build_rate_limiter
        app.state.rate_limiter = await build_rate_limiter(settings.api)

    @app.on_event("shutdown")
    async def _shutdown() -> None:
        await app.state.pool.close()
        closer = getattr(getattr(app.state, "rate_limiter", None), "aclose", None)
        if closer is not None:
            await closer()

    app.include_router(build_onboarding_router(_LazyPool(app), settings, require_token))
    app.include_router(build_webhook_router(_LazyPool(app), settings))

    @app.get("/healthz", tags=["ops"])
    async def healthz() -> dict[str, Any]:
        # ⭐ نشت نسخه را محدود می‌کنیم: /healthz عمومی است و ``__version__ به
        # مهاجم برای تطبیق CVE شناخته‌شده کمک می‌کند. فقط وضعیت زنده‌بودن را
        # برمی‌گرداند؛ جزئیات نسخه پشت require_token (در صورت نیاز) قرار گیرد.
        try:
            await app.state.pool.execute("SELECT 1")
            return {"ok": True, "db": True}
        except Exception:
            logger.warning("healthz: DB ping ناموفق", exc_info=True)
            raise HTTPException(503, "db unavailable", headers={"Retry-After": "30"}) from None

    @app.get("/readyz", tags=["ops"])
    async def readyz() -> dict[str, Any]:
        # ⭐ دور ۱۲: آماده‌بندی به‌جای فقط زنده‌بودن — برای k8s/NLB probe و
        # runbook. اجزای بحرانی: DB (ping) و storage (قابل نوشتن)؛ شکست هر
        # کدام = 503 (ترافیک به این نهمه نمی‌رود). عمق صف فقط گزارشی است و
        # در آماده‌بندی دخالت داده نمی‌شود (کندی موقت ≠ ناسالم بودن).
        checks: dict[str, Any] = {}
        try:
            await app.state.pool.execute("SELECT 1")
            checks["db"] = True
        except Exception:  # noqa: BLE001 — هر خطایی یعنی DB ناسالم است
            checks["db"] = False
        try:
            root = Path(settings.storage.root)
            root.mkdir(parents=True, exist_ok=True)
            probe = root / ".readyz-probe"
            probe.write_text("ok", encoding="utf-8")
            probe.unlink()
            checks["storage"] = True
        except Exception:  # noqa: BLE001 — هر خطایی یعنی storage ناسالم است
            checks["storage"] = False
        try:
            checks["outbox_pending"] = int(
                await app.state.pool.fetchval(
                    "SELECT count(*) FROM outbox_item WHERE status = 'PENDING'"
                )
            )
        except Exception:  # noqa: BLE001 — آماری؛ نباید آماده‌بندی را بشکند
            checks["outbox_pending"] = None  # آماری؛ حیاتی نیست
        if not (checks["db"] and checks["storage"]):
            raise HTTPException(
                503, detail={"ready": False, **checks}, headers={"Retry-After": "30"}
            )
        return {"ok": True, **checks}

    @app.get("/metrics", tags=["ops"])
    async def metrics(requester: Requester = Depends(require_requester)) -> Response:
        # ⭐ رفع باگ: /metrics متریک‌های سراسری (حجم ارسال، عمق صف) را بدون
        # برچسب مستأجر exposes می‌کرد و با کلید tenant قابل scrape بود → نشت
        # متقابل دادهٔ تجاری بین مستأجران. حالا فقط ادمین (sends-key) مجاز است.
        if not requester.admin:
            raise HTTPException(403, "metrics فقط با کلید ادمین قابل دسترسی است")
        from sales_hub_messaging import metrics as metrics_mod
        if not metrics_mod.is_enabled():
            raise HTTPException(
                503, "prometheus_client نصب نیست؛ pip install prometheus_client",
                headers={"Retry-After": "60"},
            ) from None
        body, content_type = metrics_mod.metrics_response()
        return Response(content=body, media_type=content_type)

    @app.post("/api/v1/contacts", status_code=201, tags=["contacts"])
    async def register_contact(
        body: dict[str, Any], requester: Requester = Depends(require_requester)
    ) -> dict[str, Any]:
        try:
            platform = Channel(body["platform"])
        except (KeyError, ValueError, TypeError) as exc:
            # ⭐ دور ۱۴: متن خام استثنا (جزئیات enum/باایت) به کلاینت نشت نمی‌کند؛
            # پیام نقشه‌شدهٔ فارسی + جزئیات کامل در لاگ با request_id.
            _msg = (
            "کلید platform در بدنهٔ درخواست الزامی است"
            if isinstance(exc, KeyError)
            else "platform نامعتبر است یا نوع بدنه نادرست است"
            )
            logger.warning("bad body (platform parse): %r", exc)
            raise HTTPException(422, _msg) from exc
        crm_identity_id = str(body.get("crm_identity_id") or "")
        handle = str(body.get("handle") or "").strip()
        if not handle:
            raise HTTPException(422, "handle الزامی است")
        tenant_id = (
            str(body.get("tenant_id") or requester.tenant_id)
            if requester.admin
            else requester.tenant_id
        )
        contact_id = await outbox.register_contact(
            app.state.pool,
            crm_identity_id=crm_identity_id,
            platform=platform,
            handle=handle,
            handle_type=body.get("handle_type") or _default_handle_type(platform),
            source=body.get("source", "crm_import"),
            verify=_as_bool(body.get("verify", False)),
            tenant_id=tenant_id,
        )
        return {"contact_id": contact_id}

    @app.post("/api/v1/contacts/{contact_id}/consent", tags=["contacts"])
    async def consent(
        contact_id: str, body: dict[str, Any], _: None = Depends(require_token)
    ) -> dict[str, Any]:
        try:
            event = ConsentEventType(body["action"])
        except (KeyError, ValueError) as exc:
            raise HTTPException(422, "action باید GRANTED|REVOKED|STARTED|BLOCKED باشد") from exc
        await outbox.record_consent(app.state.pool, contact_id, event, body.get("source"))
        return {"contact_id": contact_id, "consent": event.value}

    @app.post("/api/v1/send-requests", status_code=202, tags=["sending"])
    async def create_request(
        body: dict[str, Any],
        response: Response,
        idempotency_key: str = Header(alias="Idempotency-Key"),
        requester: Requester = Depends(require_requester),
    ) -> dict[str, Any]:
        scoped_key = (
            idempotency_key
            if requester.admin
            else f"{requester.tenant_id}:{idempotency_key}"
        )
        try:
            from pathlib import Path as _Path

            _MAX_FILE_BYTES = 2 * 1024 * 1024 * 1024
            files = []
            for f in body.get("files", []):
                sk = str(f["storage_key"])
                # ⭐ گارد ورودی storage_key (مکمل _resolve_storage_path در worker).
                if sk and (sk.startswith("/") or ".." in _Path(sk).parts):
                    raise HTTPException(
                        422, "storage_key باید مسیر نسبی بدون پیمایش والدین باشد."
                    )
                files.append(
                    outbox.FileIn(
                        document_version_id=f["document_version_id"],
                        storage_key=sk,
                        file_name=f["file_name"],
                        size_bytes=max(0, min(int(f["size_bytes"]), _MAX_FILE_BYTES)),
                    )
                )
            targets = [
                # ⭐ اعتبارسنجی UUID-contact_id اینجا (نه در SQL): ورود غیر-UUID
                # در نسخهٔ قبلی به ``$1::uuid[]`` می‌رسید و asyncpg.DataError → 500.
                # حالا ValueError → توسط except پایین → 422.
                outbox.TargetIn(
                    platform=Channel(t["platform"]),
                    contact_id=str(uuid.UUID(str(t["contact_id"]))),
                )
                for t in body.get("targets", [])
            ]
        except HTTPException:
            raise
        except (KeyError, ValueError, TypeError) as exc:
            # ⭐ دور ۱۴: متن خام استثنا (جزئیات enum/باایت) به کلاینت نشت نمی‌کند؛
            # پیام نقشه‌شدهٔ فارسی + جزئیات کامل در لاگ با request_id.
            _msg = (
            "کلید platform در بدنهٔ درخواست الزامی است"
            if isinstance(exc, KeyError)
            else "platform نامعتبر است یا نوع بدنه نادرست است"
            )
            logger.warning("bad body (platform parse): %r", exc)
            raise HTTPException(422, _msg) from exc

        if not files and not (body.get("message_text") or "").strip():
            raise HTTPException(422, "حداقل یک فایل یا متن پیام الزامی است")
        if not targets:
            raise HTTPException(422, "حداقل یک مقصد الزامی است")

        try:
            request_id, created = await outbox.create_send_request(
                app.state.pool,
                idempotency_key=scoped_key,
                crm_identity_id=str(body.get("crm_identity_id") or ""),
                message_text=str(body.get("message_text") or ""),
                files=files,
                targets=targets,
                created_by=str(body.get("created_by") or "unknown"),
                crm_opportunity_id=body.get("crm_opportunity_id"),
                queue_now=True,
                tenant_id=requester.tenant_id,
            )
        except outbox.InvalidTargetError as exc:
            raise HTTPException(409, str(exc)) from exc

        if not created:
            response.status_code = status.HTTP_200_OK
        view = await outbox.get_request_view(
            app.state.pool, request_id, tenant_id=requester.tenant_id
        )
        return {"created": created, **(view or {})}

    @app.post("/api/v1/send-requests/{request_id}/confirm", tags=["sending"])
    async def confirm(request_id: str, _: None = Depends(require_token)) -> dict[str, Any]:
        await outbox.confirm_send_request(app.state.pool, request_id)
        view_cache = getattr(app.state, "view_cache", None)
        if view_cache is not None:
            view_cache.invalidate(request_id)  # ⭐ دور ۱۵: نمای تازه بعد از تغییر
        return await _view_or_404(app, request_id)

    @app.get("/api/v1/send-requests/{request_id}", tags=["sending"])
    async def get_request(request_id: str, _: None = Depends(require_token)) -> dict[str, Any]:
        return await _view_or_404(app, request_id)

    @app.post("/api/v1/campaigns", status_code=202, tags=["campaigns"])
    async def create_campaign(
        body: dict[str, Any],
        response: Response,
        idempotency_key: str = Header(alias="Idempotency-Key"),
        requester: Requester = Depends(require_requester),
    ) -> dict[str, Any]:
        tenant_id = (
            str(body.get("tenant_id") or requester.tenant_id)
            if requester.admin
            else requester.tenant_id
        )
        try:
            spec = campaign.parse_campaign_body(body)
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from exc
        # ⭐ رفع باگ: کلید idempotency ادمین بدون prefix بود و با UNIQUE سراسری
        # coll می‌کرد → دو درخواست ادمین برای مستأجران مختلف با同じ هدر، دومین
        # را به‌عنوان «تکراری» اولی برمی‌گرداند. حالا با prefix admin: جدا می‌شود.
        scoped_key = (
            f"admin:{idempotency_key}"
            if requester.admin
            else f"{requester.tenant_id}:{idempotency_key}"
        )
        try:
            result = await campaign.create_campaign(
                app.state.pool,
                tenant_id=tenant_id,
                idempotency_key=scoped_key,
                spec=spec,
            )
        except outbox.InvalidTargetError as exc:
            raise HTTPException(409, str(exc)) from exc
        if not result["created"]:
            response.status_code = status.HTTP_200_OK
        return result

    @app.get("/api/v1/campaigns/example", tags=["campaigns"], include_in_schema=False)
    async def campaign_example() -> dict[str, Any]:
        return json.loads(_CAMPAIGN_EXAMPLE)

    @app.get("/api/v1/crm-sync/{target_id}", tags=["crm"])
    async def crm_sync_status(target_id: str, _: None = Depends(require_token)) -> dict[str, Any]:
        async with app.state.pool.acquire() as conn:
            row = await conn.fetchrow(
                """
                SELECT id, status, attempt_count, max_attempts, crm_note_id,
                       last_error, done_at
                FROM crm_activity_sync WHERE target_id=$1
                """,
                target_id,
            )
        if row is None:
            raise HTTPException(404, "ردیف همگام‌سازی برای این مقصد ثبت نشده است")
        return {
            "status": row["status"],
            "attempt_count": row["attempt_count"],
            "max_attempts": row["max_attempts"],
            "crm_note_id": row["crm_note_id"],
            "last_error": row["last_error"],
            "done_at": row["done_at"].isoformat() if row["done_at"] else None,
        }

    # ------------------------------------------------------------------
    # UX سینک «سابقهٔ بله» (بله ↔ پیام‌گستر): دید وضعیت صف + دکمهٔ انتقال سوابق
    # ------------------------------------------------------------------

    @app.get("/api/v1/crm-sync-queue", tags=["crm"])
    async def crm_sync_queue(_: None = Depends(require_token)) -> dict[str, Any]:
        """نمای کلی صف سابقه — تعداد هر وضعیت + قدیمی‌ترین PENDING + خطای اخیر.

        پاسخ مستقیم برای نمایش در پنل: کارشناس یک‌نگاهی می‌فهمد سینک سالم است
        یا چیزی NEEDS_REVIEW شده (نیاز به بررسی دستی).
        """
        async with app.state.pool.acquire() as conn:
            counts = await conn.fetch(
                "SELECT status, count(*) AS n FROM crm_activity_sync GROUP BY status"
            )
            oldest = await conn.fetchval(
                "SELECT min(next_attempt_at) FROM crm_activity_sync "
                "WHERE status='PENDING'"
            )
            last_error = await conn.fetchval(
                "SELECT last_error FROM crm_activity_sync "
                "WHERE last_error IS NOT NULL ORDER BY updated_at DESC LIMIT 1"
            )
            # ⭐ سلامت‌سنجی ناهماهنگی (آپدیت سنگین سوم): ردیف‌های SYNCINGِ
            # گیرکرده (lease گذشته) = crm-sync-worker کرش کرده و reaper هنوز
            # نجاروییده — بدون این عدد، «ناهماهنگی» بی‌توضیح می‌ماند.
            stuck_syncing = await conn.fetchval(
                "SELECT count(*) FROM crm_activity_sync WHERE status='SYNCING' "
                "AND claimed_at < now() - ($1 || ' seconds')::interval",
                max(60, int(settings.worker.sending_lease_s)),
            )
            oldest_pending_age_s = await conn.fetchval(
                "SELECT EXTRACT(epoch FROM now() - min(next_attempt_at))::bigint "
                "FROM crm_activity_sync WHERE status='PENDING'"
            )
        by_status = {r["status"]: r["n"] for r in counts}
        return {
            "by_status": by_status,
            "pending": by_status.get("PENDING", 0),
            "syncing": by_status.get("SYNCING", 0),
            "needs_review": by_status.get("NEEDS_REVIEW", 0),
            "synced": by_status.get("SYNCED", 0),
            "stuck_syncing": int(stuck_syncing or 0),
            "oldest_pending_age_s": oldest_pending_age_s,
            "oldest_pending_at": oldest.isoformat() if oldest else None,
            "last_error": (last_error or "")[:300] or None,
            "sync_channels": sorted(outbox.gate_sync_channels(settings.crm.sync_channels)),
            "write_enabled": bool(settings.crm.write_back_enabled),
        }

    @app.post("/api/v1/crm-sync-backfill", status_code=202, tags=["crm"])
    async def crm_sync_backfill(
        body: dict[str, Any], requester: Requester = Depends(require_requester)
    ) -> dict[str, Any]:
        """«انتقال سوابق» — بازپخش تاریخچهٔ بله در پروندهٔ مشتری پیام‌گستر.

        body: {"days": 30, "include_starts": true}
        خروجی: تعداد سابقه‌های تازه‌صف‌شده (خروجی + استارت). اجرای مکرر بی‌خطر
        است (idempotency_key پایدار؛ تکرار دفع می‌شود).
        """
        tenant_id = SYSTEM_TENANT_ID if requester.admin else requester.tenant_id
        try:
            days = int(body.get("days", 30))
            include_starts = bool(body.get("include_starts", True))
        except (TypeError, ValueError) as exc:
            # ⭐ دور ۱۴: متن خام استثنا (جزئیات enum/باایت) به کلاینت نشت نمی‌کند؛
            # پیام نقشه‌شدهٔ فارسی + جزئیات کامل در لاگ با request_id.
            _msg = (
            "کلید platform در بدنهٔ درخواست الزامی است"
            if isinstance(exc, KeyError)
            else "platform نامعتبر است یا نوع بدنه نادرست است"
            )
            logger.warning("bad body (platform parse): %r", exc)
            raise HTTPException(422, _msg) from exc
        if not settings.crm.write_back_enabled:
            raise HTTPException(
                409,
                "سینک نوشتنی پیام‌گستر غیرفعال است (write_back_enabled=false)؛ "
                "سوابق صف می‌شوند اما worker چیزی در CRM ثبت نمی‌کند.",
            )
        sync_channels = outbox.gate_sync_channels(settings.crm.sync_channels)
        enqueued_outbound = await backfill.enqueue_outbound_history(
            app.state.pool, tenant_id, days=days, sync_channels=sync_channels
        )
        enqueued_starts = (
            await backfill.enqueue_start_history(
                app.state.pool, tenant_id, days=days, sync_channels=sync_channels
            )
            if include_starts
            else 0
        )
        return {
            "ok": True,
            "tenant_id": tenant_id,
            "days": days,
            "enqueued_outbound": enqueued_outbound,
            "enqueued_starts": enqueued_starts,
            "note": "ثبت واقعی در پرونده توسط crm-sync-worker انجام می‌شود.",
        }

    @app.get("/api/v1/contacts/{contact_id}/crm-history", tags=["crm"])
    async def contact_crm_history(
        contact_id: str, requester: Requester = Depends(require_requester)
    ) -> dict[str, Any]:
        """خط زمانی «سابقهٔ بله/پیامک» یک مخاطب — نمای پروندهٔ مشتری از سمت ما.

        همهٔ ردیف‌های صف/ثبت‌شدهٔ ``crm_activity_sync`` آن مخاطب با جهت
        (ورودی/خروجی)، وضعیت سینک، متن سابقه و خطای آخر — تا کارشناس بدون
        رفتن به پیام‌گستر ببیند چه چیزی از این مخاطب در پرونده ثبت شده است.
        """
        async with app.state.pool.acquire() as conn:
            contact = await conn.fetchrow(
                """
                SELECT id, crm_identity_id, platform, tenant_id
                FROM customer_messenger_contacts WHERE id=$1::uuid
                """,
                contact_id,
            )
            if contact is None:
                raise HTTPException(404, "مخاطب یافت نشد")
            if not requester.admin and str(contact["tenant_id"]) != requester.tenant_id:
                raise HTTPException(403, "این مخاطب متعلق به مستأجر شما نیست")
            rows = await conn.fetch(
                """
                SELECT id, status, idempotency_key, payload, crm_note_id,
                       attempt_count, last_error, created_at, done_at
                FROM crm_activity_sync
                WHERE crm_identity_id = $1
                ORDER BY created_at DESC LIMIT 200
                """,
                contact["crm_identity_id"],
            )
        history = []
        for r in rows:
            payload = r["payload"] if isinstance(r["payload"], dict) else {}
            history.append(
                {
                    "id": str(r["id"]),
                    "status": r["status"],
                    "direction": payload.get("direction", "outbound"),
                    "platform": payload.get("platform"),
                    "preview": (
                        (payload.get("text") or payload.get("message_text") or "")[:140]
                    ),
                    "idempotency_key": r["idempotency_key"],
                    "crm_note_id": r["crm_note_id"],
                    "attempt_count": r["attempt_count"],
                    "last_error": r["last_error"],
                    "created_at": r["created_at"].isoformat(),
                    "done_at": r["done_at"].isoformat() if r["done_at"] else None,
                }
            )
        return {"contact_id": contact_id, "count": len(history), "history": history}

    @app.post("/api/v1/crm-sync/{row_id}/retry", tags=["crm"])
    async def crm_sync_retry(
        row_id: str, _: None = Depends(require_token)
    ) -> dict[str, Any]:
        """بازگرداندن ردیف NEEDS_REVIEW/FAILED به صف — پس از رفع علت (مدیر).

        مثال: CRM ثبت شده و مسیر note درست شده → retry بزنید؛ worker همان ردیف
        را با همان idempotency_key دوباره ثبت می‌کند (dedup سمت گیت‌وی فعال است).
        """
        async with app.state.pool.acquire() as conn:
            result = await conn.execute(
                """
                UPDATE crm_activity_sync
                SET status='PENDING', next_attempt_at=now(),
                    claimed_at=NULL, claimed_by=NULL, last_error=NULL,
                    attempt_count=0, updated_at=now()
                WHERE id=$1::uuid AND status IN ('NEEDS_REVIEW', 'FAILED')
                """,
                row_id,
            )
        requeued = int(result.split()[-1])
        if requeued == 0:
            raise HTTPException(
                404,
                "ردیف یافت نشد یا در وضعیت قابل retry نیست (NEEDS_REVIEW/FAILED).",
            )
        return {"ok": True, "requeued": requeued, "row_id": row_id}

    @app.get("/api/v1/payload-example", tags=["docs"], include_in_schema=False)
    async def payload_example() -> dict[str, Any]:
        return json.loads(_EXAMPLE)

    # ⭐ دور ۱۵: explorer مستندات — فقط مدیر (هدر X-Internal-Token یا توکن query
    # برای راحتی مرورگر). docs_url/redoc_url خاموش‌اند؛ نسخهٔ ungated وجود ندارد.
    if settings.api.docs_explorer_enabled:

        async def _docs_guard(
            token: str | None = None,
            x_internal_token: str | None = Header(default=None, alias="X-Internal-Token"),
        ) -> None:
            expected = settings.api.internal_token
            ok_header = bool(
                expected and x_internal_token
                and secrets.compare_digest(x_internal_token, expected)
            )
            ok_query = bool(expected and token and secrets.compare_digest(token, expected))
            if not (ok_header or ok_query):
                if not expected:
                    raise HTTPException(
                        503, "SHM_API__INTERNAL_TOKEN تنظیم نشده است؛ explorer غیرفعال است."
                    )
                raise HTTPException(401, "دسترسی به مستندات نیازمند توکن مدیر است.")

        @app.get("/openapi.json", include_in_schema=False)
        async def openapi_doc(_: None = Depends(_docs_guard)) -> JSONResponse:
            """Schema تولیدی — فقط با توکن مدیر."""
            return JSONResponse(
                get_openapi(title=app.title, version=app.version, routes=app.routes)
            )

        @app.get("/docs", include_in_schema=False)
        async def swagger_doc(
            _: None = Depends(_docs_guard), token: str | None = None
        ) -> HTMLResponse:
            """Swagger UI (CDN) — توکن query به /openapi.json هم پاس می‌شود."""
            openapi_url = f"/openapi.json?token={token}" if token else "/openapi.json"
            return HTMLResponse(
                "<!DOCTYPE html><html><head><meta charset='utf-8'>"
                "<title>Sales Hub Messaging — API Explorer</title>"
                "<link rel='stylesheet' "
                "href='https://unpkg.com/swagger-ui-dist@5/swagger-ui.css'>"
                "</head><body><div id='swagger'></div>"
                "<script src='https://unpkg.com/swagger-ui-dist@5/"
                "swagger-ui-bundle.js'></script>"
                "<script>SwaggerUIBundle({url:'" + openapi_url + "',dom_id:'#swagger'});"
                "</script></body></html>"
            )

    return app


def _allow_no_auth(settings: Settings) -> bool:
    """حالت dev: فقط با SHM_API__ALLOW_NO_AUTH=true فعال می‌شود."""
    import os

    return os.getenv("SHM_API__ALLOW_NO_AUTH", "").lower() in ("1", "true", "yes")


async def _view_or_404(app: FastAPI, request_id: str) -> dict[str, Any]:
    """نمای درخواست با کش TTL کوتاه (⭐ دور ۱۵) — مرز عدم‌تازگی = TTL.

    چندفرایندی: تغییر وضعیت توسط worker در فرایند دیگر تا TTL دیده نمی‌شود؛
    برای polling مکرر کلاینت قابل‌قبول است و با
    ``SHM_API__VIEW_CACHE_ENABLED=false`` خاموش‌شدنی. مسیرهای تغییردهندهٔ
    همین فرایند (confirm) صریحاً invalidate می‌کنند. خطای 404 کش نمی‌شود.
    """
    cache = getattr(app.state, "view_cache", None)
    if cache is not None:
        cached = cache.get(request_id)
        if cached is not None:
            return dict(cached)  # کپی سطحی — فراخوان نباید cache را تغییر دهد
    view = await outbox.get_request_view(app.state.pool, request_id)
    if view is None:
        raise HTTPException(404, "درخواست یافت نشد")
    if cache is not None:
        cache.set(request_id, view)
    return view


def _as_bool(value: Any) -> bool:
    """پارس امن bool — bool("false") == True را برطرف می‌کند."""
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return value != 0
    if isinstance(value, str):
        return value.strip().lower() in ("1", "true", "yes", "on")
    return False


def _default_handle_type(platform: Channel) -> str:
    return {
        Channel.BALE_SAFIR: "phone",
        Channel.SMSIR: "phone",
        Channel.RUBIKA: "user_guid",
        Channel.TELEGRAM_USER: "phone",
    }.get(platform, "chat_id")


_CAMPAIGN_EXAMPLE = """
{
  "tenant_id": null,
  "crm_identity_id": "",
  "message_text": "سلام؛ کاتالوگ و مشخصات فنی جهت بررسی ارسال شد.",
  "files": [
    {"document_version_id": "v-uuid-1", "storage_key": "2026/12/uuid-1.pdf",
     "file_name": "catalog.pdf", "size_bytes": 1048576}
  ],
  "audience": {"q": "", "limit": 2000, "crm_person_ids": []},
  "routing": {"mode": "auto", "bot_platform": "bale", "sms_platform": "bale_safir"},
  "auto_consent": true,
  "dry_run": false,
  "created_by": "operator-1"
}
"""

_EXAMPLE = """
{
  "crm_identity_id": "11111111-2222-3333-4444-555555555555",
  "crm_opportunity_id": null,
  "message_text": "سلام؛ کاتالوگ و مشخصات فنی جهت بررسی ارسال شد.",
  "files": [
    {"document_version_id": "v-uuid-1", "storage_key": "2026/12/uuid-1.pdf",
     "file_name": "catalog.pdf", "size_bytes": 1048576}
  ],
  "targets": [
    {"platform": "eitaa", "contact_id": "contact-uuid-1"},
    {"platform": "bale", "contact_id": "contact-uuid-2"}
  ]
}
"""
