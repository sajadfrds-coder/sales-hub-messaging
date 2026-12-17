"""کلاینت REST پیام‌گستر — مسیر پیشنهادی و سادهٔ اتصال (جانشین SOAP).

نقشهٔ API (بر پایهٔ کلاینت رسمی C# «Septa.PayamGostarApiClient» و ادغام‌های
مرجع؛ شماره‌گذاری نسخه‌ها روی هر نصب ممکن است اندکی متفاوت باشد):

    احراز هویت (OAuth-like):
        POST /api/v1/auth           — form: username, password, grant_type=password
        POST /api/v2/auth/login     — form: grant_type, username, password
        پاسخ: {"access_token"|"AccessToken", "expires_in"}
        401 → اعتبار نادرست؛ 403 → حساب موقتاً قفل شده (تلاش زیاد).

    تست زنده:
        GET  /api                   — با هدر Authorization: Bearer <token>

    اشخاص (مخاطبین):
        POST /api/v2/crmobject/person/find
             body: {TypeKey, Queries, Orders, SelectFields, PageNumber, PageSize}
             پاسخ: {"total": N, "data": [PersonGetResult, ...]}
             (PersonFindGetResult از PersonGetResult ارث می‌برد؛ یعنی data
              همان فیلدهای کامل از جمله PhoneContacts را دارد.)
        POST /api/v2/crmobject/person/get   — body: {"Id": "<guid>"}

    ثبت «سابقهٔ بله» در پروندهٔ مشتری (BusinessNote) — REST-first:
        POST api/v2/crmobject/note/create          (کاندیدای اصلی)
        POST api/v2/crmobject/businessnote/create  (کاندیدای جایگزین)
             body: {Subject, IdentityId, Content|Description, CrmObjectTypeCode?}
             پاسخ: {"CrmId"|"Id", ...}
        مسیر و فیلد متن به‌ازای هر نصب متفاوت است؛ ترکیبِ موفق کش می‌شود و با
        ``note_endpoint`` می‌توان مسیر دقیق را الزامی کرد.

طراحی خطاها (CrmError):
    * 401/403 و 422 → قطعی (تکرار بی‌فایده)؛
    * 404 endpoint → قطعی برای همان endpoint؛
    * 5xx و timeout/شبکه → موقت.

⚠️ قاعدهٔ طلایی حفظ می‌شود: خطای این کلاینت هرگز باعث ارسال مجدد پیام
نمی‌شود — فقط صف CRM (crm_activity_sync) retry می‌کند.
"""

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass, field
from typing import Any

import httpx

from sales_hub_messaging.domain.ports import CrmError

logger = logging.getLogger(__name__)

_AUTH_PATHS = ("/api/v1/auth", "/api/v2/auth/login")
_PING_PATH = "/api"
_PERSON_FIND_PATH = "api/v2/crmobject/person/find"
_PERSON_GET_PATH = "api/v2/crmobject/person/get"

#: کاندیداهای REST ثبت یادداشت — به ترتیب امتحان می‌شوند و نسخهٔ موفق کش می‌شود.
_NOTE_ENDPOINT_CANDIDATES = (
    "api/v2/crmobject/note/create",
    "api/v2/crmobject/businessnote/create",
)

#: کاندیداهای REST جست‌وجوی یادداشت (dedup) — best-effort: اگر هیچ‌کدام روی
#: این نصب وجود نداشتند، dedup خاموش می‌شود و ثبت ادامه می‌یابد (نه خطا).
_NOTE_FIND_CANDIDATES = (
    "api/v2/crmobject/note/find",
    "api/v2/crmobject/businessnote/find",
)

#: فیلد متن یادداشت در بدنهٔ create — هر نصب یکی از این دو را می‌پذیرد.
_NOTE_BODY_STYLES = ("Content", "Description")

_TOKEN_EARLY_REFRESH_S = 60.0  # تازه‌سازی توکن ۱ دقیقه قبل از انقضا


@dataclass(slots=True)
class _Token:
    access: str
    expires_at: float
    auth_path: str


@dataclass
class PersonPage:
    """یک صفحه از نتیجهٔ person/find."""

    total: int = 0
    items: list[dict[str, Any]] = field(default_factory=list)
    page_number: int = 1


class PayamgostarRestClient:
    """کلاینت REST با کش توکن، re-auth روی 401 و تشخیص خودکار مسیرها."""

    def __init__(
        self,
        *,
        base_url: str,
        username: str,
        password: str,
        timeout_s: float = 30.0,
        verify_ssl: bool = True,
        person_type_key: str = "person",
        proxy: str | None = None,
        note_endpoint: str = "",
    ) -> None:
        if not base_url:
            raise ValueError("base_url پیام‌گستر خالی است")
        if not username or not password:
            raise ValueError("username و password پیام‌گستر الزامی است")
        self._base_url = base_url.rstrip("/")
        self._username = username
        self._password = password
        self._person_type_key = person_type_key or "person"
        self._timeout = httpx.Timeout(timeout_s, connect=min(timeout_s, 10.0))
        self._verify = verify_ssl
        # proxy اختیاری — نصب‌هایی که سرورشان فقط از IP مشخصی قابل دسترسی است
        self._client = httpx.AsyncClient(
            base_url=self._base_url,
            timeout=self._timeout,
            verify=self._verify,
            proxy=proxy or None,
            follow_redirects=True,
        )
        self._token: _Token | None = None
        # ثبت سابقه: مسیر/سبک تشخیص‌داده‌شده (None = هنوز تشخیص داده نشده)
        self._note_endpoint: str | None = note_endpoint or None
        self._note_body_style: str | None = None
        self._note_find_path: str | None = None
        # ⭐ رفع باگ: قفل serialization روی re-auth. بدون آن، هر درخواست هم‌زمانی
        # که 401 می‌گیرد، authenticate(force=True) جدا می‌زند → طوفان POST /auth
        # → پیام‌گستر حساب را بعد از تلاش زیاد قفل می‌کند (403). fast-path (توکن
        # معتبر) بیرون از قفل می‌ماند تا همهٔ درخواست‌ها سریال نشوند.
        self._auth_lock = asyncio.Lock()

    async def close(self) -> None:
        await self._client.aclose()

    # ------------------------------------------------------------------ auth

    async def authenticate(self, *, force: bool = False) -> _Token:
        """دریافت توکن با POST فرم؛ v1 و بعد v2 امتحان می‌شود.

        خطاها با پیام فارسی روشن:
          * 401 → نام کاربری/رمز غلط؛ 403 → قفل موقت (تلاش زیاد)؛
          * خطای شبکه/TLS → عیب نشانی یا گواهی سرور.
        """
        # fast-path بیرون از قفل: توکن معتبر → سریال‌سازی همهٔ درخواست‌ها نباید.
        if self._token and not force and time.monotonic() < self._token.expires_at:
            return self._token
        # ⭐ رفع باگ: re-auth را سریال کن تا طوفان 401 → طوفان POST /auth →
        # قفل حساب (403) رخ ندهد. double-check زیر قفل: شاید coroutine دیگری
        # در همین فاصله توکن تازه ساخته باشد.
        async with self._auth_lock:
            if self._token and not force and time.monotonic() < self._token.expires_at:
                return self._token
            last_error: Exception | None = None
            for path in _AUTH_PATHS:
                try:
                    response = await self._client.post(
                        path,
                        data={
                            "grant_type": "password",
                            "username": self._username,
                            "password": self._password,
                        },
                        headers={"Content-Type": "application/x-www-form-urlencoded"},
                    )
                except httpx.HTTPError as exc:
                    # ⭐ wrap در CrmError تا ``raise last_error`` در انتهای تابع یک
                    # خطای ساختاریافته با کد crm_auth_unreachable باشد (نه httpx
                    # خام که از ``except CrmError`` عبور می‌کرد و به crm_unexpected
                    # می‌رسید).
                    last_error = CrmError(
                        "crm_auth_unreachable",
                        f"خطای شبکه روی {path}: {exc} — نشانی سرور و دسترسی شبکه را بررسی کنید.",
                        transient=True,
                    )
                    logger.debug("auth %s خطای شبکه: %s", path, exc)
                    continue
                if response.status_code in (401, 403):
                    # مسیرهای auth هر دو همین معنا را دارند؛ نیازی به امتحان v2 نیست.
                    raise _auth_error(response.status_code, path)
                if response.status_code >= 500:
                    last_error = CrmError(
                        "crm_server_error",
                        f"سرور پیام‌گستر روی {path} خطای {response.status_code} داد؛ "
                        "چند لحظه بعد دوباره امتحان کنید.",
                        transient=True,
                    )
                    continue
                if response.status_code >= 400:
                    last_error = CrmError(
                        "crm_auth_endpoint_rejected",
                        f"پاسخ {response.status_code} از {path}: {response.text[:200]}",
                        transient=False,
                    )
                    continue
                token = _parse_token(response, path)
                if token is None:
                    last_error = CrmError(
                        "crm_auth_bad_payload",
                        f"پاسخ auth روی {path} فاقد access_token است: {response.text[:200]}",
                        transient=False,
                    )
                    continue
                self._token = token
                logger.info(
                    "پیام‌گستر: احراز هویت REST موفق (path=%s، انقضا تا %ds بعد)",
                    token.auth_path,
                    max(0, int(token.expires_at - time.monotonic())),
                )
                return token
            raise last_error or CrmError(
                "crm_auth_unreachable",
                f"هیچ‌کدام از مسیرهای auth ({'، '.join(_AUTH_PATHS)}) پاسخ ندادند؛ "
                "نشانی سرور و دسترسی شبکه را بررسی کنید.",
                transient=True,
            )

    async def ping(self) -> str:
        """GET /api با توکن — سالم‌بودن نشست را تأیید می‌کند؛ متن پاسخ برمی‌گردد."""
        response = await self._request("GET", _PING_PATH)
        return response.text.strip()[:200]

    # ---------------------------------------------------------------- persons

    async def find_persons(
        self,
        *,
        page_number: int = 1,
        page_size: int = 50,
        queries: list[dict[str, Any]] | None = None,
    ) -> PersonPage:
        """صفحهٔ اشخاص — پایهٔ سینک مخاطبین.

        ``queries``: همان ساختار CrmObjectFindQueryModel:
        ``[{"LogicalOperator": 0, "Field": "...", "Operator": 0, "Value": "..."}]``
        (LogicalOperator: 0=And/1=Or — Operator: 0=Equals/11=TextStartsWith/12=TextContains …)
        """
        body: dict[str, Any] = {
            "TypeKey": self._person_type_key,
            "Queries": queries or [],
            "Orders": [],
            "SelectFields": [],
            "PageNumber": page_number,
            "PageSize": page_size,
        }
        response = await self._request("POST", _PERSON_FIND_PATH, json_body=body)
        payload = _json(response)
        # ⭐ گارد غیر-dict: اگر سرور آرایه/اسکالر برگرداند، ``.get`` کرش می‌کرد و
        # کل بچ سینک را قطع می‌کرد (get_person همین گارد را دارد).
        if not isinstance(payload, dict):
            raise CrmError(
                "crm_person_bad_payload",
                "پاسخ person/find ساختار dict ندارد.",
                transient=False,
            )
        data = payload.get("data")
        if data is None:
            data = payload.get("Data")  # برخی نسخه‌ها PascalCase برمی‌گردانند
        items = data if isinstance(data, list) else []
        total = payload.get("total", payload.get("Total"))
        return PersonPage(
            total=(
                int(total) if isinstance(total, (int, str)) and str(total).isdigit() else len(items)
            ),
            items=[i for i in items if isinstance(i, dict)],
            page_number=page_number,
        )

    async def get_person(self, person_id: str) -> dict[str, Any]:
        """جزئیات کامل یک شخص (PhoneContacts، ایمیل، ...)."""
        response = await self._request("POST", _PERSON_GET_PATH, json_body={"Id": person_id})
        payload = _json(response)
        if not isinstance(payload, dict):
            raise CrmError(
                "crm_person_bad_payload", "پاسخ person/get ساختار dict ندارد.", transient=False
            )
        return payload

    # ------------------------------------------------------------------ note

    async def find_notes_for_identity(self, identity_id: str) -> list[dict[str, Any]]:
        """جست‌وجوی یادداشت‌های یک هویت (best-effort) — برای dedup پیش از ثبت.

        ⭐ انگیزه: در retry بعد از timeout نباید یادداشت تکراری ثبت شود
        (timeout یعنی «شاید ثبت شده ولی پاسخ گم شده»). REST هیچ endpoint
        جست‌وجوی تضمین‌شده‌ای در کلاینت رسمی ندارد، پس کاندیداهای
        ``note/find``/``businessnote/find`` را به‌ترتیب امتحان می‌کنیم؛ اگر
        هیچ‌کدام جواب نداد (404/400/خطا)، لیست خالی برمی‌گردد → dedup خاموش
        و ثبت ادامه می‌یابد (نه خطا، نه تکرار اجباری).

        کوئری بر اساس ``IdentityId`` با Operator Equals (0) ساخته می‌شود؛ پاسخ
        می‌تواند ``data`` یا ``Data`` باشد (PascalCase در نسخه‌های legacy).
        """
        if not identity_id:
            return []
        body: dict[str, Any] = {
            "Queries": [
                {
                    "LogicalOperator": 0,
                    "Field": "IdentityId",
                    "Operator": 0,  # Equals
                    "Value": identity_id,
                }
            ],
            "Orders": [],
            "SelectFields": [],
            "PageNumber": 1,
            "PageSize": 50,
        }
        for path in _NOTE_FIND_CANDIDATES:
            try:
                response = await self._request(
                    "POST", path, json_body=body, passthrough=(404, 400)
                )
            except CrmError:
                # خطای شبکه/احراز هویت → کاندیدای بعدی یا همه خاموش
                continue
            if response.status_code in (404, 400):
                continue  # این endpoint وجود ندارد یا بدنه را نمی‌پذیرد
            payload = _json(response, default={})
            if not isinstance(payload, dict):
                continue
            data = payload.get("data") or payload.get("Data")
            if isinstance(data, list):
                self._note_find_path = path
                return [n for n in data if isinstance(n, dict)]
        return []

    async def create_note(
        self,
        *,
        identity_id: str,
        subject: str,
        content: str,
        crm_object_type_code: str = "",
    ) -> str | None:
        """ثبت یادداشت (سابقهٔ بله) روی هویت مشتری — تشخیص خودکار endpoint/فیلد.

        کاندیدها: (endpoint × فیلد متن). اولین ترکیب موفق کش می‌شود تا
        فراخوانی‌های بعدی فقط یک درخواست بزنند. 404/400 برای همهٔ کاندیداها →
        خطای قطعی با راهنمای روشن (تا لایهٔ بالاتر SOAP را امتحان کند یا
        NEEDS_REVIEW شود).
        """
        base_body: dict[str, Any] = {
            "Subject": subject,
            "IdentityId": identity_id,
        }
        if crm_object_type_code:
            base_body["CrmObjectTypeCode"] = crm_object_type_code

        endpoints = (self._note_endpoint,) if self._note_endpoint else _NOTE_ENDPOINT_CANDIDATES
        styles = (self._note_body_style,) if self._note_body_style else _NOTE_BODY_STYLES
        last_error: CrmError | None = None

        for endpoint in endpoints:
            for style in styles:
                body = {**base_body, style: content}
                # 404/400 «رفع نمی‌شوند» تا خود create_note تصمیم بگیرد:
                # 404 = این endpoint وجود ندارد (کاندیدای بعدی)؛
                # 400 = فیلد متن این endpoint را نمی‌پذیرد (سبک بعدی).
                response = await self._request(
                    "POST", endpoint, json_body=body, passthrough=(404, 400)
                )
                if response.status_code == 404:
                    last_error = CrmError(
                        "crm_note_endpoint_not_found",
                        f"مسیر REST ثبت یادداشت ({endpoint}) روی این سرور وجود ندارد.",
                        transient=False,
                    )
                    break  # این endpoint وجود ندارد؛ کاندیدای بعدی
                if response.status_code == 400:
                    last_error = CrmError(
                        "crm_note_body_rejected",
                        f"بدنهٔ یادداشت با فیلد {style} رد شد (400): {response.text[:200]}",
                        transient=False,
                    )
                    continue
                payload = _json(response, default={})
                # ⭐ گارد غیر-dict: برخی endpointها یادداشت را به‌صورت آرایهٔ شناسه
                # برمی‌گردانند؛ ``.get`` روی list کرش می‌کرد.
                if not isinstance(payload, dict):
                    payload = {}
                # ⭐ رفع باگ «سینک مشکل دارد — ردیف SYNCED ولی سابقه ثبت نشده»:
                # برخی نصب‌های پیام‌گستر خطای منطقی (اعتبارسنجی/مجوز/identity نامعلوم)
                # را با HTTP 200 و پاکت ``{"Success": false, "Message": …}``
                # برمی‌گردانند. بدون این گارد، پاسخ موفق فرض می‌شد، ردیف صف
                # SYNCED می‌شد و سابقه برای همیشه از پرونده جا می‌ماند (از دست
                # رفتن بی‌صدای داده). اکنون رد شدنِ صریح = CrmError قطعی →
                # ردیف NEEDS_REVIEW با پیام واقعی سرور، نه SYNCED کاذب.
                success_flag = payload.get("Success", payload.get("success"))
                if success_flag is False:
                    server_msg = str(
                        payload.get("Message")
                        or payload.get("message")
                        or payload.get("Error")
                        or ""
                    )[:200]
                    raise CrmError(
                        "crm_note_rejected",
                        "پیام‌گستر ثبت سابقه را رد کرد (HTTP 200 با "
                        f"Success:false): {server_msg or 'بدون پیام'}",
                        transient=False,
                    )
                crm_id = (
                    payload.get("CrmId")
                    or payload.get("crmId")
                    or payload.get("Id")
                    or payload.get("id")
                )
                self._note_endpoint = endpoint
                self._note_body_style = style
                logger.info(
                    "سابقهٔ بله REST ثبت شد (endpoint=%s, style=%s, crm_id=%s)",
                    endpoint,
                    style,
                    crm_id,
                )
                return str(crm_id) if crm_id else None
        if self._note_endpoint and self._note_body_style:
            # ترکیب کش‌شده قبلاً جواب داده بود ولی این بار 404/400 گرفت؟
            # کش را باطل کن تا دفعهٔ بعد دوباره تشخیص بدهیم.
            self._note_endpoint = None
            self._note_body_style = None
        raise last_error or CrmError(
            "crm_note_unsupported",
            "هیچ‌کدام از مسیرهای REST ثبت یادداشت روی این سرور جواب نداد؛ "
            "از حالت SOAP (wsdl_url) استفاده کنید یا مسیر دقیق را در "
            "note_endpoint تنظیم کنید.",
            transient=False,
        )

    # ---------------------------------------------------------------- verify

    async def verify(self) -> tuple[bool, str]:
        """تأیید کامل و «واقعی» اتصال: auth → GET /api → شمارش اشخاص.

        خروجی detail فارسی و برای نمایش مستقیم در پنل است؛ شامل تعداد کل اشخاص
        می‌شود تا کاربر مطمئن شود حساب سرویس، دسترسی خواندن هم دارد.
        """
        try:
            token = await self.authenticate(force=True)
        except CrmError as exc:
            return False, f"احراز هویت ناموفق: {exc}"
        try:
            await self.ping()
        except CrmError as exc:
            return (
                False,
                f"توکن صادر شد ({token.auth_path}) اما فراخوانی GET /api ناموفق بود: {exc}",
            )
        try:
            page = await self.find_persons(page_number=1, page_size=1)
            total = page.total
        except CrmError as exc:
            # ⭐ رفع باگ: نسخهٔ قبلی اینجا True برمی‌گرداند — گمراه‌کننده بود.
            # خواندن اشخاص هم مبنای «سینک مخاطبین» است و هم منبع identity برای
            # ثبت «سابقهٔ بله» در پرونده؛ اگر find_persons خطا بدهد، اتصال
            # «تأییدنشده» باید گزارش شود تا کاربر بداند هر دو سینک کار نخواهند
            # کرد و دسترسی مشاهدهٔ اشخاص را به حساب سرویس بدهد.
            return False, (
                f"احراز هویت REST موفق بود ({token.auth_path}) اما خواندن اشخاص "
                f"ناموفق است: {exc} — حساب سرویس باید دسترسی «مشاهدهٔ اشخاص/هویت‌ها» "
                "داشته باشد؛ بدون آن سینک مخاطبین کار نمی‌کند."
            )
        return True, (
            f"اتصال پیام‌گستر تأیید شد (REST، {token.auth_path}) — تعداد اشخاص قابل سینک: {total}"
        )

    # --------------------------------------------------------------- internal

    async def _request(
        self,
        method: str,
        path: str,
        *,
        json_body: dict[str, Any] | None = None,
        passthrough: tuple[int, ...] = (),
    ) -> httpx.Response:
        """فراخوانی با Bearer؛ روی 401 یک‌بار re-auth و تکرار درخواست.

        ``passthrough``: وضعیت‌هایی که به‌جای raise، خودِ Response برمی‌گردد
        تا فراخواننده تصمیم بگیرد (today فقط verify از آن استفاده می‌کند).
        """
        await self.authenticate()
        assert self._token is not None
        response = await self._send(method, path, json_body)
        if response.status_code == 401:
            await self.authenticate(force=True)
            response = await self._send(method, path, json_body)
        if response.status_code in passthrough:
            return response
        if response.status_code >= 400:
            raise _to_error(response, path)
        return response

    async def _send(
        self, method: str, path: str, json_body: dict[str, Any] | None
    ) -> httpx.Response:
        assert self._token is not None
        try:
            return await self._client.request(
                method,
                path,
                json=json_body,
                headers={"Authorization": f"Bearer {self._token.access}"},
            )
        except httpx.TimeoutException as exc:
            raise CrmError(
                "crm_timeout",
                f"زمان پاسخ پیام‌گستر به {path} تمام شد ({self._timeout.read:.0f}s) — "
                "سرور شلوغ است؛ چند لحظه بعد تکرار می‌شود.",
                transient=True,
            ) from exc
        except httpx.ConnectError as exc:
            raise CrmError(
                "crm_connect_failed",
                f"اتصال به {self._base_url} برقرار نشد: {exc} — نشانی سرور، DNS، "
                "فایروال و در صورت گواهی self-signed گزینهٔ verify_ssl=false را بررسی کنید.",
                transient=True,
            ) from exc
        except httpx.HTTPError as exc:
            raise CrmError(
                "crm_http_error", f"خطای شبکه روی {path}: {exc}", transient=True
            ) from exc


# ---------------------------------------------------------------------- helpers


def _parse_token(response: httpx.Response, auth_path: str) -> _Token | None:
    try:
        payload = response.json()
    except ValueError:
        return None
    # ⭐ برخی استقرارهای legacy توکن را به‌صورت رشتهٔ خالی/اسکالر برمی‌گردانند؛
    # ``.get`` روی غیر-dict کرش می‌کرد و auth با AttributeError سقوط می‌کرد.
    if not isinstance(payload, dict):
        return None
    access = (
        payload.get("access_token")
        or payload.get("AccessToken")
        or payload.get("token")
        or payload.get("Token")
    )
    if not access:
        return None
    expires_in = payload.get("expires_in") or payload.get("ExpiresIn") or 3600
    try:
        expires_in = int(expires_in)
    except (TypeError, ValueError):
        expires_in = 3600
    return _Token(
        access=str(access),
        expires_at=time.monotonic() + max(60, expires_in - _TOKEN_EARLY_REFRESH_S),
        auth_path=auth_path,
    )


def _auth_error(status_code: int, path: str) -> CrmError:
    if status_code == 401:
        return CrmError(
            "crm_invalid_credentials",
            "نام کاربری یا رمز عبور پیام‌گستر نادرست است (401).",
            transient=False,
        )
    return CrmError(
        "crm_account_locked",
        "حساب پیام‌گستر موقتاً قفل شده است (403 — معمولاً به‌خاطر تلاش‌های زیاد؛ "
        "چند دقیقه صبر کنید یا رمز را از پنل ریست کنید).",
        transient=False,
    )


def _to_error(response: httpx.Response, path: str) -> CrmError:
    status = response.status_code
    snippet = response.text[:200]
    if status == 404:
        return CrmError(
            "crm_endpoint_not_found",
            f"مسیر {path} روی این سرور وجود ندارد (404) — نسخهٔ پیام‌گستر شما "
            "شاید مسیر متفاوتی دارد.",
            transient=False,
        )
    if status in (401, 403):
        return _auth_error(status, path)
    if status >= 500:
        return CrmError(
            "crm_server_error",
            f"سرور پیام‌گستر خطای {status} روی {path} داد: {snippet}",
            transient=True,
        )
    return CrmError(
        "crm_client_error",
        f"پاسخ {status} از {path}: {snippet}",
        transient=False,
    )


def _json(response: httpx.Response, *, default: Any = None) -> Any:
    try:
        return response.json()
    except ValueError:
        if default is not None:
            return default
        raise CrmError(
            "crm_bad_json",
            f"پاسخ {response.request.url} ساختار JSON معتبر ندارد: {response.text[:200]}",
            transient=False,
        ) from None
