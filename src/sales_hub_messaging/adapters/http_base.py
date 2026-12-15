"""پایهٔ HTTP برای همهٔ آداپتورهای Bot-API-مانند.

نکتهٔ معماری: نقشهٔ خطاها قلب ایمنی سیستم است —

* ``ConnectError/ConnectTimeout`` → درخواست هرگز به سرور نرسیده → **TRANSIENT**
* ``ReadTimeout/WriteTimeout`` → درخواست رفته ولی پاسخ نیامده؛
  ممکن است پیام ثبت شده باشد → **UNKNOWN** (ارسال مجدد خودکار ممنوع، FR-032)
* ``429`` → TRANSIENT با ``retry_after``  |  ``5xx`` → TRANSIENT
* ``سایر 4xx`` → PERMANENT (اعتبار/مجوز/مقصد نامعتبر)
"""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

import httpx

from sales_hub_messaging.domain.ports import (
    PermanentSendError,
    TransientSendError,
    UnknownSendError,
)

logger = logging.getLogger(__name__)


# حداقل نرخ آپلود فرضی برای محاسبهٔ timeout فایل‌های بزرگ (بایت/ثانیه).
# لینک‌های کند (مثلاً ۲۰۰KB/s) نباید آپلود ۵۰MB را به UNKNOWN بکشانند.
UPLOAD_ASSUMED_BPS = 200_000


def upload_timeout_s(size_bytes: int, base_s: float = 25.0) -> float:
    """timeout مقیاس‌پذیر برای آپلود فایل — رفع باگ تاریخی این پروژه:
    timeout ثابت ۲۵s روی فایل بزرگ/لینک کند به WriteTimeout (و در نتیجه
    UNKNOWN غیرضروری) می‌انجامید؛ برای آپلود، timeout با حجم فایل کشیده می‌شود.
    """
    return max(base_s, size_bytes / UPLOAD_ASSUMED_BPS)


def stat_document(file_path: Path) -> int:
    """اندازهٔ فایل پیوست را برمی‌گرداند؛ نبود فایل = خطای قطعی (نه UNKNOWN).

    بدون این پوشش، ``FileNotFoundError`` به‌عنوان خطای غیرمنتظره به worker
    می‌رسد و آیتم به‌جای FAILED به‌عنوان UNKNOWN ثبت می‌شود (ارسال مجدد ممنوع،
    صف reconcile آلوده می‌شود).
    """
    try:
        return file_path.stat().st_size
    except FileNotFoundError as exc:
        raise PermanentSendError(
            "storage_file_missing",
            f"فایل پیوست در storage یافت نشد: {file_path}",
        ) from exc
    except OSError as exc:
        raise PermanentSendError(
            "storage_file_unreadable",
            f"خواندن فایل پیوست ناموفق بود: {file_path} ({exc})",
        ) from exc


class BaseHttpAdapter:
    # ⭐ رفع باگ double-billing: آداپتورهایی که providerشان idempotency
    # server-side ندارد (Bale Bot API، Telegram Bot، Eitaa، Rubika) باید این
    # را False کنند. وقتی False است، 5xx به‌جای TransientSendError،
    # UnknownSendError پرتاب می‌کند — چون پیام ممکن است enqueue/charge شده
    # باشد و retry خودکار = ارسال/شارژ مضاعف. آداپتورهای با idempotency واقعی
    # (Bale Safir با request_id) روی True می‌مانند.
    _idempotent: bool = True

    def __init__(
        self,
        *,
        base_url: str,
        proxy: str | None = None,
        connect_timeout_s: float = 5.0,
        read_timeout_s: float = 25.0,
        default_headers: dict[str, str] | None = None,
    ) -> None:
        self._client = httpx.AsyncClient(
            base_url=base_url,
            proxy=proxy or None,
            timeout=httpx.Timeout(
                read_timeout_s, connect=connect_timeout_s, pool=connect_timeout_s
            ),
            headers={"User-Agent": "SalesHub-Messaging/0.1", **(default_headers or {})},
            follow_redirects=False,  # L6: API endpoints نباید redirect کنند
            # ⭐ پرفورمنس: pool پیش‌فرض httpx (keepalive≈20) برای ترافیک broadcast
            # کم است → بازگشای مداوم TCP/TLS و pool_timeout کاذب. حالا 256 اتصال
            # هم‌زمان و 64 keepalive با HTTP/2 multiplex (بله/تلگرام HTTP/2 دارند)
            # → ترافیک burst بدون افت TLS handshake.
            limits=httpx.Limits(
                max_connections=256,
                max_keepalive_connections=64,
                keepalive_expiry=30.0,
            ),
            http2=True,
        )

    async def close(self) -> None:
        await self._client.aclose()

    async def _get(
        self, path: str, *, params: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        """GET با همان نقشهٔ خطای ``_post`` (اتصال→موقت، 429/5xx→موقت، ۴xx→_HttpError)."""
        try:
            response = await self._client.get(path, params=params)
        except httpx.ConnectTimeout as exc:
            raise TransientSendError("connect_timeout", str(exc)) from exc
        except httpx.ConnectError as exc:
            raise TransientSendError("connect_error", str(exc)) from exc
        except httpx.PoolTimeout as exc:
            raise TransientSendError("pool_timeout", str(exc)) from exc
        except (httpx.ReadTimeout, httpx.WriteTimeout) as exc:
            raise UnknownSendError("read_timeout", str(exc)) from exc
        except httpx.TransportError as exc:
            raise UnknownSendError("transport_error", str(exc)) from exc

        if response.status_code == 429:
            retry_after = _extract_retry_after(response)
            raise TransientSendError(
                "rate_limited",
                f"429 از سرویس‌دهنده؛ retry_after={retry_after}",
                retry_after_s=retry_after,
                detail={"body": _safe_body(response)},
            )
        if response.status_code >= 500:
            raise TransientSendError(
                f"http_{response.status_code}", detail={"body": _safe_body(response)}
            )
        if response.status_code >= 400:
            raise _HttpError(response.status_code, _safe_body(response))
        return _parse_json(response)

    async def _post(
        self,
        path: str,
        *,
        json: dict[str, Any] | None = None,
        data: dict[str, Any] | None = None,
        files: dict[str, Any] | None = None,
        timeout_s: float | None = None,
    ) -> dict[str, Any]:
        # وقتی timeout_s نداریم، timeout را اصلا پاس نمی‌دهیم تا httpx
        # از timeout پیش‌فرض کلاینت (25s read / 5s connect) استفاده کند.
        # نسخهٔ قبلی timeout=None پاس می‌داد که ALL TIMEOUTS را غیرفعال می‌کرد.
        kwargs: dict[str, Any] = {"json": json, "data": data, "files": files}
        if timeout_s:
            kwargs["timeout"] = httpx.Timeout(timeout_s, connect=5.0, pool=5.0)
        try:
            response = await self._client.post(path, **kwargs)
        except httpx.ConnectTimeout as exc:
            raise TransientSendError("connect_timeout", str(exc)) from exc
        except httpx.ConnectError as exc:
            raise TransientSendError("connect_error", str(exc)) from exc
        except httpx.PoolTimeout as exc:
            raise TransientSendError("pool_timeout", str(exc)) from exc
        except (httpx.ReadTimeout, httpx.WriteTimeout) as exc:
            # درخواست ممکن است در سمت سرور کامل شده باشد → هرگز خودکار تکرار نشود
            raise UnknownSendError("read_timeout", str(exc)) from exc
        except httpx.TransportError as exc:
            # سایر خطاهای انتقال (بستر نامشخص) → محافظه‌کارانه UNKNOWN
            raise UnknownSendError("transport_error", str(exc)) from exc

        if response.status_code == 429:
            retry_after = _extract_retry_after(response)
            raise TransientSendError(
                "rate_limited",
                f"429 از سرویس‌دهنده؛ retry_after={retry_after}",
                retry_after_s=retry_after,
                detail={"body": _safe_body(response)},
            )
        if response.status_code >= 500:
            # ⭐ API بدون idempotency: 5xx ممکن است پس از enqueue/charge رخ دهد
            # → UnknownSendError (نه Transient) تا retry خودکار دوبل‌شارژ نکند.
            if not self._idempotent:
                raise UnknownSendError(
                    f"http_{response.status_code}",
                    f"سرور {response.status_code} — ممکن است پیام ارسال شده باشد؛ "
                    "reconcile لازم (API idempotency ندارد).",
                    detail={"body": _safe_body(response)},
                )
            raise TransientSendError(
                f"http_{response.status_code}",
                detail={"body": _safe_body(response)},
            )
        if response.status_code >= 400:
            # بدنهٔ خطا را به آداپتور می‌دهیم تا خطای معنادار کانال را استخراج کند
            raise _HttpError(response.status_code, _safe_body(response))

        return _parse_json(response)


class _HttpError(PermanentSendError):
    def __init__(self, status_code: int, body: dict[str, Any]) -> None:
        super().__init__(
            f"http_{status_code}",
            f"خطای HTTP {status_code}",
            detail={"status_code": status_code, "body": body},
        )
        self.status_code = status_code
        self.body = body


def _safe_body(response: httpx.Response) -> dict[str, Any]:
    """بدنهٔ پاسخ را به‌صورت dict برمی‌گرداند؛ هرگز exception پرتاب نمی‌کند.

    ⚠️ این تابع در ساخت آرگومان ``detail=`` برای ``TransientSendError``/
    ``_HttpError`` استفاده می‌شود و نباید خطا پرتاب کند، وگرنه خطای اصلی
    (مثلاً 5xx → TRANSIENT) با خطای جایگزین (UNKNOWN) پوشانده می‌شود.
    نسخهٔ قبلی ``_parse_json`` را صدا می‌زد که ``UnknownSendError`` (نه
    ``ValueError``) پرتاب می‌کرد و بدنهٔ غیر-JSON (مثل HTML خطای nginx)
    باعث می‌شد آیتم به‌جای RETRY به‌عنوان UNKNOWN ثبت شود.
    """
    try:
        parsed = response.json()
    except ValueError:
        return {"raw": response.text[:512]}  # متن ممکن است توکن/PII داشته باشد؛ کوتاه می‌کنیم
    return parsed if isinstance(parsed, dict) else {"raw": response.text[:512]}


def _parse_json(response: httpx.Response) -> dict[str, Any]:
    try:
        parsed = response.json()
    except ValueError as exc:
        raise UnknownSendError(
            "invalid_response",
            f"پاسخ غیر JSON از سرویس‌دهنده: {response.status_code}",
        ) from exc
    if not isinstance(parsed, dict):
        raise UnknownSendError("invalid_response", "پاسخ JSON شیء نیست")
    return parsed


def _extract_retry_after(response: httpx.Response) -> int | None:
    header = response.headers.get("Retry-After")
    if header is not None:
        try:
            return int(header)
        except ValueError:
            pass
    try:
        body = response.json()
        params = body.get("parameters") or {}
        ra = params.get("retry_after")
        if isinstance(ra, int):
            return ra
    except (ValueError, AttributeError):
        pass
    return None
