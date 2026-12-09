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


class BaseHttpAdapter:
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
            follow_redirects=True,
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
            raise TransientSendError(
                "rate_limited", "429 از سرویس‌دهنده", detail={"body": _safe_body(response)}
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
        request_timeout = (
            httpx.Timeout(timeout_s, connect=5.0, pool=5.0) if timeout_s else None
        )
        try:
            response = await self._client.post(
                path, json=json, data=data, files=files, timeout=request_timeout
            )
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
    try:
        return _parse_json(response)
    except ValueError:
        return {"raw": response.text[:512]}  # متن ممکن است توکن/PII داشته باشد؛ کوتاه می‌کنیم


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
