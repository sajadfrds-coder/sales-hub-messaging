"""گاردهای شبکه برای جلوگیری از SSRF.

مستأجران می‌توانند ``base_url`` / ``wsdl_url`` / ``note_endpoint`` کانال‌ها و
سرور پیام‌گستر خود را وارد کنند. بدون اعتبارسنجی، یک مستأجر می‌تواند آداپتور
را به سمت نقاط داخلی (metadata cloud، localhost، سرویس‌های خصوصی) هدایت کند و
پاسخ/خطا را از طریق رشتهٔ ``detail`` برگرداند (SSRF). این ماژول URL را اعتبارسنجی
می‌کند: scheme مجاز، host قابل resolve، و رد بازه‌های خصوصی/حلقهٔ محلی/لینک-محلی.

در محیط توسعه (``SHM_ALLOW_PRIVATE_NET=1``) بازه‌های خصوصی مجاز می‌شوند تا
تست محلی (localhost CRM) ممکن بماند؛ در production باید خاموش باشد.
"""

from __future__ import annotations

import ipaddress
import os
import socket
from urllib.parse import urlparse

_ALLOWED_SCHEMES = ("http", "https")


class UrlValidationError(ValueError):
    """URL خروجی نامعتبر است (scheme/Host/بازهٔ خصوصی)."""


def allow_private_net() -> bool:
    """در development ممکن است CRM روی localhost باشد."""
    return os.environ.get("SHM_ALLOW_PRIVATE_NET", "") in ("1", "true", "yes")


def validate_outbound_url(url: str, *, field: str = "base_url") -> str:
    """اعتبارسنجی URL خروجی و بازگرداندن فرمت نرمال‌شده.

   _raises ``UrlValidationError`` اگر scheme نامعتبر، host نامرئی، یا host به بازهٔ
    خصوصی/حلقهٔ محلی/لینک-محلی اشاره کند (مگر در حالت توسعه).
    """
    if not url:
        raise UrlValidationError(f"{field} خالی است")
    parsed = urlparse(url.strip())
    scheme = (parsed.scheme or "").lower()
    if scheme not in _ALLOWED_SCHEMES:
        raise UrlValidationError(
            f"{field} باید با scheme http/https باشد (دریافتی: {scheme or '—'})"
        )
    host = (parsed.hostname or "").lower()
    if not host:
        raise UrlValidationError(f"{field} بدون host معتبر است")
    # اگر host یک IP litteral است مستقیم بررسی کن؛ وگرنه resolve کن تا CNAME به
    # بازهٔ خصوصی هم گرفته شود.
    try:
        infos = socket.getaddrinfo(host, None)
    except OSError as exc:
        raise UrlValidationError(f"{field}: resolve نشد ({exc})") from exc
    if not infos:
        raise UrlValidationError(f"{field}: هیچ آدرس IP یافت نشد")
    for info in infos:
        ip = info[4][0]
        try:
            ipobj = ipaddress.ip_address(ip)
        except ValueError:
            continue
        is_priv = ipobj.is_private or ipobj.is_loopback or ipobj.is_link_local or ipobj.is_reserved
        if is_priv and not allow_private_net():
            raise UrlValidationError(
                f"{field}: host به بازهٔ خصوصی/محلی اشاره می‌کند ({ip})؛ "
                "در production مجاز نیست. (SHM_ALLOW_PRIVATE_NET=1 برای dev)"
            )
    return url.strip()
