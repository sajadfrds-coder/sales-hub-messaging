"""رمزنگاری ستون‌های حساس (توکن‌ها و شناسه مقصد مشتری) — FR-017.

الگوی استفاده:
    ``handle_encrypted = encrypt(handle)``  و  ``handle_hash = lookup_hash(handle)``

* ``lookup_hash`` فقط برای جست‌وجو/یکتایی است و مقدار اصلی را آشکار نمی‌کند.
* در نبود ``MASTER_KEY`` (محیط dev) با هشدار، plaintext ذخیره می‌شود.
"""

from __future__ import annotations

import hashlib
import logging
import warnings

from cryptography.fernet import Fernet, InvalidToken

logger = logging.getLogger(__name__)

_fernet: Fernet | None = None
_key_provided = False


def init(master_key: str) -> None:
    global _fernet, _key_provided
    if master_key:
        _fernet = Fernet(master_key.encode())
        _key_provided = True
    else:
        warnings.warn(
            "SHM_SECURITY__MASTER_KEY تنظیم نشده است؛ مقادیر بدون رمزنگاری ذخیره "
            "می‌شوند. این حالت فقط برای محیط توسعه است.",
            stacklevel=2,
        )


def encrypt(value: str) -> str:
    if _fernet is None:
        return value
    return _fernet.encrypt(value.encode()).decode()


def decrypt(value: str) -> str:
    if _fernet is None:
        return value
    try:
        return _fernet.decrypt(value.encode()).decode()
    except InvalidToken as exc:  # pragma: no cover
        raise ValueError("رمزگشایی ناموفق؛ MASTER_KEY تغییر کرده است.") from exc


def lookup_hash(value: str) -> str:
    return hashlib.sha256(value.encode()).hexdigest()


def is_encryption_active() -> bool:
    return _key_provided
