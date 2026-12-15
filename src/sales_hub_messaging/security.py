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
_plaintext_warned = False


def init(master_key: str) -> None:
    global _fernet, _key_provided
    if master_key:
        _fernet = Fernet(master_key.encode())
        _key_provided = True
    else:
        # ⭐ هشدار صریح: در production این یعنی همهٔ توکن‌ها/handle‌ها plaintext
        # ذخیره می‌شوند. برای سخت‌گیری بیشتر، ``SHM_REQUIRE_ENCRYPTION=1`` را
        # تنظیم کنید تا startup (نه این ماژول) با خطا متوقف شود.
        logger.error(
            "SHM_SECURITY__MASTER_KEY تنظیم نشده — مقادیر حساس بدون رمزنگاری "
            "ذخیره می‌شوند. این حالت فقط برای محیط توسعه است؛ در production "
            "حتماً MASTER_KEY را از Secret Manager تنظیم کنید."
        )
        warnings.warn(
            "SHM_SECURITY__MASTER_KEY تنظیم نشده است؛ مقادیر بدون رمزنگاری ذخیره "
            "می‌شوند. این حالت فقط برای محیط توسعه است.",
            stacklevel=2,
        )


def encrypt(value: str) -> str:
    global _plaintext_warned
    if _fernet is None:
        # ⭐ در هر فراخوانی واقعی encrypt بدون کلید، یک‌بار ERROR لاگ می‌شود تا
        # در لاگ‌های production بی‌صدا نماند (هشدار init ممکن است جا بیفتد).
        if not _plaintext_warned:
            _plaintext_warned = True
            logger.error(
                "encrypt() بدون MASTER_KEY فراخوانی شد — مقدار plaintext ذخیره شد."
            )
        return value
    return _fernet.encrypt(value.encode()).decode()


def decrypt(value: str) -> str:
    if _fernet is None:
        # ⭐ رفع باگ fail-open: نسخهٔ قبلی همیشه مقدار خام را برمی‌گرداند. اگر
        # MASTER_KEY روزی تنظیم شده (ciphertext ذخیره شده) و بعد خالی/فراموش
        # شده باشد، decrypt ciphertext خام را برمی‌گرداند → json.loads در
        # store.get_connection_config/get_crm_config کرش می‌کند یا ciphertext
        # در trace نشت می‌کند. حالا اگر مقدار شکل ciphertext فرنت داشته باشد
        # (پیشوند gAAAAA) fail-CLOSED می‌شود؛ فقط plaintext واقعی round-trip
        # می‌ماند (سازگار با dev بدون کلید).
        if isinstance(value, str) and value.startswith("gAAAAA"):
            raise ValueError(
                "رمزگشایی ناموفق؛ مقدار ciphertext است ولی MASTER_KEY تنظیم "
                "نشده. SHM_SECURITY__MASTER_KEY را تنظیم کنید."
            )
        return value
    try:
        return _fernet.decrypt(value.encode()).decode()
    except InvalidToken as exc:  # pragma: no cover
        raise ValueError("رمزگشایی ناموفق؛ MASTER_KEY تغییر کرده است.") from exc


def lookup_hash(value: str) -> str:
    return hashlib.sha256(value.encode()).hexdigest()


def is_encryption_active() -> bool:
    return _key_provided
