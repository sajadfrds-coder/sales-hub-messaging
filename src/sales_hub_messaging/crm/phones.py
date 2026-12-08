"""نرمال‌سازی شماره تلفن ایران — مشترک بین سینک مخاطبین، سفیر بله و جست‌وجو.

فرمت مرجع سیستم برای موبایل ایران: ``989XXXXXXXXX`` (بدون + و صفر ابتدایی) —
همان فرمتی که سرویس سفیر بله می‌پذیرد (docs.bale.ai/safir: شماره باید با 98 شروع شود).

منابع شماره در پیام‌گستر (PersonGetResult.PhoneContacts):
    PhoneNumber + ContinuedNumber + Extension + PhoneType + Default
پس از نرمال‌سازی، «موبایل» = شمارهٔ ۱۳ رقمیِ ``989...`` (اپراتورهای موبایل ایران
همگی با 9 پس از 98 شروع می‌شوند).
"""

from __future__ import annotations

import json
import re
from typing import Any

# ارقام فارسی (۰-۹) و عربی (٠-٩) → لاتین
_DIGIT_TRANSLATION = str.maketrans("۰۱۲۳۴۵۶۷۸۹٠١٢٣٤٥٦٧٨٩", "01234567890123456789")

_NON_DIGIT_RE = re.compile(r"\D+")

#: پیشوندهای «ایران» که باید به 98 فروکاست شوند
_IRAN_PREFIXES = ("0098", "098", "98", "0")

#: کلیدهای نوع تلفن که نشانهٔ موبایل‌اند (فارسی/انگلیسی)
_MOBILE_TYPE_MARKERS = ("mobile", "gsm", "cell", "همراه", "موبایل", "گوشی")


def normalize_iran_mobile(raw: str | int | None) -> str | None:
    """نرمال‌سازی شمارهٔ موبایل ایران به ``989XXXXXXXXX``؛ نامعتبر → None.

    پذیرفته‌ها: 09121234567 / +989121234567 / 00989121234567 / 989121234567 /
    9121234567 / ارقام فارسی / فاصله و خط تیرهٔ اضافی.
    خروجی فقط برای شماره‌های «موبایل» (98 + 9XXXXXXXXX) است؛ شمارهٔ ثابت و
    ناقص None برمی‌گردد.
    """
    if raw is None:
        return None
    digits = _NON_DIGIT_RE.sub("", str(raw).strip().translate(_DIGIT_TRANSLATION))
    if not digits:
        return None
    for prefix in _IRAN_PREFIXES:
        if digits.startswith(prefix) and len(digits) > len(prefix):
            digits = digits[len(prefix) :]
            break
    # پس از حذف پیشوند باید دقیقاً ۱۰ رقم با شروع 9 باشد (9121234567)
    if len(digits) != 10 or not digits.startswith("9"):
        return None
    return f"98{digits}"


def normalize_any_phone(raw: str | int | None) -> str | None:
    """نرمال‌سازی «هر» شمارهٔ تماس ایران به فرمت بین‌المللی بدون +.

    موبایل → 989XXXXXXXXX؛ ثابت (02188887777 → 982188887777).
    نامعتبر/ناقص → None. برای صف phones_json استفاده می‌شود.

    رفع باگ: پیش‌تر حلقهٔ حذف پیشوند، «0» ابتدایی ثابت‌ها را حذف می‌کرد و
    سپس شرط ``startswith("0")`` شمارهٔ باقی‌مانده (2188887777) را رد می‌کرد؛
    یعنی همهٔ ثابت‌های شهری به‌اشتباه None می‌شدند.
    """
    if raw is None:
        return None
    digits = _NON_DIGIT_RE.sub("", str(raw).strip().translate(_DIGIT_TRANSLATION))
    if not digits:
        return None
    for prefix in _IRAN_PREFIXES:
        if digits.startswith(prefix) and len(digits) > len(prefix):
            digits = digits[len(prefix) :]
            break
    # پس از حذف پیشوند بین‌المللی، NSN ایران دقیقاً ۱۰ رقم است:
    #   موبایل 9XXXXXXXXX | ثابت = کد شهر (بدون 0) + شماره (مثل 2188887777)
    if len(digits) == 10 and digits[0] != "0":
        return f"98{digits}"
    # ۱۱ رقم با 0 ابتدایی (02188887777) → NSN با صفر اضافه
    if len(digits) == 11 and digits.startswith("0"):
        return f"98{digits[1:]}"
    return None


def pick_mobile_phone(
    phone_contacts: list[dict[str, Any]] | None,
) -> tuple[str | None, list[dict[str, Any]]]:
    """انتخاب بهترین شمارهٔ موبایل از PhoneContacts پیام‌گستر + خلاصهٔ همهٔ شماره‌ها.

    اولویت: (1) شمارهٔ ``Default=true`` که موبایل است؛ (2) اولین شماره‌ای که
    ``PhoneType`` آن موبایل است؛ (3) اولین شمارهٔ موبایلیِ ساده.

    خروجی: (mobile یا None، phones-json-آماده برای ذخیره)
    """
    result: list[dict[str, Any]] = []
    mobile: str | None = None
    mobile_from_type: str | None = None
    for contact in phone_contacts or []:
        raw = str(contact.get("PhoneNumber") or "").strip()
        continued = str(contact.get("ContinuedNumber") or "").strip()
        full = f"{raw}{continued}" if continued else raw
        normalized = normalize_iran_mobile(full)
        phone_type = str(contact.get("PhoneType") or "")
        is_default = bool(contact.get("Default"))
        entry = {
            # نرمال‌سازی «هر» شماره (موبایل و ثابت)؛ fallback به متن خام
            "phone": normalize_any_phone(full) or full or "",
            "type": phone_type,
            "default": is_default,
            "valid_mobile": normalized is not None,
        }
        result.append(entry)
        if normalized is None:
            continue
        if is_default and mobile is None:
            mobile = normalized
        if mobile_from_type is None and _is_mobile_type(phone_type):
            mobile_from_type = normalized
    if mobile is None:
        mobile = mobile_from_type
    if mobile is None:
        for entry in result:
            if entry["valid_mobile"]:
                mobile = entry["phone"]
                break
    return mobile, result


def _is_mobile_type(phone_type: str) -> bool:
    lowered = phone_type.strip().lower()
    return any(marker in lowered for marker in _MOBILE_TYPE_MARKERS)


def render_phones_json(phones: list[dict[str, Any]]) -> str:
    """json پایدار برای ذخیره در ستون phones_json (کلیدها ثابت، بدون فاصله)."""
    return json.dumps(phones, ensure_ascii=False, separators=(",", ":"))
