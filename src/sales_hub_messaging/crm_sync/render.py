"""رندر «سابقهٔ بله» برای پروندهٔ مشتری پیام‌گستر (BusinessNote).

دو نوع سابقه از صف ``crm_activity_sync`` رندر می‌شود:

* ``outbound`` — پیام ارسالی ما به مشتری در بله (کمپین/فایل + وضعیت تحویل)؛
* ``inbound`` — پیام دریافتی از مشتری در بله (پاسخ/سؤال مشتری یا استارتِ بات).

خروجی هر دو، (Subject, Content) فارسیِ خوانا برای کارشناس فروش در پروندهٔ
مشتری است. ``render_business_note`` از نسخهٔ جنگ‌آزمودهٔ قبلی بازیابی شده و
فرمتش حفظ شده است تا سابقه‌های قدیمیِ صف با فرمت جدید ناسازگار نشوند.
"""

from __future__ import annotations

from typing import Any


def render_business_note(payload: dict[str, Any]) -> tuple[str, str]:
    """ساخت Subject/Content سابقهٔ «ارسال بله» از payload صف همگام‌سازی."""
    platform = payload["platform"]
    result = payload["result"]
    files = payload.get("files", [])
    names = "، ".join(f.get("name", "") for f in files) or "—"

    subject = f"[{payload.get('marker', 'SH')}] ارسال محتوای فروش ({platform}) — نتیجه: {result}"

    lines = [
        f"کانال: {platform}",
        f"نتیجهٔ ارسال: {result}",
        f"فایل‌ها: {names}",
        f"متن پیام: {payload.get('message_text') or '—'}",
        f"کارشناس: {payload.get('created_by', '—')}",
    ]
    for f in files:
        parts = [f"  • {f.get('name')} — {f.get('status')}"]
        if f.get("external_message_id"):
            parts.append(f"شناسهٔ پیام: {f['external_message_id']}")
        if f.get("ref_code"):
            parts.append(f"کد پیگیری: {f['ref_code']}")
        lines.append(" | ".join(parts))
    if payload.get("crm_opportunity_id"):
        lines.append(f"فرصت فروش: {payload['crm_opportunity_id']}")
    if result == "UNKNOWN":
        lines.append("توجه: وضعیت ارسال «نامشخص» است؛ پیام ممکن است رسیده باشد.")
    return subject, "\n".join(lines)


def render_inbound_note(payload: dict[str, Any]) -> tuple[str, str]:
    """ساخت Subject/Content سابقهٔ «دریافت پیام مشتری در بله».

    این سابقه‌ها مهم‌ترین بخش «پروندهٔ مشتری» هستند: سؤال/پاسخ واقعی مشتری که
    تا امروز فقط در لاگ وب‌هوک می‌نشست و کارشناس فروش هرگز آن را نمی‌دید.
    """
    platform = payload.get("platform", "bale")
    text = (payload.get("text") or "").strip() or "—"
    is_start = bool(payload.get("is_start"))
    kind = "استارت ربات" if is_start else "پیام دریافتی"
    subject = (
        f"[SH] {kind} مشتری ({platform})"
        f" — {payload.get('occurred_at', '')}"
    )

    lines = [
        f"نوع: {kind} (ورودی از مشتری)",
        f"کانال: {platform}",
        f"زمان: {payload.get('occurred_at', '—')}",
        f"شناسهٔ گفتگو: {payload.get('chat_id') or '—'}",
        f"متن پیام: {text}",
    ]
    if payload.get("ref_code"):
        lines.append(f"کد پیگیری استارت: {payload['ref_code']}")
    if payload.get("update_key"):
        lines.append(f"شناسهٔ Update: {payload['update_key']}")
    return subject, "\n".join(lines)


def render_note(payload: dict[str, Any]) -> tuple[str, str]:
    """مسیریاب رندر بر اساس ``direction`` در payload صف."""
    if payload.get("direction") == "inbound":
        return render_inbound_note(payload)
    return render_business_note(payload)
