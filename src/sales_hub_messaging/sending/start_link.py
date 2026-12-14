"""لینک استارت ربات — حل مشکل «کلد-استارت» (بات‌ها به کاربرِ استارت‌نکرده پیام نمی‌دهند).

چه اتفاقی می‌افتد؟ بات‌های Bale/Telegram/ایتا/روبیکا فقط می‌توانند به کسی
پیام بدهند که یک‌بار گفتگو را شروع کرده باشد (Start). برای مشتریِ تازه که از
CRM سینک شده و فقط «شماره موبایل» داریم، اولین تماس از مسیر شماره‌محور
(سفیر بله) می‌رود — و در همان پیام، لینک استارت ربات هم ارسال می‌شود تا
گیرنده با یک کلیک گفتگو با بات را شروع کند و پیام‌های بعدی (شامل فایل/PDF)
از مسیر Bot API رساننده‌تر برسند.

فرمت لینک هر پلتفرم:
  * Bale:        https://ble.ir/<bot>?start=<ref_code>
  * Telegram:    https://t.me/<bot>?start=<ref_code>
  * سفیر بله:    همان بات مقصد بله (لینک استارت باتِ همان مستأجر)
  * ایتا:        https://eitaa.com/<bot>      (پارامتر start سند رسمی ندارد)
  * روبیکا:      https://rubika.ir/<bot>      (پارامتر start سند رسمی ندارد)

``ref_code`` (مثل SH-1A2B3C4D) به‌عنوان payload استارت می‌رود تا رخداد
Start کاربر در وب‌هوک بات قابل تطبیق با مخاطب باشد.
"""

from __future__ import annotations

from typing import Any

from sales_hub_messaging.domain.enums import Channel

#: متن الصاقی — کوتاه، مؤدبانه، با یک هدف: کلیک و Start.
_APPEND_TEMPLATE = "\n\n{guide}\n{link}"
_GUIDE_TEXT = "برای دریافت مستقیم فایل‌ها و پیام‌های بعدی، لطفاً یک‌بار ربات ما را استارت کنید:"


def build_start_link(platform: Channel, bot_username: str, ref_code: str | None = None) -> str:
    """ساخت لینک استارت ربات برای کانال — ``bot_username`` بدون @."""
    bot = (bot_username or "").strip().lstrip("@")
    if not bot:
        raise ValueError("bot_username خالی است؛ لینک استارت قابل ساخت نیست.")
    payload = (ref_code or "").strip()
    if platform is Channel.TELEGRAM_BOT or platform is Channel.TELEGRAM_USER:
        base = f"https://t.me/{bot}"
    elif platform in (Channel.BALE, Channel.BALE_SAFIR, Channel.SMSIR):
        # smsir: پیامک واقعی است ولی مقصدِ لینک، ربات بله است
        base = f"https://ble.ir/{bot}"
    elif platform is Channel.EITAA:
        base = f"https://eitaa.com/{bot}"
    elif platform is Channel.RUBIKA:
        base = f"https://rubika.ir/{bot}"
    else:  # pragma: no cover — کانال جدید
        raise ValueError(f"برای کانال {platform} لینک استارت تعریف نشده است.")
    if payload and platform in (
        Channel.BALE, Channel.BALE_SAFIR, Channel.SMSIR,
        Channel.TELEGRAM_BOT, Channel.TELEGRAM_USER,
    ):
        return f"{base}?start={payload}"
    return base


def append_start_link(
    message: str, platform: Channel, bot_username: str, ref_code: str | None = None
) -> str:
    """الصاق بلوک استارت به متن پیام/زیرنویس — فقط تا وقتی استارت ثبت نشده.

    اگر متن از قبل لینک دارد (retryها) دوباره الصاق نمی‌کند؛ idempotent است.
    """
    link = build_start_link(platform, bot_username, ref_code)
    if link in message:
        return message
    block = _APPEND_TEMPLATE.format(guide=_GUIDE_TEXT, link=link)
    if len(message) + len(block) > 4096:
        # نایم: متن بلند است — بلوک را جایگزین انتهای پیام نمی‌کنیم؛
        # پیام جدا در صف همان مشکل کلد-استارت را دارد، پس اولویت با لینک است.
        keep = 4096 - len(block)
        if keep <= 0:
            return block[:4096]
        message = message[:keep].rstrip()
    return f"{message}{block}"


_SENTINEL = object()


def needs_start_link(item: Any) -> bool:
    """آیا این آیتم صف به لینک استارت نیاز دارد؟

    آیتم‌های claim شده ``contact_started_at`` دارند؛ None یعنی کاربر هنوز
    ربات را استارت نکرده است. (asyncpg.Record و dict هر دو پشتیبانی می‌شوند.)

    ``is_first_item`` (خروجی claim_due_items): لینک استارت فقط روی «اولین
    پیامِ همان مقصد» الصاق می‌شود — نه روی هر فایل؛ وگرنه کمپینی با ۵ فایل،
    ۵ بار پشت‌سرهم لینک استارت برای یک گیرنده می‌فرستد (رفع اسپم).
    نبود کلید = رفتار پیشین (الصاق) تا فراخواننده‌های قدیمی نشکنند.
    """
    getter = getattr(item, "get", None)
    if callable(getter):
        value = getter("contact_started_at", _SENTINEL)
    elif "contact_started_at" in item:
        value = item["contact_started_at"]
    else:
        value = _SENTINEL
    if value is _SENTINEL:
        return False  # column missing → don't append
    first = getter("is_first_item", True) if callable(getter) else True
    return value is None and bool(first)
