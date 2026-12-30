"""سیاست «تمرکز محصول» — فقط پیام‌گستر + بله + پیامک (بخش ۵، v1.12.0).

خواستهٔ صریح کاربر: «فقط روی پیام‌گستر، بله و سیستم پیامکی متمرکز باشید».
این ماژول **تک منبع حقیقتِ** تمرکز است؛ همهٔ گیت‌های ورودی (اتصال، ارسال،
وب‌هوک، سینک مخاطب، ترد گفتگو) از همین‌جا می‌خوانند.

مجموعهٔ متمرکز (FOCUS):
  * ``bale``        — ربات بله (Bot API, chat_id) — قلب محصول؛
  * ``bale_safir``  — سرویس سفیر بله (شماره موبایل، request_id رسمی) —
    «سیستم پیامکی‌مانند» خانوادهٔ بله؛
  * ``smsir``       — پیامک GSM (SMS.ir) — «سیستم پیامکی".

بازنشسته (RETIRED) — کد آداپتور برای سازگاری تاریخچه می‌ماند ولی هیچ
گیت ورودی‌ای عبورشان نمی‌دهد: ایتا، روبیکا، تلگرام‌بات، تلگرام‌یوزر.
مستأجری که قبلاً اتصال ایتا/روبیکا/تلگرام ساخته، ارسال جدید نمی‌تواند
(410 Gone با نام کانال)؛ داده‌های موجود دست‌نخورده می‌مانند.

فارسی در پیام‌های 410: نام کانال از ``value`` enum می‌آید — قابل فهم
برای کاربر پنل، بدون توضیح اضافه.
"""

from __future__ import annotations

from sales_hub_messaging.domain.enums import Channel

#: کانال‌های متمرکز محصول — بله (ربات+سفیر) + پیامک SMS.ir.
FOCUS_CHANNELS: frozenset[Channel] = frozenset(
    {Channel.BALE, Channel.BALE_SAFIR, Channel.SMSIR}
)

#: کانال‌های بازنشسته — کد می‌ماند، گیت‌ها رد می‌کنند (410).
RETIRED_CHANNELS: frozenset[Channel] = frozenset(
    {Channel.EITAA, Channel.RUBIKA,
     Channel.TELEGRAM_BOT, Channel.TELEGRAM_USER}
)


def is_focused(channel: Channel) -> bool:
    """آیا کانال عضو مجموعهٔ تمرکز است؟ (تنها مسیر مجاز ورودی)"""
    return channel in FOCUS_CHANNELS


def is_retired(channel: Channel) -> bool:
    """آیا کانال بازنشسته است؟ (گیت 410 در گیت‌های ورودی)"""
    return channel in RETIRED_CHANNELS


def focus_names() -> list[str]:
    """نام کانال‌های متمرکز (مستندات/OpenAPI/لاگ) — ترتیب پایدار."""
    return [Channel.BALE.value, Channel.BALE_SAFIR.value, Channel.SMSIR.value]


def focus_error_message(channel: Channel) -> str:
    """پیام 410 برای کانال بازنشسته — فارسی، بدون نام فارسی جفت‌شده."""
    return (
        f"کانال {channel.value} بازنشسته است — تمرکز محصول فقط "
        "بله (ربات/سفیر) و پیامک SMS.ir است"
    )
