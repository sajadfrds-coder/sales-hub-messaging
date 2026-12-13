"""کارخانهٔ آداپتورها — ساخت آداپتور بر اساس تنظیمات موجود.

استفاده:

    adapters = build_adapters(settings)   # فقط کانال‌هایی که توکن دارند ساخته می‌شوند
"""

from __future__ import annotations

import logging

from sales_hub_messaging.config import Settings
from sales_hub_messaging.domain.enums import Channel
from sales_hub_messaging.domain.ports import MessagingAdapter

logger = logging.getLogger(__name__)


def build_adapters(settings: Settings) -> dict[Channel, MessagingAdapter]:
    from sales_hub_messaging.adapters.bale import BaleAdapter
    from sales_hub_messaging.adapters.bale_safir import BaleSafirAdapter
    from sales_hub_messaging.adapters.eitaa import EitaaAdapter
    from sales_hub_messaging.adapters.rubika import RubikaAdapter
    from sales_hub_messaging.adapters.smsir import SmsIrAdapter
    from sales_hub_messaging.adapters.telegram_bot import TelegramBotAdapter

    adapters: dict[Channel, MessagingAdapter] = {}

    if settings.bale.token:
        adapters[Channel.BALE] = BaleAdapter(settings.bale)
    if settings.bale_safir.access_key and settings.bale_safir.bot_id:
        # سفیر بله: ارسال سازمانی با شماره موبایل — docs.bale.ai/safir
        adapters[Channel.BALE_SAFIR] = BaleSafirAdapter(settings.bale_safir)
    if settings.smsir.api_key and settings.smsir.line_number:
        # پیامک واقعی GSM — پنل SMS.ir شرکت IPeCompany
        adapters[Channel.SMSIR] = SmsIrAdapter(settings.smsir)
    if settings.eitaa.token:
        adapters[Channel.EITAA] = EitaaAdapter(settings.eitaa)
    if settings.rubika.token:
        adapters[Channel.RUBIKA] = RubikaAdapter(settings.rubika)
    if settings.telegram_bot.token:
        adapters[Channel.TELEGRAM_BOT] = TelegramBotAdapter(settings.telegram_bot)

    # MTProto (حساب شخصی) عمداً جدا از سایر کانال‌ها فعال می‌شود تا ایزوله
    # اجرا شود؛ برای MVP به‌صورت پیش‌فرض خاموش است.
    if settings.telegram_user.api_id and settings.telegram_user.api_hash:
        try:
            from sales_hub_messaging.adapters.telegram_user import TelegramUserAdapter

            adapters[Channel.TELEGRAM_USER] = TelegramUserAdapter(settings.telegram_user)
        except ImportError as exc:
            logger.warning("آداپتور تلگرام-کاربر فعال نشد: %s", exc)

    if not adapters:
        logger.warning("هیچ کانالی پیکربندی نشده است (توکن‌ها خالی هستند).")
    return adapters
