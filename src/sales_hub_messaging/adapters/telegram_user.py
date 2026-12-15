"""آداپتور تلگرام — حساب شخصی (MTProto از طریق Telethon).

⚠️ این آداپتور فقط برای سناریوهای خاص با تأیید سیاست سازمان فعال شود و
باید «ایزوله» اجرا شود:

* یک Worker/پروسس جداگانه که فقط صف ``telegram_user`` را claim می‌کند؛
* یک حساب اختصاصی سامانه (نه حساب کارمند شخصی) با 2FA فعال؛
* عبور از فیلترینگ با MTProto/SOCKS proxy اختصاصی؛
* pacing محافظه‌کارانه (۳ ثانیه+) و مدیریت صریح FloodWait؛
* مانیتورینگ PeerFlood/SpamBlock — نشانهٔ محدودسازی ضداسپم تلگرام؛
* نگهداری session (StringSession) رمزنگاری‌شده خارج از DB معمولی.

وضعیت کتابخانه‌ها (تأیید مستقیم از GitHub — آذر ۱۴۰۵/دسامبر ۲۰۲۶):
  - Telethon: فعال اما مخزن GitHub آرشیو شده و توسعه به GitLab منتقل شده است.
  - Pyrogram: مخزن اصلی آرشیو شده؛ fork فعال: kurigram (kurigram-org/kurigram).

هیچ‌یک از این‌ها «ممنوعیت» نیست؛ یعنی باید upgrade مسیر کتابخانه در
runbook داشته باشید و نسخه را قفل کنید.
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

try:  # pragma: no cover - وابستگی اختیاری
    from telethon import TelegramClient, errors
    from telethon.sessions import StringSession
except ImportError as exc:  # pragma: no cover
    raise ImportError(
        "برای آداپتور تلگرام-کاربر extra مربوطه را نصب کنید: "
        "pip install 'sales-hub-messaging[telegram-user]'"
    ) from exc

from sales_hub_messaging.adapters.http_base import stat_document
from sales_hub_messaging.config import TelegramUserSettings
from sales_hub_messaging.domain.enums import Channel
from sales_hub_messaging.domain.ports import (
    AdapterResult,
    Capabilities,
    MessagingAdapter,
    PermanentSendError,
    SendError,
    TransientSendError,
    UnknownSendError,
)

logger = logging.getLogger(__name__)


class TelegramUserAdapter(MessagingAdapter):
    channel = Channel.TELEGRAM_USER

    def __init__(self, settings: TelegramUserSettings) -> None:
        if not (settings.api_id and settings.api_hash):
            raise ValueError("SHM_TELEGRAM_USER__API_ID/API_HASH تنظیم نشده است")
        self.settings = settings
        self.capabilities = Capabilities(max_document_bytes=settings.max_document_mb * 1024 * 1024)
        self.min_interval_s = settings.min_interval_s
        self._client = TelegramClient(
            StringSession(settings.session_string or None),
            settings.api_id,
            settings.api_hash,
            proxy=_to_telethon_proxy(settings.proxy),
            # flood_sleep_threshold=0 → FloodWaitError به‌جای sleep خودکار raise می‌شود
            # تا Queue با backoff و ثبت تلاش آن را مدیریت کند:
            flood_sleep_threshold=settings.flood_sleep_threshold_s,
        )

    # ------------------------------------------------------------- lifecycle
    async def start(self) -> None:
        await self._client.connect()
        # ⭐ رفع باگ: نسخهٔ قبلی روی unauthorized بدون disconnect خطا پرتاب می‌کرد
        # → سوکت Telethon (و اتصال SOCKS proxy) نشت می‌کرد؛ در مسیر tenancy این
        # برای هر مستأجرِ misconfigured تکرار می‌شد. حالا در finally بسته می‌شود.
        try:
            if not await self._client.is_user_authorized():
                raise PermanentSendError(
                    "telegram_session_unauthorized",
                    "session حساب شخصی معتبر نیست؛ ساخت session باید در فرایند "
                    "کنترل‌شدهٔ login (CLI) انجام شود و رشتهٔ آن رمزنگاری‌شده ذخیره گردد.",
                )
        except PermanentSendError:
            await self._client.disconnect()
            raise

    async def close(self) -> None:
        await self._client.disconnect()

    # ---------------------------------------------------------------- sends
    async def send_text(
        self, to: str, text: str, *, idempotency_key: str | None = None
    ) -> AdapterResult:
        # idempotency_key در MTProto پشتیبانی سروری ندارد؛ برای انطباق قرارداد است.
        try:
            message = await self._client.send_message(to, text)
        except SendError:
            raise
        except errors.FloodWaitError as exc:
            raise TransientSendError(
                "tg_user_flood_wait",
                f"FloodWait {exc.seconds}s",
                retry_after_s=exc.seconds,
            ) from exc
        except errors.RPCError as exc:
            raise _rpc_to_error(exc) from exc
        except TimeoutError as exc:
            # درخواست MTProto ارسال شد ولی ack نرسید → UNKNOWN
            raise UnknownSendError("tg_user_timeout", str(exc)) from exc
        except Exception as exc:  # خطاهای غیرمنتظره → محافظه‌کارانه UNKNOWN
            raise UnknownSendError("tg_user_unexpected", str(exc)) from exc
        return AdapterResult(str(message.id), datetime.now(UTC), {"id": message.id})

    async def send_document(
        self, to: str, file_path: Path, caption: str = "", *,
        idempotency_key: str | None = None,
    ) -> AdapterResult:
        # ⭐ stat_document پیش از try: FileNotFoundError → PermanentSendError
        # (storage_file_missing) نه UnknownSendError که reconcile را آلوده کند.
        size_bytes = stat_document(file_path)
        self.capabilities.check_document_size(size_bytes)
        try:
            message = await self._client.send_file(
                to, file_path, caption=caption, force_document=True
            )
        except SendError:
            raise
        except errors.FloodWaitError as exc:
            raise TransientSendError(
                "tg_user_flood_wait", f"FloodWait {exc.seconds}s", retry_after_s=exc.seconds
            ) from exc
        except errors.RPCError as exc:
            raise _rpc_to_error(exc) from exc
        except TimeoutError as exc:
            raise UnknownSendError("tg_user_timeout", str(exc)) from exc
        except Exception as exc:
            raise UnknownSendError("tg_user_unexpected", str(exc)) from exc
        return AdapterResult(str(message.id), datetime.now(UTC), {"id": message.id})

    async def health_check(self) -> bool:
        try:
            return bool(await self._client.is_user_authorized())
        except Exception:  # noqa: BLE001 — هر خطایی یعنی نشست ناسالم است
            return False

    async def verify_credentials(self) -> tuple[bool, str]:
        """تأیید session حساب شخصی — اتصال + is_user_authorized (بدون ارسال پیام)."""
        try:
            await self._client.connect()
        except Exception as exc:  # noqa: BLE001
            return False, f"اتصال MTProto ناموفق (proxy/شبکه): {exc}"
        try:
            if not await self._client.is_user_authorized():
                return False, "session معتبر نیست؛ رشتهٔ StringSession دوباره ساخته شود"
        except Exception as exc:  # noqa: BLE001
            return False, f"بررسی session ناموفق: {exc}"
        try:
            me = await self._client.get_me()
        except Exception as exc:  # noqa: BLE001
            # ⭐ get_me بیرون از بلاک‌های try قبلی بود و خطای شبکه/RPC آن قرارداد
            # (bool, str) را نقض می‌کرد و به‌عنوان 500 خاموش سقوط می‌کرد.
            return False, f"get_me ناموفق: {exc}"
        who = getattr(me, "username", None) or getattr(me, "first_name", None) or "?"
        return True, f"session معتبر است (حساب {who})"

    # ------------------------------------------------------------ reconcile
    async def find_ref_code(self, to: str, ref_code: str, limit: int = 200) -> bool:
        """بررسی اینکه آیا پیامی حاوی ``ref_code`` در چت مقصد ثبت شده است.

        ابزار reconcile وضعیت‌های UNKNOWN است: چون در Bot API استعلام وضعیت
        پیام وجود ندارد، کد پیگیری را در متن/caption می‌گنجانیم و همین‌جا
        جست‌وجو می‌کنیم. فقط برای تصمیم انسانی (ارسال مجدد یا بستن پرونده).
        """
        async for message in self._client.iter_messages(to, limit=limit):
            if message.text and ref_code in message.text:
                return True
        return False


def _rpc_to_error(exc: errors.RPCError) -> SendError:
    name = type(exc).__name__
    lowered = name.lower()
    if "flood" in lowered:
        seconds = getattr(exc, "seconds", None)
        return TransientSendError("tg_user_flood_wait", str(exc), retry_after_s=seconds)
    if "peerflood" in lowered or "spam" in lowered:
        # محدودیت ضداسپم حساب؛ تکرار ارسال وضعیت را بدتر می‌کند → قطعی + بازبینی
        return PermanentSendError(
            "tg_user_peer_flood",
            "حساب شخصی تلگرام در محدودیت ضداسپم (PeerFlood) است؛ ارسال متوقف و "
            "بررسی انسانی لازم است.",
            detail={"rpc": name},
        )
    if "unauthorized" in lowered or "auth" in lowered:
        return PermanentSendError("tg_user_unauthorized", str(exc), detail={"rpc": name})
    # خطای RPC ناشناخته → محافظه‌کارانه UNKNOWN (نه تکرار خودکار)
    return UnknownSendError(f"tg_user_rpc_{name}", str(exc), detail={"rpc": name})


def _to_telethon_proxy(proxy: str | None) -> Any:
    """تبدیل رشتهٔ proxy به شکل قابل‌فهم Telethon (socks5/http).

    ⭐ رفع باگ: نسخهٔ قبلی با ``rpartition(":")`` کار می‌کرد و برای proxy
    احراز‌هویت‌شده مثل ``socks5://user:pass@host:1080``، host را
    ``user:pass@host`` می‌کرد و credentials را بی‌صدا رها می‌کرد → اتصال به
    host نامعتبر شکست می‌خورد. حالا با urlsplit صحیح تجزیه می‌شود و در صورت
    وجود username/password، تاپل ۵‌عضوی ``(scheme, host, port, user, pass)``
    برمی‌گردد (python-socks این قالب را می‌پذیرد).
    """
    if not proxy:
        return None
    from urllib.parse import urlsplit

    parsed = urlsplit(proxy)
    scheme = parsed.scheme
    host = parsed.hostname
    # ⭐ parsed.port برای پورت غیرعددی (مثل 'abc') ValueError می‌دهد؛ باید
    # با try/except بگیریم تا با proxy نامعتبر، None برگردانیم (نه crash).
    try:
        port = parsed.port
    except ValueError:
        logger.warning("proxy با پورت غیرعددی نادیده گرفته شد: %r", proxy)
        return None
    # ⭐ اعتبارسنجی: رشتهٔ بدون پورت (مثل socks5://host) یا پورت غیرعددی قبلاً
    # ValueError می‌داد و کل startup را با traceback مبهم سقوط می‌داد. اکنون None
    # برمی‌گرداند و هشدار لاگ می‌شود تا startup ادامه یابد.
    if not scheme or not host or not port:
        logger.warning("proxy نامعتبر نادیده گرفته شد: %r", proxy)
        return None
    if scheme not in ("socks5", "socks4", "http", "https"):
        logger.warning("proxy با scheme نامشخص نادیده گرفته شد: %r", proxy)
        return None
    if parsed.username or parsed.password:
        from urllib.parse import unquote
        # ⭐ urlsplit credentialها را URL-encoded برمی‌گرداند (مثل us%40er)؛
        # python-socks/Telethon مقدار decoded می‌خواهد.
        return (scheme, host, port, unquote(parsed.username), unquote(parsed.password))
    return (scheme, host, port)
