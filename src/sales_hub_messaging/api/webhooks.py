"""وب‌هوک استارت ربات — حلقهٔ نهایی مشکل «کلد-استارت».

کاربر روی لینک استارتِ پیامک‌شده کلیک می‌کند (``https://ble.ir/<bot>?start=<ref_code>``)
→ پیام‌رسان ``/start <ref_code>`` را به بات می‌فرستد
→ پلتفرم Update را به ``POST /api/v1/webhooks/{platform}/{secret}`` می‌آورد
→ این ماژول:

    ۱) اتصال (و در نتیجه مستأجر + کانال) را از رازِ مسیر شناسایی می‌کند؛
    ۲) ``ref_code`` را به آیتم صف و از آن به مخاطب CRM برمی‌گرداند؛
    ۳) chat_id را با هویت همان مشتری «بات» می‌کند (register + STARTED)؛
    ۴) روی مخاطب مبدأ (شماره‌موس) هم STARTED ثبت می‌کند تا پیام‌های بعدی
       دیگر لینک استارت الصاق نکنند؛
    ۵) پیام خوش‌آمد می‌فرستد — از این پس فایل‌ها مستقیم در چت بات می‌روند.

بدون ref_code (استارت معمولی): مخاطبِ باتِ «بدون هویت CRM» ثبت می‌شود تا
ارسال به chat_id ممکن باشد؛ اتصال به مشتریِ CRM بعداً (با پیامک بعدی که
ref_code دارد یا تطبیق دستی) انجام می‌شود.

پاسخ همیشه 200/ok است تا پلتفرم retry نکند؛ خطاها فقط لاگ می‌شوند.
"""

from __future__ import annotations

import asyncio
import logging
import secrets
import time
from typing import Any

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from sales_hub_messaging.config import Settings
from sales_hub_messaging.domain.enums import Channel, ConsentEventType
from sales_hub_messaging.sending import outbox
from sales_hub_messaging.tenancy import store
from sales_hub_messaging.tenancy.store import SYSTEM_TENANT_ID

logger = logging.getLogger(__name__)

#: کانال‌هایی که Update «تلگرام‌مانند» می‌فرستند و وب‌هوک دارند.
WEBHOOK_PLATFORMS = (Channel.BALE, Channel.TELEGRAM_BOT)

#: نام هدر امضای تلگرام/بله (Bot API secret token) — در setWebhook تنظیم می‌شود.
WEBHOOK_TOKEN_HEADER = "X-Telegram-Bot-Api-Secret-Token"

WELCOME_BOUND = (
    "سلام!\n"
    "اتصال شما با موفقیت انجام شد. از این پس فایل‌ها و پیام‌های ما "
    "مستقیم در همین گفتگو برایتان ارسال می‌شود."
)
WELCOME_PLAIN = (
    "سلام!\n"
    "خوش آمدید. از این پس فایل‌ها و پیام‌های ما مستقیم در همین گفتگو "
    "برایتان ارسال می‌شود."
)


class _TokenBucket:
    """Token bucket ساده per-key (در-فرایندی) برای محدودیت نرخ وب‌هوک.

    به‌اندازهٔ کافی برای دفاع در برابر طوفان از یک راز مشخص است؛ توزیع‌شده
    نیست (چون وب‌هوک معمولاً به یک نمونه می‌رسد یا LB sticky است). برای چندین
    نمونه، این یک لایهٔ اولیه است و rate-limiting واقعی باید در پروکسی/میدل‌ور
    باشد.
    """

    def __init__(self, rps: int, burst: int) -> None:
        self._capacity = max(int(burst), 1)
        self._rate = max(float(rps), 0.0)
        self._tokens: dict[str, tuple[float, float]] = {}  # key -> (tokens, ts)
        self._lock = asyncio.Lock()

    async def allow(self, key: str) -> bool:
        if self._rate <= 0:
            return True
        now = time.monotonic()
        async with self._lock:
            tokens, ts = self._tokens.get(key, (self._capacity, now))
            # پر شدن بر اساس زمان سپری‌شده
            tokens = min(self._capacity, tokens + (now - ts) * self._rate)
            if tokens >= 1.0:
                tokens -= 1.0
                self._tokens[key] = (tokens, now)
                return True
            self._tokens[key] = (tokens, now)
            return False


def build_webhook_router(pool: Any, settings: Settings) -> APIRouter:
    """Router وب‌هوک — بدون احراز هویت هدری؛ رازِ یکتا «در مسیر» است."""
    router = APIRouter(prefix="/api/v1/webhooks", tags=["webhooks"])
    rate_limiter = _TokenBucket(
        settings.api.webhook_rate_limit_rps, settings.api.webhook_rate_limit_burst
    )

    @router.post("/{platform}/{secret}", summary="دریافت Update پیام‌رسان (بله/تلگرام)")
    async def receive(platform: str, secret: str, request: Request) -> dict[str, Any]:
        # ⭐ rate limit (token bucket per secret): دفاع در برابر طوفان Update جعلی
        # یا retry loop نامحدود. قبل از هر کار سنگین (parse/DB) بررسی می‌شود.
        if not await rate_limiter.allow(secret):
            return JSONResponse(
                status_code=429, content={"ok": False, "error": "rate_limited"}
            )
        # ⭐ گارد حجم بدنه (DoS): قبل از خواندن بدنه، Content-Length را بررسی کن.
        max_bytes = settings.api.webhook_max_body_kb * 1024
        cl = request.headers.get("content-length")
        if cl is not None:
            try:
                if int(cl) > max_bytes:
                    return JSONResponse(
                        status_code=413,
                        content={"ok": False, "error": "payload_too_large"},
                    )
            except ValueError:
                return JSONResponse(
                    status_code=400, content={"ok": False, "error": "bad_content_length"}
                )
        # ⭐ امضای وب‌هوک: اگر توکن سراسری تنظیم شده، هدر X-Telegram-Bot-Api-Secret-Token
        # باید constant-time تطبیق کند. راز مسیر به‌تنهایی کافی نیست (نشت در لاگ/referrer).
        token = settings.api.webhook_secret_token
        if token:
            header_val = request.headers.get(WEBHOOK_TOKEN_HEADER) or ""
            if not secrets.compare_digest(header_val, token):
                logger.warning("webhook: هدر امضا نامعتبر或缺 (%s)", platform)
                return JSONResponse(
                    status_code=401, content={"ok": False, "error": "bad_signature"}
                )
        update = await _parse_update(request, max_bytes)
        try:
            channel = Channel(platform)
        except ValueError:
            logger.warning("webhook: platform نامعتبر (%s)", platform)
            return {"ok": False, "error": "unknown_platform"}
        if channel not in WEBHOOK_PLATFORMS:
            return {"ok": False, "error": "unsupported_platform"}

        tenant_id = await _resolve_tenant(pool, settings, channel, secret)
        if tenant_id is None:
            logger.warning("webhook: راز نامعتبر (platform=%s)", platform)
            return {"ok": False, "error": "invalid_secret"}

        chat_id, text = _extract_chat_and_text(update)
        if chat_id is None:
            return {"ok": True, "ignored": "no_message"}

        text = (text or "").strip()
        if not text.startswith("/start"):
            return {"ok": True, "ignored": "not_start"}

        ref_code = _extract_ref_code(text)
        try:
            bound = await _bind_start(pool, tenant_id, channel, chat_id, ref_code)
        except Exception:
            logger.warning(
                "webhook: _bind_start ناموفق (tenant=%s, chat_id=%s, ref=%s)",
                tenant_id[:8], chat_id, ref_code or "-", exc_info=True,
            )
            bound = False
        await _send_welcome(pool, settings, tenant_id, channel, chat_id, bound)
        logger.info(
            "webhook start tenant=%s platform=%s ref=%s bound=%s",
            tenant_id[:8],
            channel.value,
            ref_code or "-",
            bound,
        )
        return {"ok": True, "bound": bound}

    return router


async def _resolve_tenant(
    pool: Any, settings: Settings, channel: Channel, secret: str
) -> str | None:
    """شناسایی مستأجر: راز ایستا (system) یا راز اتصال در DB (چندمستأجری)."""
    static_secret = (settings.api.webhook_secret or "").strip()
    if static_secret and secrets.compare_digest(secret, static_secret):
        return SYSTEM_TENANT_ID
    found = await store.find_connection_by_webhook_secret(pool, secret)
    if found is None:
        return None
    tenant_id, conn_channel = found
    if conn_channel is not channel:
        return None
    return tenant_id


async def _parse_update(request: Request, max_bytes: int) -> dict[str, Any]:
    try:
        # محدودیت حجم هنگام خواندن بدنه — سرورهای غیرشفاف ممکن است Content-Length
        # را نزنند؛ این شرط اضافی اطمینان می‌دهد بدنهٔ غول‌پیکر خوانده نشود.
        body = await request.body()
        if len(body) > max_bytes:
            logger.warning("webhook: بدنهٔ بزرگ رد شد (%s bytes)", len(body))
            return {}
        import json

        data = json.loads(body) if body else {}
    except Exception:  # noqa: BLE001 — بدنهٔ خراب فقط نادیده گرفته می‌شود
        return {}
    return data if isinstance(data, dict) else {}


def _extract_chat_and_text(update: dict[str, Any]) -> tuple[str | None, str | None]:
    """Update تلگرام‌مانند: {message: {chat: {id}, text}}."""
    message = update.get("message") or update.get("edited_message") or {}
    if not isinstance(message, dict):
        return None, None
    chat = message.get("chat") or {}
    chat_id = chat.get("id") if isinstance(chat, dict) else None
    text = message.get("text")
    if chat_id is None:
        return None, None
    return str(chat_id), text if isinstance(text, str) else None


def _extract_ref_code(text: str) -> str | None:
    """parses ``/start SH-1A2B3C4D`` into ``SH-1A2B3C4D`` (start-link payload).

    دو پیشوند پشتیبانی می‌شود:
      * ``/start <ref>``        — پیام خصوصی/عمومی
      * ``/start@BotName <ref>`` — فرمان گروهی تلگرام؛ نام بات باید رد شود
        و ref_code از بخش دوم استخراج شود (نه نام بات).
    """
    if text.startswith("/start@"):
        rest = text[len("/start@"):].split(None, 1)
        payload = rest[1].strip().split()[0] if len(rest) > 1 and rest[1].strip() else ""
        return payload.upper() or None
    if text.startswith("/start "):
        payload = text[len("/start "):].strip().split()[0] if text[len("/start "):].strip() else ""
        return payload.upper() or None
    return None


async def _bind_start(
    pool: Any,
    tenant_id: str,
    channel: Channel,
    chat_id: str,
    ref_code: str | None,
) -> bool:
    """ثبت chat_id به‌عنوان مخاطبِ باتِ همان مشتری + ردپای STARTED."""
    identity = ""
    origin_contact_id: str | None = None
    if ref_code:
        async with pool.acquire() as conn:
            row = await conn.fetchrow(
                """
                SELECT c.id AS contact_id, c.crm_identity_id, s.tenant_id AS item_tenant
                FROM send_target_items s
                JOIN send_request_targets t ON t.id = s.target_id
                JOIN customer_messenger_contacts c ON c.id = t.contact_id
                WHERE s.ref_code = $1
                LIMIT 1
                """,
                ref_code,
            )
        if row is not None and str(row["item_tenant"]) == tenant_id:
            identity = (row["crm_identity_id"] or "").strip()
            origin_contact_id = str(row["contact_id"])

    bot_contact_id = await outbox.register_contact(
        pool,
        crm_identity_id=identity,
        platform=channel,
        handle=chat_id,
        handle_type="chat_id",
        source="bot_start_event",
        verify=True,
        tenant_id=tenant_id,
    )
    await outbox.record_consent(
        pool, bot_contact_id, ConsentEventType.STARTED, source="webhook_start"
    )

    if origin_contact_id:
        await outbox.record_consent(
            pool, origin_contact_id, ConsentEventType.STARTED, source="webhook_start"
        )
    return bool(identity)


async def _send_welcome(
    pool: Any,
    settings: Settings,
    tenant_id: str,
    channel: Channel,
    chat_id: str,
    bound: bool,
) -> None:
    """پیام خوش‌آمد best-effort — خطای ارسال هرگز پاسخ وب‌هوک را نمی‌شکند."""
    from sales_hub_messaging.tenancy.adapters import build_adapter

    try:
        config = await store.get_connection_config(pool, tenant_id, channel)
        adapter = build_adapter(channel, config or {}, settings)
        try:
            await adapter.send_text(chat_id, WELCOME_BOUND if bound else WELCOME_PLAIN)
        finally:
            await adapter.close()
    except Exception:
        logger.warning("ارسال پیام خوش‌آمد ناموفق بود (chat_id=%s)", chat_id, exc_info=True)
