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
from datetime import UTC, datetime
from typing import Any

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from sales_hub_messaging.config import Settings
from sales_hub_messaging.domain.enums import Channel, ConsentEventType
from sales_hub_messaging.logging_json import request_id_var
from sales_hub_messaging.rate_limit import InProcessTokenBucket, RateLimiter
from sales_hub_messaging.sending import outbox
from sales_hub_messaging.tenancy import store
from sales_hub_messaging.tenancy.store import SYSTEM_TENANT_ID

logger = logging.getLogger(__name__)

# ⭐ دور ۱۴ (LOST-TASK): مرجعِ تسک‌های پس‌زمینه نگه داشته می‌شود — بدون این،
# CPython ممکن است تسکِ درحال‌اجرا را GC کند و استثنای آن هم برای همیشه
# بلعیده می‌شد (create_task عبارتِ مستقل = هیچ log، هیچ trace).
_background_tasks: set[asyncio.Task[None]] = set()


def _bg_done(task: asyncio.Task[None]) -> None:
    _background_tasks.discard(task)
    if not task.cancelled() and task.exception() is not None:
        logger.error("تسک پس‌زمینهٔ بات شکست خورد: %r", task.exception())


def _spawn_bot_task(coro: Any, name: str) -> None:
    """تسک پس‌زمینه با مرجع زنده + لاگ استثنا (جایگزین create_task خام)."""
    task = asyncio.get_running_loop().create_task(coro, name=name)
    _background_tasks.add(task)
    task.add_done_callback(_bg_done)

#: ⭐ رفع باگ RUF006/GC: ``asyncio.create_task`` بدون نگه‌داشتنِ reference قوی
#: می‌تواند توسط GC در میانهٔ اجرا collect و سایلنت cancel شود → پیام خوش‌آمد
#: گم می‌شود (بدتر از triple-send). تسک‌ها را اینجا نگه می‌داریم تا با
#: ``add_done_callback(discard)`` پس از پایان رها شوند.
_background_tasks: set[asyncio.Task[Any]] = set()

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

# ⭐ دستورهای ربات بله (آپدیت سنگین دوم) — املاهای متداول لغو اشتراک در
# پیام‌رسان‌های ایرانی هم پوشش داده می‌شود (کاربر «لغو ۱۱»/«لغو11» می‌زند).
_STOP_COMMANDS = frozenset({
    "/stop", "stop", "unsubscribe", "لغو", "لغو اشتراک", "لغو11", "لغو ۱۱",
})
_HELP_COMMANDS = frozenset({"/help", "help", "راهنما"})
_HELP_TEXT = (
    "راهنمای ربات:\n"
    "• ارسال فایل و پیام ما در همین گفتگو انجام می‌شود؛ برای دریافت فایل‌های "
    "جدید لازم نیست کاری کنید.\n"
    "• «/help» یا «راهنما» → همین پیام.\n"
    "• «/stop» یا «لغو» → توقف کامل پیام‌ها؛ هر زمان دوباره «/start» بزنید "
    "دوباره فعال می‌شوید."
)

# fallback در-فرایندی: اگر app.state.rate_limiter ساخته نشده باشد (مثلاً تست)
# از این نمونهٔ سبک استفاده می‌شود. در استقرار واقعی، app در startup یک
# limiter (در-فرایندی یا Redis) می‌سازد و روی app.state می‌گذارد.
_FALLBACK_LIMITER = InProcessTokenBucket(30, 60)


def _get_limiter(request: Request) -> RateLimiter:
    limiter: RateLimiter | None = getattr(request.app.state, "rate_limiter", None)
    return limiter or _FALLBACK_LIMITER


def build_webhook_router(pool: Any, settings: Settings) -> APIRouter:
    """Router وب‌هوک — بدون احراز هویت هدری؛ رازِ یکتا «در مسیر» است."""
    router = APIRouter(prefix="/api/v1/webhooks", tags=["webhooks"])
    # ⭐ سینک «سابقهٔ بله» در پروندهٔ مشتری پیام‌گستر: گیت‌ها یک‌بار در ساختِ
    # router محاسبه می‌شوند (پیکربندی ایستا): فقط خانوادهٔ بله (گاردِ سخت در
    # outbox.gate_sync_channels) و فقط اگر پیام ورودی هم سابقه بگیرد.
    _sync_channels = outbox.gate_sync_channels(settings.crm.sync_channels)
    _sync_inbound = bool(settings.crm.sync_inbound_enabled)

    @router.post("/{platform}/{secret}", summary="دریافت Update پیام‌رسان (بله/تلگرام)")
    async def receive(platform: str, secret: str, request: Request) -> dict[str, Any]:
        # ⭐ rate limit (token bucket per secret): دفاع در برابر طوفان Update جعلی
        # یا retry loop نامحدود. قبل از هر کار سنگین (parse/DB) بررسی می‌شود.
        # limiter از app.state (در-فرایندی یا Redis توزیع‌شده) خوانده می‌شود.
        if not await _get_limiter(request).allow(secret):
            from sales_hub_messaging import metrics as _m
            _m.WEBHOOK_RATE_LIMITED.inc()
            # ⭐ دور ۱۳: قرارداد یکپارچهٔ خطا + Retry-After (token bucket با
            # نرخ rps در حداکثر ~1s توکن بعدی آزاد می‌شود) + request_id.
            return JSONResponse(
                status_code=429,
                content={
                    "ok": False,
                    "error": {
                        "code": "rate_limited",
                        "message": "تعداد درخواست بیش از سقف است — بعداً تلاش کنید",
                    },
                    "request_id": request_id_var.get(""),
                },
                headers={"Retry-After": "1"},
            )
        from sales_hub_messaging import metrics as _metrics
        _metrics.WEBHOOK_RECEIVED.labels(platform=platform).inc()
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

        # ⭐ کلید Update (پایهٔ dedup و idempotency سابقهٔ ورودی) — قبل از شاخهٔ
        # /start محاسبه می‌شود تا پیام‌های عادی مشتری هم کلید پایدار داشته باشند.
        update_key = _extract_update_id(update, chat_id)
        if update_key is None:
            update_key = _fallback_update_key(tenant_id, platform, chat_id, text, update)

        if not text.startswith("/start"):
            # ⭐ سابقهٔ ورودی (بله → پروندهٔ مشتری پیام‌گستر): پیام واقعی مشتری
            # (سؤال/پاسخ) که تا امروز اینجا فقط «ignored» می‌شد و هیچ ردی از آن
            # در CRM نمی‌ماند. فقط بله؛ فقط مخاطبِ بسته‌شدهٔ VERIFIED+GRANTED با
            # crm_identity_id (گارد در enqueue_inbound_activity)؛ تکرارِ تحویل
            # با کلید idempotency دفع می‌شود؛ هر خطا فقط لاگ می‌شود — پاسخ 200
            # و بقیهٔ پردازش هرگز به‌خاطر سابقه نمی‌شکند.
            if _sync_inbound and channel.value in _sync_channels and update_key:
                try:
                    recorded = await outbox.enqueue_inbound_activity(
                        pool,
                        tenant_id=tenant_id,
                        platform=channel.value,
                        handle=chat_id,
                        update_key=update_key,
                        text=text,
                        chat_id=chat_id,
                        occurred_at=_message_occurred_at(update),
                    )
                    if recorded:
                        logger.info(
                            "webhook: سابقهٔ پیام ورودی بله → صف CRM "
                            "(tenant=%s chat=%s)", tenant_id[:8], chat_id,
                        )
                except Exception:
                    logger.exception(
                        "webhook: ثبت سابقهٔ پیام ورودی ناموفق (tenant=%s) — "
                        "پردازش وب‌هوک ادامه می‌یابد", tenant_id[:8],
                    )
            # ⭐ دستورهای ربات بله (آپدیت سنگین دوم): /stop و /help — فقط بله.
            # ترتیب مهم است: سابقهٔ CRM بالا با رضایتِ هنوز-GRANTED ثبت شد؛
            # بعد از آن /stop رضایت را لغو می‌کند تا خودِ پیامِ لغو هم در
            # پرونده بماند ولی ارسال‌های بعدی بلاک شوند.
            if channel is Channel.BALE:
                lowered = text.lower().strip()
                if lowered in _STOP_COMMANDS:
                    try:
                        await _handle_stop_command(
                            pool, tenant_id, channel, chat_id, text, update_key
                        )
                        return {"ok": True, "action": "unsubscribed"}
                    except Exception:
                        logger.exception(
                            "webhook: پردازش /stop ناموفق (tenant=%s) — "
                            "لغو در reaper هم sweep می‌شود", tenant_id[:8],
                        )
                elif lowered in _HELP_COMMANDS and settings.api.bot_help_enabled:
                    _spawn_bot_task(
                        _reply_bot_text(
                            pool, settings, tenant_id, channel, chat_id,
                            _HELP_TEXT,
                            f"botcmd:help:{tenant_id}:{update_key}",
                        ),
                        name=f"botcmd:help:{tenant_id[:8]}:{update_key}",
                    )
                    return {"ok": True, "action": "help_sent"}
                elif settings.api.bot_auto_reply_text:
                    _spawn_bot_task(
                        _reply_bot_text(
                            pool, settings, tenant_id, channel, chat_id,
                            settings.api.bot_auto_reply_text,
                            f"botcmd:auto:{tenant_id}:{update_key}",
                        )
                    , name=f"botcmd:auto:{tenant_id[:8]}:{update_key}")
            return {"ok": True, "ignored": "not_start"}

        # ⭐ dedup تحویل تکراری وب‌هوک: تلگرام/بله در صورت تأخیر پاسخ 200، همان
        # Update را تا ~۳ بار دوباره تحویل می‌دهند. بدون این گارد، هر /start تا
        # ۳ پیام خوش‌آمد (billable) می‌فرستاد = «هر پیام ۳ اعتبار». اولین تحویل
        # پردازش می‌شود؛ بقیه 200 فوری می‌گیرند و هیچ ساید‌افکتی (ارسال/consent)
        # رخ نمی‌دهد.
        #
        # ⚠️ رفع باگ triple-send نسخهٔ قبلی:
        #   ۱) در نسخهٔ قبلی، اگر seen_inbound_update استثنا می‌داد، شرط
        #      «except Exception: is_new = True»، Update را تازه می‌پنداشت و
        #      باز هم welcome زمان‌بندی می‌کرد. با سه تحویل تکراریِ تلگرام در
        #      زمان قطعی DB → سه welcome → سه اعتبار. اکنون fail-CLOSED: در
        #      صورت خطای DB، 200 بدون ساید‌افکت برمی‌گردد تا تحویل بعدی آن را
        #      پردازش کند (نه این تحویل).
        #   ۲) وقتی update_key None بود (ساختار نادر Update)، dedup کاملاً
        #      خاموش می‌شد. اکنون کلید fallback از (tenant, platform, chat_id,
        #      text_hash, date) ساخته می‌شود تا dedup هرگز کاملاً خاموش نگردد.
        #      (کلید بالا، قبل از شاخهٔ /start، محاسبه شده است.)
        if update_key is not None:
            try:
                is_new = await outbox.seen_inbound_update(
                    pool, tenant_id, platform, update_key
                )
            except Exception:
                # ⭐ FAIL-CLOSED: در نسخهٔ قبلی is_new=True بود → triple-send.
                # اکنون بدون ساید‌افکت 200 برمی‌گردانیم تا تحویل بعدی (با DB
                # سالم) dedup درست بزند. این تنها مسیر قطعی triple-send بود.
                logger.warning(
                    "webhook: dedup check ناموفق — fail-closed (no welcome) "
                    "tenant=%s platform=%s key=%s",
                    tenant_id[:8], platform, update_key, exc_info=True,
                )
                return {"ok": True, "dedup_error": True}
            if not is_new:
                logger.info(
                    "webhook duplicate update tenant=%s platform=%s key=%s — skipped",
                    tenant_id[:8], platform, update_key,
                )
                return {"ok": True, "duplicate": True}

        ref_code = _extract_ref_code(text)
        try:
            bound = await _bind_start(pool, tenant_id, channel, chat_id, ref_code)
        except Exception:
            logger.warning(
                "webhook: _bind_start ناموفق (tenant=%s, chat_id=%s, ref=%s)",
                tenant_id[:8], chat_id, ref_code or "-", exc_info=True,
            )
            bound = False
        # ⭐ سابقهٔ استارت (بله → پروندهٔ مشتری): خودِ /start هم یک سابقهٔ ورودی
        # است — «مشتری ربات بله را استارت کرد»، اولین نقطهٔ تماس در پرونده.
        # binding قبل از این اجرا شده تا مخاطب/identity در دسترس باشد؛ اگر
        # binding ناموفق بود، enqueue خودش مخاطبِ بسته‌نشده را ثبت نمی‌کند.
        if _sync_inbound and channel.value in _sync_channels and update_key:
            try:
                await outbox.enqueue_inbound_activity(
                    pool,
                    tenant_id=tenant_id,
                    platform=channel.value,
                    handle=chat_id,
                    update_key=update_key,
                    text=text,
                    chat_id=chat_id,
                    occurred_at=_message_occurred_at(update),
                    ref_code=ref_code,
                    is_start=True,
                )
            except Exception:
                logger.exception(
                    "webhook: ثبت سابقهٔ استارت ناموفق (tenant=%s) — ادامه",
                    tenant_id[:8],
                )
        # ⭐ welcome در پس‌زمینه: 200 فوری برمی‌گردد تا پلتفرم Update را دوباره
        # تحویل ندهد (اولین علت triple-send). best-effort — خطا یا از‌دست‌رفتن در
        # shutdown فقط پیام خوش‌آمد را می‌گیرد (کاربر می‌تواند دوباره /start بزند).
        #
        # ⚠️ رفع باگ triple-send نسخهٔ قبلی: کلید idempotency پایدار به
        # _send_welcome پاس می‌دهیم تا Bale Safir بتواند با request_id تکرارها
        # را dedup کند؛ حتی اگر سه تسک پس‌زمینه ساخته شوند (در شرایط رقابتی
        # نادر)، فقط یک پیام billable می‌رود.
        welcome_key = _welcome_idempotency_key(tenant_id, channel, chat_id, update_key)
        # ⭐ reference قوی نگه می‌داریم تا GC تسک welcome را سایلنت cancel نکند.
        task = asyncio.create_task(
            _send_welcome(
                pool, settings, tenant_id, channel, chat_id, bound,
                idempotency_key=welcome_key,
            )
        )
        _background_tasks.add(task)
        task.add_done_callback(_background_tasks.discard)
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


def _extract_update_id(update: dict[str, Any], chat_id: str | None) -> str | None:
    """⭐ استخراج کلید یکتای Update برای dedup تحویل تکراری.

    ترتیب:
      1) ``update_id`` در سطح ریشه (تلگرام/بله Bot API).
      2) fallback از (chat_id, message_id, date) وقتی update_id غایب است
         (برخی نوع‌های Update/پلتفرم‌ها).
      3) ``None`` اگر هیچ کلیدی ساخته نشد → dedup خاموش (بسیار نادر).
    """
    uid = update.get("update_id")
    if uid is not None:
        return f"u:{uid}"
    message = update.get("message") or update.get("edited_message") or {}
    if isinstance(message, dict) and chat_id is not None:
        msg_id = message.get("message_id")
        date = message.get("date")
        if msg_id is not None:
            return f"m:{chat_id}:{msg_id}:{date}"
    return None


def _message_occurred_at(update: dict[str, Any]) -> str:
    """زمان واقعی پیام مشتری از Update (epoch) → ISO UTC.

    برای سابقهٔ CRM از زمانِ «پیام» استفاده می‌شود نه زمانِ رسیدن وب‌هوک —
    تا سابقه در پرونده با ترتیب واقعی مکالمه بنشیند. نبودِ date = اکنون.
    """
    message = update.get("message") or update.get("edited_message") or {}
    date = message.get("date") if isinstance(message, dict) else None
    if isinstance(date, (int, float)) and date > 0:
        return datetime.fromtimestamp(float(date), tz=UTC).isoformat()
    return datetime.now(tz=UTC).isoformat()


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


async def _handle_stop_command(
    pool: Any,
    tenant_id: str,
    channel: Channel,
    chat_id: str,
    text: str,
    update_key: str | None,
) -> None:
    """دستور /stop مشتری در بله → لغو رضایت + لغو ارسال‌های در صف.

    ⭐ compliance: هیچ پیام پاسخی بعد از لغو فرستاده نمی‌شود (حتی تأیید
    لغو) — هر پیامِ پس‌از-لغو ارسال‌به-مخاطبِ REVOKED است. مشتری پاسخ را از
    همین ترتیبِ استاندارد می‌فهمد: «توقف فوری، بدون پیام بعدی».
    """
    contact_id = await outbox.find_contact_id(pool, tenant_id, channel.value, chat_id)
    if contact_id is None:
        # چتِ ناشناس (bind نشده) — لغو معنا ندارد؛ هیچ‌چیز ذخیره نمی‌شود.
        logger.info(
            "webhook: /stop از چت ناشناس (tenant=%s chat=%s) — نادیده",
            tenant_id[:8], chat_id,
        )
        return
    await outbox.record_consent(
        pool,
        contact_id,
        ConsentEventType.REVOKED,
        source="bot_command",
    )
    # لغو فوریِ آیتم‌های در صف (به‌جای انتظار برای چرخهٔ بعدی reaper).
    cancelled = await outbox.cancel_items_for_revoked_contacts(pool)
    logger.info(
        "webhook: لغو اشتراک با دستور مشتری contact=%s tenant=%s "
        "cancelled_swept=%s key=%s",
        contact_id[:8] if contact_id else "-",
        tenant_id[:8],
        cancelled,
        update_key or "-",
    )


async def _reply_bot_text(
    pool: Any,
    settings: Settings,
    tenant_id: str,
    channel: Channel,
    chat_id: str,
    text: str,
    idempotency_key: str | None,
) -> None:
    """پاسخ متنی مستقیم ربات (help/auto) — best-effort، خطا پاسخ را نمی‌شکند.

    الگوی همان ``_send_welcome``: آداپتورِ اتصالِ همان مستأجر + کلید
    idempotency پایدار (dedup سمت سفیر) تا تحویل تکراری وب‌هوک پیام دوباره
    نفرستد.
    """
    from sales_hub_messaging.tenancy.adapters import build_adapter

    try:
        config = await store.get_connection_config(pool, tenant_id, channel)
        adapter = build_adapter(channel, config or {}, settings)
        try:
            await adapter.send_text(chat_id, text, idempotency_key=idempotency_key)
        finally:
            await adapter.close()
    except Exception:
        logger.warning(
            "پاسخ ربات ناموفق بود (chat_id=%s, tenant=%s)",
            chat_id, tenant_id[:8], exc_info=True,
        )


async def _send_welcome(
    pool: Any,
    settings: Settings,
    tenant_id: str,
    channel: Channel,
    chat_id: str,
    bound: bool,
    *,
    idempotency_key: str | None = None,
) -> None:
    """پیام خوش‌آمد best-effort — خطای ارسال هرگز پاسخ وب‌هوک را نمی‌شکند.

    ⭐ کلید idempotency پایدار دریافت می‌شود تا Bale Safir با همان
    ``request_id`` تکرارها را dedup کند. این لایهٔ دفاعی دوم است (لایهٔ اول:
    dedup در سطح وب‌هوک با ``seen_inbound_update``). حتی اگر چند تسک
    پس‌زمینه ساخته شوند (در شرایط نادر)، فقط یک پیام billable می‌رود.
    """
    from sales_hub_messaging.tenancy.adapters import build_adapter

    try:
        config = await store.get_connection_config(pool, tenant_id, channel)
        adapter = build_adapter(channel, config or {}, settings)
        try:
            await adapter.send_text(
                chat_id,
                WELCOME_BOUND if bound else WELCOME_PLAIN,
                idempotency_key=idempotency_key,
            )
        finally:
            await adapter.close()
    except Exception:
        logger.warning("ارسال پیام خوش‌آمد ناموفق بود (chat_id=%s)", chat_id, exc_info=True)


def _fallback_update_key(
    tenant_id: str,
    platform: str,
    chat_id: str | None,
    text: str | None,
    update: dict[str, Any],
) -> str | None:
    """⭐ ساخت کلید dedup fallback وقتی ``_extract_update_id`` هیچ کلیدی نساخت.

    در پلتفرم/نوع‌های نادر Update که ``update_id`` و ``message_id`` هر دو
    غایب‌اند، نسخهٔ قبلی dedup را کاملاً خاموش می‌کرد → triple-send محتمل.
    اکنون از (tenant, platform, chat_id, hash(text), date) یک کلید پایدار
    می‌سازیم تا چند تحویل تکراری همان /start در پنجرهٔ کوتاه هم‌کلید باشند.

    اگر هیچ فیلدی برای ساخت کلید در دسترس نباشد (مثلاً chat_id هم None)،
    ``None`` برمی‌گرداند تا رفتار قدیمی حفظ شود (به‌جای ساخت کلید تصادفی).
    """
    import hashlib

    if not chat_id:
        return None
    message = update.get("message") or update.get("edited_message") or {}
    if not isinstance(message, dict):
        message = {}
    date = message.get("date") or ""
    text_for_hash = (text or "").strip()
    h = hashlib.sha1(text_for_hash.encode("utf-8")).hexdigest()[:16]
    return f"f:{tenant_id[:8]}:{platform}:{chat_id}:{h}:{date}"


def _welcome_idempotency_key(
    tenant_id: str,
    channel: Channel,
    chat_id: str,
    update_key: str | None,
) -> str:
    """⭐ کلید idempotency پایدار برای پیام خوش‌آمد.

    از (tenant, channel, chat_id, update_key) ساخته می‌شود تا:
      * Bale Safir بتواند با همان ``request_id`` تکرارها را dedup کند.
      * حتی اگر سه تسک پس‌زمینه ساخته شوند (در شرایط نادر)، فقط یک پیام
        billable به Bale Safir برود.

    برای Bale Bot API (که idempotency server-side ندارد) این کلید اثر
    مستقیمی ندارد ولی intent را مستند می‌کند و در صورت افزودن آداپتور جدید
    با idempotency، فعال می‌شود.
    """
    safe_key = (update_key or "noid").replace(":", "_")
    return f"welcome:{tenant_id[:12]}:{channel.value}:{chat_id}:{safe_key}"
