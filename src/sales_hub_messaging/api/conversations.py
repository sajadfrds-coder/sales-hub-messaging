"""Router «مرکز پیام‌ها» (Conversation Threads) — بخش ۱ اپدیت فوق‌سنگین.

مسیرهای خواندنی گفتگوی واحد — الگوی همان send_requests.py: builder با
تزریق pool/settings + dependencyهای احراز هویت app اصلی.

قرارداد tenant-scoping:
  * کلید API مستأجر → فهرست/ترد همان مستأجر؛
  * توکن مدیر → مستأجر سیستم (همان قرارداد list_send_requests).

مسیرها (همه GET، بدون تغییر state — بخش ۱ فقط «دیدن» است؛ پاسخ اپراتور
در بخش بعدی می‌آید):
  * ``GET /api/v1/conversations/inbox``    — صندوق کارشناس (ردیف=مخاطب)؛
  * ``GET /api/v1/conversations/{contact_id}/timeline`` — خط زمانی گفتگو؛
  * ``GET /api/v1/conversations/{contact_id}/summary`` — آمار + آخرین پیام؛
  * ``GET /api/v1/conversations/stats``     — شمارش سراسری (badge پنل).
"""

from __future__ import annotations

import hashlib
import logging
from typing import Any

from fastapi import APIRouter, Depends, Header, HTTPException

from sales_hub_messaging.config import Settings
from sales_hub_messaging.conversations import store as conv_store
from sales_hub_messaging.tenancy.store import SYSTEM_TENANT_ID

logger = logging.getLogger(__name__)

#: سقف متن پاسخ اپراتور (کاراکتر) — گیت ورودی قبل از هر درج/صف
MAX_OPERATOR_REPLY_CHARS = 4000


def operator_reply_idempotency_key(
    contact_id: str,
    *,
    text: str,
    reply_to: int | None,
    header: str | None = None,
) -> str:
    """⭐ گام ۵ (Issue #13): کلید idempotency ایمن پاسخ کارشناس.

    عیبِ کلید قدیمی ``opreply:{contact_id}:{len(text)}`` طول‌محور بود: دو
 پاسخِ متفاوتِ هم‌طول به همان مخاطب هم‌کلید می‌شدند → dedup نادرست و گم
 شدن پاسخ دوم. اینجا:
      * هدر ``Idempotency-Key`` پنل مقدم است (صریح؛ مستقل از محتوا)؛
      * بدون هدر، کلید از hash کامل متن + شناسهٔ مرجع ساخته می‌شود — دو
        پاسخِ هم‌طولِ متفاوت هرگز هم‌کلید نمی‌شوند؛
      * کلید در دامنهٔ (tenant, idempotency_key) یکتا با پیشوند opreply:
        namespaced می‌شود تا با کلیدهای کمپین/سرویس برخورد نکند.
    """
    if header:
        return f"opreply:{contact_id}:{header.strip()[:120]}"
    digest = hashlib.sha256(text.encode("utf-8")).hexdigest()[:32]
    return f"opreply:{contact_id}:{reply_to or 0}:{digest}"


def build_conversations_router(
    pool: Any,
    settings: Settings,
    require_requester: Any,
) -> APIRouter:
    """ساخت router مرکز پیام‌ها — به app اصلی متصل می‌شود."""
    router = APIRouter(prefix="/api/v1/conversations", tags=["conversations"])

    def _tenant_of(requester: Any) -> str:
        return SYSTEM_TENANT_ID if requester.admin else requester.tenant_id

    @router.get("/inbox", summary="صندوق ورودی کارشناس — گفتگوهای باز")
    async def inbox(
        awaiting: bool = False,
        limit: int = 50,
        offset: int = 0,
        requester: Any = Depends(require_requester),
    ) -> dict[str, Any]:
        """یک ردیف به‌ازای مخاطبِ دارای گفتگو: آخرین پیام، بی‌پاسخ‌ها، هویت CRM.

        ``awaiting=true`` فقط گفتگوهای دارای پیام بی‌پاسخ — کار «انجام‌نشده»
        کارشناس. صفحه‌بندی کران‌دار در store (MAX_INBOX_LIMIT).
        """
        return await conv_store.operator_inbox(
            pool,
            tenant_id=_tenant_of(requester),
            only_awaiting=awaiting,
            limit=limit,
            offset=offset,
        )

    @router.get("/stats", summary="آمار کلی مرکز پیام‌ها (badge پنل)")
    async def stats(requester: Any = Depends(require_requester)) -> dict[str, Any]:
        """شمارش کلان برای هدر پنل: کل گفتگوها + پیام‌های ۲۴h + بی‌پاسخ."""
        tenant_id = _tenant_of(requester)
        async with pool.acquire() as conn:
            threads = await conn.fetchval(
                "SELECT count(DISTINCT contact_id) FROM conversation_messages "
                "WHERE tenant_id=$1::uuid",
                tenant_id,
            )
            msgs_24h = await conn.fetchval(
                "SELECT count(*) FROM conversation_messages "
                "WHERE tenant_id=$1::uuid AND occurred_at > now() - interval '24 hours'",
                tenant_id,
            )
            awaiting = await conn.fetchval(
                """
                SELECT count(*) FROM conversation_messages
                WHERE tenant_id=$1::uuid AND direction='in'
                  AND is_reply=FALSE
                """,
                tenant_id,
            )
        return {
            "threads": int(threads or 0),
            "messages_24h": int(msgs_24h or 0),
            "awaiting_reply": int(awaiting or 0),
        }

    @router.get("/{contact_id}/timeline", summary="خط زمانی گفتگوی مشتری")
    async def timeline(
        contact_id: str,
        limit: int = 100,
        offset: int = 0,
        requester: Any = Depends(require_requester),
    ) -> dict[str, Any]:
        """خط زمانی کامل گفتگو — ورودی/خروجی/بات در یک جریان زمانی."""
        tenant_id = _tenant_of(requester)
        await _assert_contact_in_tenant(pool, tenant_id, contact_id)
        return await conv_store.conversation_timeline(
            pool,
            tenant_id=tenant_id,
            contact_id=contact_id,
            limit=limit,
            offset=offset,
        )

    @router.get("/{contact_id}/summary", summary="خلاصهٔ گفتگوی مشتری")
    async def summary(
        contact_id: str,
        requester: Any = Depends(require_requester),
    ) -> dict[str, Any]:
        """آمار گفتگو + آخرین پیام — برای کارت مشتری در پنل."""
        tenant_id = _tenant_of(requester)
        await _assert_contact_in_tenant(pool, tenant_id, contact_id)
        return await conv_store.conversation_summary(
            pool, tenant_id=tenant_id, contact_id=contact_id,
        )

    @router.post("/{contact_id}/reply", status_code=202, summary="پاسخ اپراتور")
    async def reply(
        contact_id: str,
        body: dict[str, Any],
        requester: Any = Depends(require_requester),
        idempotency_header: str | None = Header(
            default=None, alias="Idempotency-Key"
        ),
    ) -> dict[str, Any]:
        """⭐ گام ۵ (Issue #13): پاسخ اپراتور از «صف پایدار» — نه ارسال مستقیم.

        جریان: متن → ایجاد اتمیک درخواست در صف پایدار (``OPERATOR_REPLY``) →
        202 فوری. Worker همان‌طور که برای کمپین/پاسخ ربات می‌فرستد، این را هم
        می‌فرستد؛ در شکستِ موقت با backoff بازتلاش می‌کند؛ در finalize ترد
        (origin='operator' + بستن is_reply پیام مرجع)، رویداد
        ``message.outbound_operator``، ممیزی و سابقهٔ CRM ساخته می‌شوند.
        هیچ پیامِ ارسال‌شده بدون سابقه و هیچ سابقهٔ بدون ارسال نمی‌ماند.

        قرارداد:
          * ``text`` (اجباری، حداکثر ۴۰۰۰ کاراکتر)؛ ``reply_to`` اختیاری =
            id پیام ورودیِ مرجع؛
          * مخاطب باید چتِ VERIFIED با هویت CRM باشد؛ لغوی صریح رضایت
            (REVOKED) → 409؛
          * idempotency: هدر ``Idempotency-Key`` مقدم؛ وگرنه hash کامل
            متن + مرجع (``operator_reply_idempotency_key``) — POST تکراریِ
            همان کلید → ``duplicate=true`` بدون هیچ درج/ارسال جدید؛
          * پاسخ: 202 با وضعیت queued + شناسهٔ درخواست صف (نه پیام ترد —
            ترد پس از ارسال موفق در finalize ساخته می‌شود).
        """
        tenant_id = _tenant_of(requester)
        text = str(body.get("text") or "").strip()
        reply_to = body.get("reply_to")
        if not text:
            raise HTTPException(422, "text الزامی است")
        if len(text) > MAX_OPERATOR_REPLY_CHARS:
            raise HTTPException(
                413,
                f"text بیش از حد بلند است (سقف {MAX_OPERATOR_REPLY_CHARS} کاراکتر)",
            )
        if reply_to is not None and not isinstance(reply_to, int):
            raise HTTPException(422, "reply_to باید عدد صحیح باشد")

        contact = await conv_store.load_contact_for_reply(
            pool, tenant_id, contact_id
        )
        if contact is None:
            raise HTTPException(
                404, "مخاطب یافت نشد یا قابل پاسخ نیست (فقط چتِ VERIFIED)"
            )
        if str(contact["consent_status"]) == "REVOKED":
            raise HTTPException(
                409, "رضایت مشتری لغو شده — پاسخ از صف عبور نمی‌کند"
            )
        identity = (
            str(contact["crm_identity_id"] or "").strip() or None
        )
        if not identity:
            raise HTTPException(
                409,
                "مخاطب هویت CRM ندارد — سابقهٔ خروجی بدون پرونده ممنوع است",
            )

        # گیت زودهنگامِ کانال فعال (fast-fail)؛ ارسال واقعی از Worker می‌گذرد
        from sales_hub_messaging.domain.enums import Channel
        from sales_hub_messaging.sending import conversation_reply
        from sales_hub_messaging.tenancy import store as tenant_store

        channel = Channel(contact["platform"])
        config = await tenant_store.get_connection_config(pool, tenant_id, channel)
        if config is None:
            raise HTTPException(
                503, f"کانال {contact['platform']} برای این مستأجر فعال نیست"
            )

        sent_by = getattr(requester, "operator_name", None) or "operator"
        audit_actor = getattr(requester, "actor", None) or sent_by
        if not audit_actor and hasattr(requester, "api_key_hash"):
            audit_actor = requester.api_key_hash  # hash کلید API اپراتور
        idem = operator_reply_idempotency_key(
            contact_id, text=text, reply_to=reply_to, header=idempotency_header
        )
        request_id, inserted = await conversation_reply.enqueue_operator_reply(
            pool,
            tenant_id=tenant_id,
            contact_id=contact_id,
            platform=channel,
            message_text=text,
            idempotency_key=idem,
            sent_by=sent_by,
            audit_actor=audit_actor,
            reply_to_id=reply_to,
            crm_identity_id=identity,
        )
        if request_id is None:
            # گارد صف (رِیس تغییر وضعیت مخاطب بین بررسی و درج) — 409 صریح
            raise HTTPException(
                409, "مخاطب هم‌اکنون قابل پاسخ نیست (بلاک/بدون هویت CRM)"
            )
        return {
            "ok": True,
            "status": "queued",
            "queued": True,
            "duplicate": not inserted,
            "request_id": request_id,
            "contact_id": contact_id,
            "idempotency_key": idem,
            "purpose": "OPERATOR_REPLY",
        }

    # ------------------------------------------------------------ بخش ۴

    @router.post(
        "/{contact_id}/send",
        status_code=202,
        summary="دروازهٔ CRM → بله: ارسال پیام از پروندهٔ مشتری",
    )
    async def gateway_send(
        contact_id: str,
        body: dict[str, Any],
        requester: Any = Depends(require_requester),
    ) -> dict[str, Any]:
        """⭐ بخش ۴: دروازهٔ دوطرفه — پیام‌گستر مستقیماً به چت بله مشتری.

        فرقِ این دروازه با ``/reply`` اپراتور:
          * مبدأ = CRM (پروندهٔ مشتری) نه پنل کارشناس؛ رویداد نوع
            ``message.outbound_gateway`` می‌گیرد تا CRM بتواند پیام‌های
            «خودش» را از وب‌هوک تشخیص دهد (loop-guard دوطرفه)؛
          * گارد رضایت **سخت‌گیرانه** است: ارسالِ آغازگر (product-type)
            فقط با ``consent_status=GRANTED`` — برعکسِ reply تعامتی؛
          * ``origin`` پیام ترد = 'gateway' + ``sent_by='crm'``؛ سابقهٔ
            CRM هم «ارسال از پرونده» رندر می‌شود تا حلقهٔ پرونده کامل بماند.

        قرارداد body:
          * ``text`` (اجباری، سقف ۴۰۰۰)؛
          * ``idempotency_key`` (اختیاری ولی به‌شدت توصیه‌شده) — dedup
            دقیق فراخوانی: تلاش مجددِ همان کلید → ``duplicate=true`` و
            «هیچ ارسال/درج تازه»؛ بدون کلید، هر فراخوانی = یک پیام.
        """
        tenant_id = _tenant_of(requester)
        text = str(body.get("text") or "").strip()
        if not text:
            raise HTTPException(422, "text الزامی است")
        if len(text) > MAX_OPERATOR_REPLY_CHARS:
            raise HTTPException(
                413,
                f"text بیش از حد بلند است (سقف {MAX_OPERATOR_REPLY_CHARS} کاراکتر)",
            )
        idem = str(body.get("idempotency_key") or "").strip()[:200] or None

        contact = await conv_store.load_contact_for_gateway_send(
            pool, tenant_id, contact_id
        )
        if contact is None:
            raise HTTPException(
                404,
                "مخاطب یافت نشد یا قابل ارسال نیست "
                "(چتِ VERIFIED با رضایت GRANTED لازم است)",
            )

        # dedup دقیق فراخوانی — کلید صریح CRM (نه بازسازی خودمان)
        if idem and await conv_store.gateway_send_already_done(
            pool, tenant_id, contact_id, idem
        ):
            return {
                "ok": True,
                "duplicate": True,
                "contact_id": contact_id,
                "idempotency_key": idem,
            }

        from sales_hub_messaging.domain.enums import Channel
        from sales_hub_messaging.tenancy import store as tenant_store
        from sales_hub_messaging.tenancy.adapters import build_adapter

        channel = Channel(contact["platform"])
        config = await tenant_store.get_connection_config(pool, tenant_id, channel)
        if config is None:
            raise HTTPException(
                503, f"کانال {contact['platform']} برای این مستأجر فعال نیست"
            )
        adapter = build_adapter(channel, config, settings)
        try:
            result = await adapter.send_text(
                contact["handle"], text,
                idempotency_key=(
                    f"gw:{contact_id}:{idem}" if idem
                    else f"gw:{contact_id}:{len(text)}"
                ),
            )
            external_message_id = getattr(result, "external_message_id", None)
        except Exception as exc:
            raise HTTPException(
                502, "ارسال به پیام‌رسان ناموفق بود — پیام در گفتگو ثبت نشد"
            ) from exc
        finally:
            await adapter.close()

        record = await conv_store.record_gateway_send(
            pool,
            tenant_id=tenant_id,
            contact_id=contact_id,
            text=text,
            external_message_id=external_message_id,
            idempotency_key=idem,
            audit_actor=getattr(requester, "actor", None) or "crm-gateway",
            sync_to_crm=settings.crm.sync_operator_replies,
        )
        record["status"] = "sent"
        return record

    @router.get(
        "/{contact_id}/messages/since",
        summary="pull-sync: پیام‌های نو برای CRM (وب‌هوک‌نشده)",
    )
    async def messages_since(
        contact_id: str,
        since: str = "",
        limit: int = 100,
        requester: Any = Depends(require_requester),
    ) -> dict[str, Any]:
        """⭐ بخش ۴: pull-sync — CRM بدون وب‌هوک هم از گفتگو عقب نمی‌ماند.

        ``since`` = ISO timestamp (مثلاً مقدار ``next_since`` پاسخ قبلی).
        بدون ``since`` از ۲۴ ساعت اخیر. پیام‌ها صعودی (قدیمی→جدید) با
        جهت/متن/رسانه/``crm_synced``؛ پاسخ ``next_since`` برای صفحهٔ بعد.
        """
        tenant_id = _tenant_of(requester)
        await _assert_contact_in_tenant(pool, tenant_id, contact_id)
        return await conv_store.messages_since(
            pool,
            tenant_id=tenant_id,
            contact_id=contact_id,
            since=since,
            limit=limit,
        )

    @router.get(
        "/sla/stale",
        summary="گفتگوهای بی‌پاسخ فراتر از سقف SLA (دقیقه)",
    )
    async def sla_stale(
        minutes: int = 60,
        limit: int = 50,
        requester: Any = Depends(require_requester),
    ) -> dict[str, Any]:
        """⭐ بخش ۴: پایش SLA — آخرین پیام «ورودیِ بی‌پاسخ» هر گفتگو.

        گفتگوهایی که آخرین پیام ورودی‌شان هنوز ``is_reply=FALSE`` است و
        عمرش از ``minutes`` دقیقه گذشته. اولویت = قدیمی‌ترین بی‌پاسخ.
        """
        tenant_id = _tenant_of(requester)
        return await conv_store.stale_unanswered(
            pool, tenant_id=tenant_id, minutes=minutes, limit=limit,
        )

    return router


async def _assert_contact_in_tenant(pool: Any, tenant_id: str, contact_id: str) -> None:
    """گارد ownership: مخاطب باید متعلق به همان مستأجر باشد (403/404)."""
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT tenant_id FROM customer_messenger_contacts WHERE id=$1::uuid",
            contact_id,
        )
    if row is None:
        raise HTTPException(404, "مخاطب یافت نشد")
    if str(row["tenant_id"]) != tenant_id:
        raise HTTPException(403, "این مخاطب متعلق به مستأجر شما نیست")
