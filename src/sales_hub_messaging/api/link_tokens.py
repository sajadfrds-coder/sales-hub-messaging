"""⭐ گام ۱ (Issue #9): API صدور لینک اختصاصی مشتری.

پیش‌زمینه: ``issue_link_token`` (بخش ۸ / migration 018) ساخته شده بود اما
هیچ مصرف‌کنندهٔ عملیاتی نداشت — مدیر سازمان راهی برای دادن لینک استارتِ
اختصاصی به مشتریِ فاقد کمپین نداشت. این router همان شکاف را می‌بندد:
زیرساخت توکن → قابلیت قابل فراخوانی.

مسیرها:
  * ``POST /api/v1/link-tokens`` — صدور idempotent برای هویت CRM؛
  * ``GET  /api/v1/link-tokens`` — فهرست توکن‌های فعال (پنل/گزارش).

تصمیم‌های طراحی:
  * **بدون ``purpose``**: جدول ``customer_link_tokens`` ستون purpose ندارد و
    نباید داشته باشد — purpose سیاستِ «ارسال» است (``send_requests``، بند
    ۱۱.۲)؛ توکن فقط «شناسایی» است (بند ۵.۱) و از مسیر رضایت جدا می‌ماند.
  * **tenant-scoping یکسان با مرکز پیام‌ها**: کلید API مستأجر → همان
    مستأجر؛ توکن مدیر → مستأجر سیستم (قرارداد list_send_requests).
  * **گیت نرخ**: همان ``require_requester`` (گیت per-key کلید API)؛ مسیر
    مدیر عامدانه از گیت عبور می‌کند (قرارداد app).
  * **لینک استارت**: ربات بله همان مستأجر (``get_bot_username``) با fallback
    پیکربندی سراسری؛ نبود ربات → ``start_link=null`` (صدور توکن نباید به
    پیکربندی بله گره بخورد — توکن مستقل از کانال است، سند ۵.۱).

امنیت ممیزی: ``ref_code`` **هرگز** در ``audit_logs`` نمی‌نشیند — توکن
اعتبار شناسایی است (دارنده‌اش می‌تواند چت خود را به پروندهٔ مشتری ببندد)
و لاگ append-only جای اعتبار زنده نیست؛ در پاسخ فقط به صدورکنندهٔ
احراز‌شده برمی‌گردد.
"""

from __future__ import annotations

import logging
from typing import Any

from fastapi import APIRouter, Depends, HTTPException

from sales_hub_messaging import audit
from sales_hub_messaging.config import Settings
from sales_hub_messaging.crm_sync import link_tokens
from sales_hub_messaging.domain.enums import Channel
from sales_hub_messaging.sending.start_link import build_start_link
from sales_hub_messaging.tenancy.store import (
    SYSTEM_TENANT_ID,
    get_bot_username,
)

logger = logging.getLogger(__name__)


def _iso(value: Any) -> str | None:
    """isoformat اگر datetime باشد — در تست/تولید یکسان."""
    if value is None:
        return None
    iso = getattr(value, "isoformat", None)
    return iso() if callable(iso) else str(value)


def build_link_tokens_router(
    pool: Any,
    settings: Settings,
    require_requester: Any,
) -> APIRouter:
    """ساخت router صدور لینک اختصاصی — به app اصلی متصل می‌شود."""
    router = APIRouter(prefix="/api/v1", tags=["link-tokens"])

    def _tenant_of(requester: Any) -> str:
        return SYSTEM_TENANT_ID if requester.admin else requester.tenant_id

    def _actor_of(requester: Any) -> str:
        """مشخصهٔ پایدارِ صدورکننده — hash کلید API اپراتور یا «admin»."""
        return getattr(requester, "api_key_hash", None) or "admin"

    @router.post(
        "/link-tokens",
        summary="صدور لینک اختصاصی مشتری (idempotent)",
    )
    async def issue_token(
        body: dict[str, Any],
        requester: Any = Depends(require_requester),
    ) -> dict[str, Any]:
        """توکن SH-XXXXXXXX برای هویت CRM — توکنِ فعال موجود برگردانده می‌شود.

        قرارداد:
          * ``crm_identity_id`` (اجباری) — باید مخاطبِ «همین مستأجر» باشد؛
          * idempotent: اگر هویت توکن استفاده‌نشده/منقضی‌نشده دارد، همان
            برگردانده می‌شود (``newly_issued=false``) و ردیف تازه ساخته نمی‌شود؛
          * ``start_link`` فقط کمکِ ارسال است: لینک استارت ربات بله با همین
            ref_code؛ نبود رباتِ تنظیم‌شده → ``null`` (توکن همچنان معتبر است).
        """
        tenant_id = _tenant_of(requester)
        crm_identity_id = str(body.get("crm_identity_id") or "").strip()
        if not crm_identity_id:
            raise HTTPException(422, "crm_identity_id الزامی است")
        actor = _actor_of(requester)

        async with pool.acquire() as conn:
            # گارد مالکیت: هویت باید مخاطب همین مستأجر باشد (بدون bind حدسی).
            owned = await conn.fetchval(
                """
                SELECT 1 FROM crm_contacts
                WHERE tenant_id=$1::uuid AND crm_identity_id=$2
                LIMIT 1
                """,
                tenant_id,
                crm_identity_id,
            )
            if not owned:
                raise HTTPException(
                    404, "هویت CRM یافت نشد یا متعلق به این مستأجر نیست"
                )

            row = await link_tokens.active_token_for_identity(
                conn, tenant_id=tenant_id, crm_identity_id=crm_identity_id,
            )
            newly_issued = row is None
            if newly_issued:
                await link_tokens.issue_link_token(
                    conn,
                    tenant_id=tenant_id,
                    crm_identity_id=crm_identity_id,
                    created_by=actor,
                )
                row = await link_tokens.active_token_for_identity(
                    conn, tenant_id=tenant_id, crm_identity_id=crm_identity_id,
                )
                if row is None:
                    # درج انجام نشد (حالت غیرعادی) — صدور کاذب برنگردانیم.
                    raise HTTPException(
                        503, "صدور توکن ناموفق بود؛ دوباره تلاش کنید"
                    )
            ref_code = str(row["ref_code"])

            # لینک استارت ربات بله — فقط کمک ارسال؛ شکستش صدور را خراب نمی‌کند.
            bot: str | None = None
            try:
                bot = await get_bot_username(pool, tenant_id, Channel.BALE)
            except Exception:
                logger.warning("خواندن bot_username ناموفق بود", exc_info=True)
            if not bot:
                bot = (
                    getattr(settings.bale, "bot_username", "") or ""
                ).strip().lstrip("@") or None
            start_link = (
                build_start_link(Channel.BALE, bot, ref_code) if bot else None
            )

            # ممیزی — بدون ref_code (اعتبار شناسایی؛ append-only جایش نیست).
            await audit.record(
                conn,
                actor=actor,
                action="link_token.issue",
                target=crm_identity_id,
                details={
                    "newly_issued": newly_issued,
                    "ttl_days": link_tokens.TOKEN_TTL_DAYS,
                },
            )

        return {
            "crm_identity_id": crm_identity_id,
            "ref_code": ref_code,
            "expires_at": _iso(row.get("expires_at")),
            "newly_issued": newly_issued,
            "ttl_days": link_tokens.TOKEN_TTL_DAYS,
            "start_link": start_link,
        }

    @router.get("/link-tokens", summary="فهرست توکن‌های فعال مستأجر")
    async def list_tokens(
        crm_identity_id: str | None = None,
        include_used: bool = False,
        requester: Any = Depends(require_requester),
    ) -> dict[str, Any]:
        """توکن‌های فعال (منقضی‌نشده) — پیش‌فرض فقط استفاده‌نشده‌ها.

        ``crm_identity_id`` اختیاری = فیلتر یک هویت؛ ``include_used=true``
        مصرف‌شده‌ها را هم می‌آورد (گزارش اینکه چه چیزی صادر و مصرف شد).
        """
        tenant_id = _tenant_of(requester)
        async with pool.acquire() as conn:
            rows = await link_tokens.list_active_tokens(
                conn,
                tenant_id=tenant_id,
                crm_identity_id=crm_identity_id,
                include_used=include_used,
            )
        return {
            "count": len(rows),
            "tokens": [
                {
                    "crm_identity_id": r.get("crm_identity_id"),
                    "ref_code": r.get("ref_code"),
                    "expires_at": _iso(r.get("expires_at")),
                    "used_at": _iso(r.get("used_at")),
                    "used_by_chat": r.get("used_by_chat"),
                    "created_by": r.get("created_by"),
                    "created_at": _iso(r.get("created_at")),
                }
                for r in rows
            ],
        }

    return router
