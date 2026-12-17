"""کمپین هوشمند — ارسال به «همهٔ مخاطبین CRM دارای شماره تلفن» با انتخاب
خودکار کانال هر مخاطب (فرستادهٔ اصلی خواستهٔ کاربر):

    «هر مخاطبی که در CRM ثبت شده و پرونده‌اش شماره تلفن دارد، باید پیام
     بگیرد: اگر بات را استارت کرده بود از ربات بفرست؛ اگر نه، پیامِ استارت
     و فایل خودکار به شماره‌اش پیامک شود."

مسیریابی (RoutingMode):
    AUTO      → مخاطبِ دارای باتِ استارت‌شده (started_at + رضایت فعال) از
                «بات» می‌گیرد (متن + فایل مستقیم در چت بات)؛ بقیه از مسیر
                پیامکی به شماره موبایلشان. کانال پیامک انتخابی مستأجر است:
                  * bale_safir (پیش‌فرض) — فایل تا ۵۰۰MB + زیرنویس + لینک
                    استارت (داخل شبکهٔ بله؛ فقط به کاربران بله می‌رسد).
                  * smsir — پیامک واقعی GSM (پنل SMS.ir شرکت IPeCompany)؛
                    فقط-متن با لینک استارت (هر شماره‌ای، حتی بدون بله).
                کاربر پیامک را می‌خواند، لینک را می‌زند، بات استارت می‌شود
                (وب‌هوک) و از آن به بعد مسیرش خودکار بات می‌شود.
    BOT_ONLY  → فقط استارت‌کرده‌ها (بدون هزینه پیامک).
    SMS_ONLY  → همه از مسیر پیامک (حتی استارت‌کرده‌ها).

چرا صف/درخواست جدیدی نمی‌سازیم؟ کمپین «همان send_request» است که مقاصدش
را RoutingEngine انتخاب کرده است — outbox/retry/CRM-sync سه‌گانه دست‌نخورده
می‌ماند (قاعدهٔ طلایی معماری: یک مسیر ارسال، یک چرخهٔ عمر).
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Any

import asyncpg

from sales_hub_messaging import security
from sales_hub_messaging.domain.enums import Channel, ConsentEventType, RoutingMode
from sales_hub_messaging.sending import outbox
from sales_hub_messaging.tenancy.store import SYSTEM_TENANT_ID

logger = logging.getLogger(__name__)

#: کانال‌هایی که «بات‌محور»اند و استارت ربات برایشان معنا دارد.
BOT_CHANNELS = (Channel.BALE, Channel.TELEGRAM_BOT, Channel.EITAA, Channel.RUBIKA)

#: کانال‌هایی که با «شماره موبایل» می‌فرستند (بدون نیاز به استارت بات).
PHONE_CHANNELS = (Channel.BALE_SAFIR, Channel.TELEGRAM_USER, Channel.SMSIR)

#: سقف ایمنی مخاطبان هر کمپین — جلوگیری از فرستادن ناخواستهٔ انبوه.
MAX_AUDIENCE = 20_000


# ---------------------------------------------------------------------- results


@dataclass(slots=True)
class RoutingStats:
    """آمار شفاف کمپین — هم برای dry-run و هم برای اجرای واقعی."""

    audience_total: int = 0        # همهٔ مخاطبین سینک‌شدهٔ CRM (بعد از فیلتر q)
    with_phone: int = 0            # دارای شماره موبایل
    via_bot: int = 0               # مسیر: بات (استارت‌شده)
    via_sms: int = 0               # مسیر: پیامک
    registered_sms: int = 0        # مخاطب جدید که برای پیامک ثبت شد
    consent_granted_auto: int = 0  # رضایتی که با auto_consent ثبت شد
    would_register_sms: int = 0    # (dry-run) می‌بایست ثبت می‌شد
    would_grant_consent: int = 0   # (dry-run) رضایت می‌بایست ثبت می‌شد
    skipped_no_phone: int = 0      # پرونده بدون شماره موبایل
    skipped_not_started: int = 0   # bot_only: بات را استارت نکرده
    skipped_no_consent: int = 0    # رضایت فعال ندارد و auto_consent=false
    skipped_blocked: int = 0       # مخاطب BLOCKED
    duplicates_merged: int = 0     # دو پروندهٔ CRM → یک مقصد مشترک

    def as_dict(self) -> dict[str, int]:
        return {k: getattr(self, k) for k in self.__slots__}  # type: ignore[attr-defined]


@dataclass(slots=True)
class RoutingResult:
    targets: list[outbox.TargetIn] = field(default_factory=list)
    stats: RoutingStats = field(default_factory=RoutingStats)
    warnings: list[str] = field(default_factory=list)


# ---------------------------------------------------------------------- routing


async def route_crm_audience(
    pool: asyncpg.Pool,
    tenant_id: str,
    *,
    mode: RoutingMode = RoutingMode.AUTO,
    bot_channel: Channel = Channel.BALE,
    sms_channel: Channel = Channel.BALE_SAFIR,
    q: str = "",
    limit: int = 2000,
    crm_person_ids: list[str] | None = None,
    auto_consent: bool = False,
    apply: bool = True,
) -> RoutingResult:
    """انتخاب مسیر «هر مخاطب CRM» — قلب کمپین هوشمند.

    ``apply=False`` (dry-run) هیچ چیزی نمی‌نویسد؛ فقط می‌شمارد که چه می‌شد.
    ``auto_consent`` تصمیم صریح مستأجر است: رضایت مخاطبین سینک‌شدهٔ CRM را
    GRANTED ثبت می‌کند تا ارسال ممکن شود (سیاست رضایت بقیهٔ سیستم دست‌نخورده
    می‌ماند؛ بدون آن، مخاطب بدون رضایت skip می‌شود).
    """
    if bot_channel not in BOT_CHANNELS:
        raise ValueError(
            "bot_channel باید بات‌محور باشد: " + "، ".join(c.value for c in BOT_CHANNELS)
        )
    if sms_channel not in PHONE_CHANNELS:
        raise ValueError(
            "sms_channel باید شماره‌محور باشد: " + "، ".join(c.value for c in PHONE_CHANNELS)
        )
    limit = max(1, min(int(limit), MAX_AUDIENCE))

    stats = RoutingStats()
    result = RoutingResult(stats=stats)

    async with pool.acquire() as conn:
        # ۱) مخاطبان: پرونده‌های سینک‌شدهٔ CRM (فیلتر اختیاری نام/شماره/کد مشتری)
        like = f"%{q.strip()}%" if q.strip() else None
        person_ids = crm_person_ids or None
        rows = await conn.fetch(
            """
            SELECT crm_person_id, crm_identity_id, display_name, mobile_phone
            FROM crm_contacts
            WHERE tenant_id = $1
              AND ($2::text IS NULL OR display_name ILIKE $2
                   OR mobile_phone LIKE $2 OR customer_number LIKE $2)
              AND ($4::text[] IS NULL OR crm_person_id = ANY($4))
            ORDER BY last_synced_at DESC
            LIMIT $3
            """,
            tenant_id,
            like,
            limit,
            person_ids,
        )
        stats.audience_total = len(rows)

        # ۲) نقشهٔ «باتِ استارت‌شده» — crm_identity_id → contact_id
        if mode is not RoutingMode.SMS_ONLY:
            bot_rows = await conn.fetch(
                """
                SELECT crm_identity_id, id
                FROM customer_messenger_contacts
                WHERE tenant_id = $1 AND platform = $2
                  AND status = 'VERIFIED' AND consent_status = 'GRANTED'
                  AND started_at IS NOT NULL
                ORDER BY started_at ASC, created_at ASC
                """,
                tenant_id,
                bot_channel.value,
            )
            bot_map: dict[str, str] = {}
            for r in bot_rows:
                key = str(r["crm_identity_id"]) if r["crm_identity_id"] else ""
                if key and key not in bot_map:
                    bot_map[key] = str(r["id"])

        # ۳) مخاطبان دارای موبایل + نقشهٔ مخاطبین پیامکی موجود (بر اساس hash)
        from sales_hub_messaging.adapters.bale_safir import normalize_phone
        with_phone: list[tuple[asyncpg.Record, str, str]] = []
        for row in rows:
            raw_phone = (row["mobile_phone"] or "").strip()
            if not raw_phone:
                stats.skipped_no_phone += 1
                continue
            try:
                phone = normalize_phone(raw_phone)
            except Exception:  # noqa: BLE001 — شمارهٔ نامعتبر skip می‌شود
                stats.skipped_no_phone += 1
                continue
            with_phone.append((row, phone, security.lookup_hash(phone)))
        stats.with_phone = len(with_phone)

        sms_map: dict[str, asyncpg.Record] = {}
        if mode is not RoutingMode.BOT_ONLY:
            hashes = list({h for _, _, h in with_phone})
            if hashes:
                sms_rows = await conn.fetch(
                    """
                    SELECT id, handle_hash, status, consent_status
                    FROM customer_messenger_contacts
                    WHERE tenant_id = $1 AND platform = $2
                      AND handle_hash = ANY($3::text[])
                    """,
                    tenant_id,
                    sms_channel.value,
                    hashes,
                )
                sms_map = {r["handle_hash"]: r for r in sms_rows}

    # ۴) تصمیم مسیر هر مخاطب
    seen_contact_ids: set[str] = set()
    # ⭐ رفع باگ آمار/consent دوتایی: وقتی دو ردیف CRM همان شمارهٔ نرمال‌شده را
    # دارند، ``sms_map`` (پیش از حلقه ساخته شده) ردیفِ تازه‌ثبت‌شده را نمی‌بیند
    # و ردیف دوم دوباره register_contact + record_consent(GRANTED) را فراخوانی
    # می‌کرد → آمار registered_sms/consent_granted_auto دوبرابر و دو رخداد consent
    # تکراری. اکنون phone_hash دیده‌شده کوتاه‌می‌شود.
    seen_phones: set[str] = set()
    targets: list[outbox.TargetIn] = []
    for row, phone, phone_hash in with_phone:
        identity = (row["crm_identity_id"] or "").strip()
        # ⚠️ رفع باگ «همیشه به یک نفر می‌رود»: اگر identity خالی باشد، نباید
        # در bot_map جستجو شود — در غیر این صورت همهٔ مخاطبین بدون identity
        # به همان یک مخاطبی که identity خالی دارد و بات را استارت کرده نگاشت
        # می‌شوند و پیام همیشه به همان یک نفر می‌رود.
        bot_contact_id = (
            bot_map.get(identity) if (identity and mode is not RoutingMode.SMS_ONLY) else None
        )

        if mode is RoutingMode.BOT_ONLY and not bot_contact_id:
            stats.skipped_not_started += 1
            continue

        if bot_contact_id:
            contact_id, platform = bot_contact_id, bot_channel
        else:
            existing = sms_map.get(phone_hash)
            if existing is not None and existing["status"] == "BLOCKED":
                stats.skipped_blocked += 1
                continue
            if existing is None:
                # ⭐ شمارهٔ تکراری: اگر همین phone_hash در این کمپین قبلاً پردازش
                # شده، ثبت/consent دوم را کوتاه کن (ON CONFLICT همان contact_id
                # را برمی‌گرداند ولی رخداد consent تکراری ساخته می‌شد).
                if phone_hash in seen_phones:
                    stats.duplicates_merged += 1
                    continue
                # مخاطبِ پیامکی هنوز ثبت نشده — ثبتِ خودکار فقط با تصمیم صریح
                # مستأجر (auto_consent) معنا دارد؛ بدون آن پیام هم نباید برود.
                if not auto_consent:
                    stats.skipped_no_consent += 1
                    seen_phones.add(phone_hash)
                    continue
                if not apply:
                    stats.would_register_sms += 1
                    seen_phones.add(phone_hash)
                    continue
                contact_id = await outbox.register_contact(
                    pool,
                    crm_identity_id=identity,
                    platform=sms_channel,
                    handle=phone,
                    handle_type="phone",
                    source="campaign",
                    verify=True,
                    tenant_id=tenant_id,
                )
                seen_phones.add(phone_hash)
                stats.registered_sms += 1
                await outbox.record_consent(
                    pool, contact_id, ConsentEventType.GRANTED, source="campaign_auto_consent"
                )
                stats.consent_granted_auto += 1
            else:
                # ⭐ رفع باگ: شمارهٔ تکراری در کمپین. دو ردیف CRM با همان phone_hash
                # هر دو به همان مخاطب موجود نگاشته می‌شوند؛ بدون این گارد،
                # record_consent(GRANTED) دوبار صدا زده می‌شد و stats تورم
                # می‌کرد (sms_map قبل از حلقه ساخته شده و consent_status stale است).
                if phone_hash in seen_phones:
                    stats.duplicates_merged += 1
                    continue
                seen_phones.add(phone_hash)
                contact_id = str(existing["id"])
                if existing["consent_status"] != "GRANTED":
                    # مخاطبِ موجودِ بدون رضایت — فقط با auto_consent فعال می‌شود
                    if not auto_consent:
                        stats.skipped_no_consent += 1
                        continue
                    if not apply:
                        stats.would_grant_consent += 1
                        continue
                    await outbox.record_consent(
                        pool, contact_id, ConsentEventType.GRANTED, source="campaign_auto_consent"
                    )
                    stats.consent_granted_auto += 1
            platform = sms_channel

        if contact_id in seen_contact_ids:
            stats.duplicates_merged += 1
            continue
        seen_contact_ids.add(contact_id)
        if platform is bot_channel:
            stats.via_bot += 1
        else:
            stats.via_sms += 1
        targets.append(outbox.TargetIn(platform=platform, contact_id=contact_id))

    result.targets = targets
    result.warnings = await _channel_warnings(pool, tenant_id, bot_channel, sms_channel, mode)
    logger.info(
        "campaign routing tenant=%s mode=%s audience=%s bot=%s sms=%s skipped=%s",
        tenant_id[:8],
        mode.value,
        stats.audience_total,
        stats.via_bot,
        stats.via_sms,
        stats.skipped_no_phone + stats.skipped_no_consent + stats.skipped_not_started,
    )
    return result


async def _channel_warnings(
    pool: asyncpg.Pool,
    tenant_id: str,
    bot_channel: Channel,
    sms_channel: Channel,
    mode: RoutingMode,
) -> list[str]:
    """هشدار نرم: کانالی که در DB اتصالِ فعال ندارد (آیتم‌هایش در worker
    چندمستأجری FAILED می‌شوند). در استقرار ایستا (تنظیمات .env) بی‌اثر است."""
    warnings: list[str] = []
    async with pool.acquire() as conn:
        for label, channel in (
            ("بات", bot_channel),
            ("پیامک", sms_channel),
        ):
            if mode is RoutingMode.SMS_ONLY and channel is bot_channel:
                continue
            if mode is RoutingMode.BOT_ONLY and channel is sms_channel:
                continue
            found = await conn.fetchval(
                "SELECT 1 FROM messenger_connections "
                "WHERE tenant_id=$1 AND platform=$2 AND status <> 'DISABLED'",
                tenant_id,
                channel.value,
            )
            if not found:
                warnings.append(
                    f"کانال {channel.value} ({label}) برای این مستأجر اتصالِ فعالی در "
                    "دیتابیس ندارد؛ اگر send-worker با --multi-tenant اجرا می‌شود "
                    f"آیتم‌های {channel.value} با خطای channel_not_configured فیل می‌شوند. "
                    "در استقرار ایستا (تنظیمات .env) این هشدار بی‌اثر است."
                )
    return warnings


# -------------------------------------------------------------------- campaign


@dataclass(slots=True)
class CampaignSpec:
    """ورودی پارس‌شدهٔ کمپین — مشترک بین API مدیر، API مستأجر و CLI."""

    message_text: str
    files: list[outbox.FileIn]
    mode: RoutingMode = RoutingMode.AUTO
    bot_channel: Channel = Channel.BALE
    sms_channel: Channel = Channel.BALE_SAFIR
    q: str = ""
    limit: int = 2000
    crm_person_ids: list[str] = field(default_factory=list)
    auto_consent: bool = False
    dry_run: bool = False
    crm_identity_id: str = ""
    created_by: str = "campaign"


def _validate_smsir_spec(spec: CampaignSpec) -> None:
    """پیامک واقعی (SMS.ir) پیوست فایل ندارد — کمپین باید فقط-متن باشد."""
    if spec.sms_channel is Channel.SMSIR and spec.files:
        raise ValueError(
            "پیامک واقعی (sms.ir) قابلیت ارسال فایل ندارد؛ برای ارسال فایل از "
            "sms_platform=bale_safir استفاده کنید (فایل تا ۵۰۰MB داخل بله) یا "
            "کمپین را فقط-متن بفرستید — متن شامل لینک استارت ربات است و فایل "
            "پس از استارت کاربر، خودکار در بله ارسال می‌شود."
        )


def parse_campaign_body(body: dict[str, Any]) -> CampaignSpec:
    """اعتبارسنجی/پارس بدنهٔ API کمپین — خطاها پیام فارسی روشن دارند."""
    message_text = str(body.get("message_text") or "").strip()
    files = []
    # ⭐ گارد ورودی: storage_key باید مسیر نسبی بدون پیمایش والدین باشد (مکمل
    # _resolve_storage_path در worker)؛ size_bytes هم کف/سقف می‌خورد تا مقدار
    # مخرب، upload_timeout را بزرگ نکند (تقویت race reaper).
    _MAX_FILE_BYTES = 2 * 1024 * 1024 * 1024  # 2GB — سقف سخیف
    for f in body.get("files") or []:
        try:
            sk = str(f["storage_key"])
        except (KeyError, TypeError) as exc:
            raise ValueError("فایل نامعتبر است (storage_key)") from exc
        from pathlib import Path as _Path

        if sk and (sk.startswith("/") or ".." in _Path(sk).parts):
            raise ValueError(
                "storage_key باید مسیر نسبی بدون پیمایش والدین باشد (مسیر مطلق/.. ممنوع)."
            )
        try:
            raw_size = int(f["size_bytes"])
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError("فایل نامعتبر است (size_bytes)") from exc
        # ⭐ document_version_id/file_name هم guard شوند (KeyError → 422 نه 500).
        try:
            doc_ver = str(f["document_version_id"])
            file_name = str(f["file_name"])
        except (KeyError, TypeError) as exc:
            raise ValueError("فایل نامعتبر است (document_version_id/file_name)") from exc
        files.append(
            outbox.FileIn(
                document_version_id=doc_ver,
                storage_key=sk,
                file_name=file_name,
                size_bytes=max(0, min(raw_size, _MAX_FILE_BYTES)),
            )
        )
    if not files and not message_text:
        raise ValueError("حداقل یک فایل یا متن پیام الزامی است")

    routing = body.get("routing") or {}
    try:
        mode = RoutingMode(str(routing.get("mode") or "auto"))
        bot_channel = Channel(str(routing.get("bot_platform") or "bale"))
        sms_channel = Channel(str(routing.get("sms_platform") or "bale_safir"))
    except ValueError as exc:
        raise ValueError(f"routing نامعتبر است (mode/bot_platform/sms_platform): {exc}") from exc

    audience = body.get("audience") or {}
    q = str(audience.get("q") or "")
    try:
        limit = max(1, min(int(audience.get("limit") or 2000), MAX_AUDIENCE))
    except (TypeError, ValueError) as exc:
        raise ValueError("audience.limit باید عدد باشد") from exc
    crm_person_ids = [str(x) for x in (audience.get("crm_person_ids") or []) if str(x).strip()]

    spec = CampaignSpec(
        message_text=message_text,
        files=files,
        mode=mode,
        bot_channel=bot_channel,
        sms_channel=sms_channel,
        q=q,
        limit=limit,
        crm_person_ids=crm_person_ids,
        auto_consent=bool(body.get("auto_consent", False)),
        dry_run=bool(body.get("dry_run", False)),
        crm_identity_id=str(body.get("crm_identity_id") or ""),
        created_by=str(body.get("created_by") or "campaign"),
    )
    _validate_smsir_spec(spec)
    return spec


async def create_campaign(
    pool: asyncpg.Pool,
    *,
    tenant_id: str = SYSTEM_TENANT_ID,
    idempotency_key: str,
    spec: CampaignSpec,
) -> dict[str, Any]:
    """مسیریابی مخاطبان CRM + ساخت درخواست ارسال — خروجی برای API/CLI.

    idempotent: کلید تکراری درخواست موجود را برمی‌گرداند (هیچ دوبل‌فرستی).
    """
    _validate_smsir_spec(spec)
    routing = await route_crm_audience(
        pool,
        tenant_id,
        mode=spec.mode,
        bot_channel=spec.bot_channel,
        sms_channel=spec.sms_channel,
        q=spec.q,
        limit=spec.limit,
        crm_person_ids=spec.crm_person_ids or None,
        auto_consent=spec.auto_consent,
        apply=not spec.dry_run,
    )
    # ⭐ برآورد اعتبار پیامک پیش از اجرا (آپدیت سنگین سوم): خروجی dry-run و
    # واقعی هر دو این عدد را دارند تا کاربر قبل از شلیک بداند چند کسر اعتبار
    # در پیش است (پارت‌های کپشن سقف‌دار با fit_sms_caption حساب می‌شود).
    estimated_sms_credits = 0
    if routing.stats.via_sms and spec.sms_channel is Channel.SMSIR:
        from sales_hub_messaging.adapters.smsir import fit_sms_caption, sms_parts

        sample = fit_sms_caption(
            f"{spec.message_text}\n(کد پیگیری: SH-XXXXXXXX)",
            max_parts=outbox.smsir_defaults().max_parts,
        )
        estimated_sms_credits = routing.stats.via_sms * sms_parts(sample)
    payload: dict[str, Any] = {
        "dry_run": spec.dry_run,
        "stats": routing.stats.as_dict(),
        "warnings": routing.warnings,
        "estimated_sms_credits": estimated_sms_credits,
        "request_id": None,
        "created": False,
        "view": None,
    }
    if spec.dry_run or not routing.targets:
        return payload

    request_id, created = await outbox.create_send_request(
        pool,
        idempotency_key=idempotency_key,
        # صاحبِ کمپین؛ هویتِ هر مشتری هنگام ثبت سابقه از خودِ مخاطب خوانده می‌شود
        crm_identity_id=spec.crm_identity_id or f"campaign:{idempotency_key}",
        message_text=spec.message_text,
        files=spec.files,
        targets=routing.targets,
        created_by=spec.created_by,
        queue_now=True,
        tenant_id=tenant_id,
    )
    payload["request_id"] = request_id
    payload["created"] = created
    payload["view"] = await outbox.get_request_view(pool, request_id, tenant_id=tenant_id)
    return payload


async def send_to_single_contact(
    pool: asyncpg.Pool,
    *,
    tenant_id: str = SYSTEM_TENANT_ID,
    idempotency_key: str,
    crm_person_id: str,
    message_text: str,
    files: list[outbox.FileIn] | None = None,
    bot_channel: Channel = Channel.BALE,
    sms_channel: Channel = Channel.BALE_SAFIR,
    auto_consent: bool = False,
) -> dict[str, Any]:
    """ارسال پیام به **یک مخاطب خاص** با crm_person_id.

    رفع باگ «همیشه به یک نفر می‌رود»:
    این تابع مستقیماً crm_person_id را از جدول crm_contacts جست‌وجو می‌کند
    (نه از طریق crm_identity_id که ممکن است خالی باشد). سپس:
      * اگر مخاطب بات را استارت کرده → از بات ارسال می‌شود
      * وگرنه → از سفیر بله (یا کانال شماره‌محور انتخابی) به شماره خودش

    برخلاف create_campaign، این تابع فقط به همان یک مخاطب می‌فرستد.
    """
    files = files or []
    if not files and not message_text.strip():
        raise ValueError("حداقل یک فایل یا متن پیام الزامی است")

    # ۱) پیدا کردن مخاطب از crm_contacts با crm_person_id دقیق
    async with pool.acquire() as conn:
        contact_row = await conn.fetchrow(
            """
            SELECT crm_person_id, crm_identity_id, display_name, mobile_phone
            FROM crm_contacts
            WHERE tenant_id = $1 AND crm_person_id = $2
            """,
            tenant_id,
            crm_person_id,
        )
    if contact_row is None:
        raise ValueError(f"مخاطب با crm_person_id={crm_person_id} یافت نشد")

    phone = (contact_row["mobile_phone"] or "").strip()
    identity = (contact_row["crm_identity_id"] or "").strip()

    if not phone:
        raise ValueError(
            f"مخاطب «{contact_row['display_name']}» شماره موبایل ندارد؛ ارسال ممکن نیست."
        )

    # ۲) نرمال‌سازی شماره (سفیر فرمت 989… می‌خواهد)
    from sales_hub_messaging.adapters.bale_safir import normalize_phone
    try:
        normalized_phone = normalize_phone(phone)
    except Exception as exc:
        raise ValueError(f"شماره موبایل «{phone}» نامعتبر است: {exc}") from exc

    # ۳) بررسی آیا بات را استارت کرده؟ (با identity دقیق)
    target_contact_id: str | None = None
    target_platform: Channel = sms_channel  # پیش‌فرض: سفیر بله

    if identity:
        async with pool.acquire() as conn:
            bot_row = await conn.fetchrow(
                """
                SELECT id FROM customer_messenger_contacts
                WHERE tenant_id = $1 AND platform = $2
                  AND crm_identity_id = $3
                  AND status = 'VERIFIED' AND consent_status = 'GRANTED'
                  AND started_at IS NOT NULL
                ORDER BY started_at ASC, created_at ASC
                LIMIT 1
                """,
                tenant_id,
                bot_channel.value,
                identity,
            )
        if bot_row is not None:
            target_contact_id = str(bot_row["id"])
            target_platform = bot_channel

    # ۴) اگر بات را استارت نکرده، از سفیر بله (شماره‌محور) بفرست
    if target_contact_id is None:
        phone_hash = security.lookup_hash(normalized_phone)
        async with pool.acquire() as conn:
            existing = await conn.fetchrow(
                """
                SELECT id, status, consent_status FROM customer_messenger_contacts
                WHERE tenant_id = $1 AND platform = $2 AND handle_hash = $3
                """,
                tenant_id,
                sms_channel.value,
                phone_hash,
            )

        if existing is not None:
            if existing["status"] == "BLOCKED":
                raise ValueError("این مخاطب مسدود شده است.")
            target_contact_id = str(existing["id"])
            # اگه رضایت ندارد و auto_consent فعال است، رضایت بده
            if existing["consent_status"] != "GRANTED":
                if not auto_consent:
                    raise ValueError(
                        "مخاطب رضایت فعال ندارد؛ auto_consent=true لازم است."
                    )
                await outbox.record_consent(
                    pool, target_contact_id, ConsentEventType.GRANTED,
                    source="single_send_auto",
                )
        else:
            # ثبت مخاطب جدید برای سفیر بله
            if not auto_consent:
                raise ValueError(
                    "مخاطب هنوز ثبت نشده؛ auto_consent=true لازم است."
                )
            target_contact_id = await outbox.register_contact(
                pool,
                crm_identity_id=identity,
                platform=sms_channel,
                handle=normalized_phone,
                handle_type="phone",
                source="single_send",
                verify=True,
                tenant_id=tenant_id,
            )
            await outbox.record_consent(
                pool, target_contact_id, ConsentEventType.GRANTED,
                source="single_send_auto",
            )

    # ۵) ساخت درخواست ارسال با فقط این یک مقصد
    target = outbox.TargetIn(platform=target_platform, contact_id=target_contact_id)
    request_id, created = await outbox.create_send_request(
        pool,
        idempotency_key=idempotency_key,
        crm_identity_id=identity or f"single:{crm_person_id}",
        message_text=message_text,
        files=files,
        targets=[target],
        created_by="single_send",
        queue_now=True,
        tenant_id=tenant_id,
    )

    return {
        "request_id": request_id,
        "created": created,
        "contact_name": contact_row["display_name"],
        "platform": target_platform.value,
        "phone": normalized_phone,
        "view": await outbox.get_request_view(pool, request_id, tenant_id=tenant_id),
    }
