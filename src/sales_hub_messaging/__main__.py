"""CLI ورودی عملیاتی.

نمونه‌ها::

    python -m sales_hub_messaging send-worker --channels bale,eitaa
    python -m sales_hub_messaging crm-sync-worker
    python -m sales_hub_messaging api
    python -m sales_hub_messaging probe --channel bale --to 123456 --text "تست"
    python -m sales_hub_messaging probe --channel telegram_bot --to 111 --file doc.pdf
    python -m sales_hub_messaging reconcile --ref SH-1A2B3C4D --to 98912xxxxxxx
    python -m sales_hub_messaging campaign --message "کاتالوگ جدید" --file catalog.pdf \
        --mode auto --auto-consent --dry-run
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import logging
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from sales_hub_messaging import security
from sales_hub_messaging.config import Settings

logger = logging.getLogger(__name__)


def _setup_logging(verbose: bool) -> None:
    # ⭐ دور ۱۲: لاگ ساخت‌یافته — SHM_LOG_JSON=1 → تک‌خط JSON (Loki/ELK-friendly)
    # و SHM_LOG_LEVEL سطح را کنترل می‌کند؛ پیش‌فرض همان متن قبلی (بدون ریسک).
    from sales_hub_messaging.logging_json import setup_logging

    setup_logging(verbose)


async def _cmd_send_worker(args: argparse.Namespace) -> None:
    import sales_hub_messaging.db as db_mod
    from sales_hub_messaging.domain.enums import Channel
    from sales_hub_messaging.sending.worker import SendWorker
    from sales_hub_messaging.tenancy.adapters import TenantAdapterRegistry

    settings = Settings()
    security.init(settings.security.master_key)
    pool = await db_mod.create_pool(settings.database)
    # ⭐ رفع کرش: ``--channels "bale,"`` یا رشتهٔ خالی/با‌فاصله قبلاً
    # Channel("") → ValueError می‌داد. اکنون strip + فیلترِ خالی.
    _parts = [s.strip() for s in (args.channels or "").split(",")]
    channels = [Channel(c) for c in _parts if c] or None
    try:
        if args.multi_tenant:
            adapters: Any = TenantAdapterRegistry(pool, settings)
            await SendWorker(pool, adapters, settings).run_forever(
                channels or list(Channel)
            )
        else:
            from sales_hub_messaging.adapters import build_adapters

            static = build_adapters(settings)
            if channels is not None:
                static = {ch: a for ch, a in static.items() if ch in channels}
            if not static:
                print("هیچ کانالی با تنظیمات فعلی فعال نیست.", file=sys.stderr)
                sys.exit(2)
            await SendWorker(pool, static, settings).run_forever(list(static))
    finally:
        await pool.close()


async def _cmd_crm_sync_worker(args: argparse.Namespace) -> None:
    import sales_hub_messaging.db as db_mod
    from sales_hub_messaging.crm.payamgostar import PayamgostarCrmGateway
    from sales_hub_messaging.crm_sync.worker import CrmSyncWorker
    from sales_hub_messaging.tenancy.crm import TenantCrmResolver

    settings = Settings()
    # ⭐ رفع باگ: برخلاف send-worker و campaign، این دستور security.init را
    # فراخوانی نمی‌کرد. در حالت --multi-tenant، TenantCrmResolver.get →
    # store.get_crm_config → security.decrypt(username/password) با _fernet=None
    # ciphertext خام برمی‌گرداند → احراز هویت CRM همهٔ مستأجران شکست می‌خورد.
    security.init(settings.security.master_key)
    pool = await db_mod.create_pool(settings.database)
    gateway = (
        PayamgostarCrmGateway(settings.crm)
        if settings.crm.base_url
        else None
    )
    resolver = TenantCrmResolver(pool, settings) if args.multi_tenant else None
    if gateway is None and resolver is None:
        print(
            "CRM پیکربندی نشده است (SHM_CRM__BASE_URL برای REST خالی است و "
            "--multi-tenant هم فعال نیست).",
            file=sys.stderr,
        )
        sys.exit(2)
    # ⭐ سینک «سابقهٔ بله»: worker ردیف‌های صف crm_activity_sync را به‌صورت
    # BusinessNote در پروندهٔ مشتری پیام‌گستر ثبت می‌کند (REST-first، SOAP
    # پشبان؛ dedup با idempotency_key؛ FR-036: خطای CRM هرگز پیام را دوباره
    # نمی‌فرستد). خاموش‌کردن نوشتن: SHM_CRM__WRITE_BACK_ENABLED=false.
    worker = CrmSyncWorker(pool, gateway, settings, resolver=resolver)
    try:
        await worker.run_forever()
    finally:
        await pool.close()


async def _cmd_migrate(args: argparse.Namespace) -> None:
    """مایگریشن‌ها با جدول tracking — جایگزین حلقهٔ دستی psql (دور ۴)."""
    import sales_hub_messaging.db as db_mod
    from sales_hub_messaging.migrations import apply_migrations

    settings = Settings()
    pool = await db_mod.create_pool(settings.database)
    try:
        summary = await apply_migrations(pool, Path(args.dir).resolve())
        print(json.dumps({"ok": True, **summary}, ensure_ascii=False))
    finally:
        await pool.close()


async def _cmd_crm_backfill(args: argparse.Namespace) -> None:
    """انتقال سوابق (backfill) — تاریخچهٔ بله → صف CRM → پروندهٔ مشتری پیام‌گستر."""
    import sales_hub_messaging.db as db_mod
    from sales_hub_messaging.crm_sync import backfill
    from sales_hub_messaging.sending import outbox

    settings = Settings()
    security.init(settings.security.master_key)  # رمزگشایی handle مخاطبان
    pool = await db_mod.create_pool(settings.database)
    tenant_id = str(args.tenant)
    # --channel فقط داخل خانوادهٔ بله معنا دارد (گاردِ «فقط و فقط بله» در
    # gate_sync_channels اعمال می‌شود)؛ بدون آن، کانال‌های پیکربندی می‌آیند.
    sync_channels = outbox.gate_sync_channels(args.channel or settings.crm.sync_channels)
    try:
        if args.until_drained:
            # ⭐ انتقال کامل تا تخلیه — بچ‌به‌بچ تا وقتی چیزی جدید صف نشود
            # (رفع «هر اجرا فقط ۵۰۰ ردیف می‌برد»).
            summary = await backfill.enqueue_history_until_drained(
                pool,
                tenant_id,
                days=args.days,
                sync_channels=sync_channels,
                batch_limit=args.batch,
            )
            enqueued_outbound = summary["outbound"]
            enqueued_starts = 0 if args.no_starts else summary["starts"]
            drained = summary["drained"]
        else:
            enqueued_outbound = await backfill.enqueue_outbound_history(
                pool,
                tenant_id,
                days=args.days,
                sync_channels=sync_channels,
                batch_limit=args.batch,
            )
            enqueued_starts = (
                await backfill.enqueue_start_history(
                    pool,
                    tenant_id,
                    days=args.days,
                    sync_channels=sync_channels,
                    batch_limit=args.batch,
                )
                if not args.no_starts
                else 0
            )
            drained = None
        print(
            json.dumps(
                {
                    "ok": True,
                    "tenant_id": tenant_id,
                    "days": args.days,
                    "sync_channels": sorted(sync_channels),
                    "enqueued_outbound": enqueued_outbound,
                    "enqueued_starts": enqueued_starts,
                    **({"drained": drained} if drained is not None else {}),
                    "note": "ثبت در پرونده توسط crm-sync-worker انجام می‌شود.",
                },
                ensure_ascii=False,
            )
        )
    finally:
        await pool.close()


async def _cmd_sms_reconcile(args: argparse.Namespace) -> None:
    """Reconcile وضعیت تحویل پیامک — بستن حلقهٔ UNKNOWN با گزارش رسمی SMS.ir."""
    import sales_hub_messaging.db as db_mod
    from sales_hub_messaging.adapters import build_adapters
    from sales_hub_messaging.domain.enums import Channel
    from sales_hub_messaging.sending import outbox, reconcile

    settings = Settings()
    pool = await db_mod.create_pool(settings.database)
    adapters = build_adapters(settings)
    if Channel.SMSIR not in adapters:
        print(
            "آداپتور SMS.ir پیکربندی نشده است (SHM_SMSIR__API_KEY و SHM_SMSIR__LINE_NUMBER).",
            file=sys.stderr,
        )
        sys.exit(2)
    sync_channels = outbox.gate_sync_channels(settings.crm.sync_channels)
    try:
        if args.once:
            summary = await reconcile.reconcile_sms_delivery(
                pool,
                adapters,
                sync_channels=sync_channels,
                horizon_h=args.horizon_h,
                batch_limit=args.batch,
            )
            print(json.dumps(summary, ensure_ascii=False))
        else:
            await reconcile.run_forever(
                pool,
                adapters,
                interval_s=args.interval_s,
                horizon_h=args.horizon_h,
                batch_limit=args.batch,
            )
    except KeyboardInterrupt:
        pass
    finally:
        await adapter_close(adapters, Channel.SMSIR)
        await pool.close()


async def adapter_close(adapters: dict, channel) -> None:
    adapter = adapters.get(channel)
    if adapter is not None:
        # best-effort — بستن نباید خروج CLI را بشکند
        with contextlib.suppress(Exception):
            await adapter.close()


async def _cmd_reaper(_args: argparse.Namespace) -> None:
    import sales_hub_messaging.db as db_mod
    from sales_hub_messaging.sending.reaper import sweep, sweep_crm_sync

    settings = Settings()
    pool = await db_mod.create_pool(settings.database)
    try:
        while True:
            # ⭐ رفع باگ: نسخهٔ قبلی فقط KeyboardInterrupt را می‌گرفت؛ هر خطای
            # گذرا (قطعی DB، connection drop) reaper را برای همیشه می‌کشت و
            # آیتم‌های گیر‌کرده دیگر reap نمی‌شدند. حالا خطا لاگ و ادامه.
            try:
                result = await sweep(
                    pool,
                    settings.worker.sending_lease_s,
                )
                stuck_crm = await sweep_crm_sync(pool, settings.worker.sending_lease_s)
                if stuck_crm:
                    result["crm_stuck"] = stuck_crm
                if result["unknown"] or result["cancelled"] or stuck_crm:
                    print(json.dumps(result, ensure_ascii=False))
            except Exception:
                logger.exception("reaper: یک چرخه ناموفق بود؛ ادامه می‌دهیم")
            await asyncio.sleep(30)
    except KeyboardInterrupt:
        pass
    finally:
        await pool.close()


async def _cmd_campaign(args: argparse.Namespace) -> None:
    import shutil
    import uuid as _uuid

    import sales_hub_messaging.db as db_mod
    from sales_hub_messaging import security as _security
    from sales_hub_messaging.domain.enums import Channel, RoutingMode
    from sales_hub_messaging.sending import campaign, outbox
    from sales_hub_messaging.tenancy.store import SYSTEM_TENANT_ID

    settings = Settings()
    _security.init(settings.security.master_key)
    pool = await db_mod.create_pool(settings.database)
    try:
        root = Path(settings.storage.root)
        files: list[outbox.FileIn] = []
        for raw in args.files or []:
            src_path = Path(raw).expanduser().resolve()
            if not src_path.is_file():
                print(f"فایل یافت نشد: {src_path}", file=sys.stderr)
                sys.exit(2)
            dest_dir = root / "campaign" / datetime.now(UTC).strftime("%Y-%m")
            dest_dir.mkdir(parents=True, exist_ok=True)
            dest = dest_dir / f"{_uuid.uuid4().hex}-{src_path.name}"
            shutil.copy2(src_path, dest)
            files.append(
                outbox.FileIn(
                    document_version_id=f"cli:{_uuid.uuid4().hex}",
                    storage_key=str(dest.relative_to(root)),
                    file_name=src_path.name,
                    size_bytes=dest.stat().st_size,
                )
            )
        spec = campaign.CampaignSpec(
            message_text=args.message or "",
            files=files,
            mode=RoutingMode(args.mode),
            bot_channel=Channel(args.bot_channel),
            sms_channel=Channel(args.sms_channel),
            q=args.q or "",
            limit=args.limit,
            auto_consent=args.auto_consent,
            dry_run=args.dry_run,
            created_by="cli",
        )
        if not files and not spec.message_text:
            print("حداقل یک --file یا --message الزامی است.", file=sys.stderr)
            sys.exit(2)
        idem = args.idempotency_key or f"cli:{_uuid.uuid4().hex}"
        result = await campaign.create_campaign(
            pool,
            tenant_id=args.tenant or SYSTEM_TENANT_ID,
            idempotency_key=idem,
            spec=spec,
        )
        print(json.dumps(result, ensure_ascii=False, default=str))
    finally:
        await pool.close()


def _cmd_api(args: argparse.Namespace) -> None:
    import uvicorn

    from sales_hub_messaging.api.app import build_app

    settings = Settings()
    uvicorn.run(
        build_app(settings),
        host=args.host or settings.api.host,
        port=args.port or settings.api.port,
        log_level="info",
    )


async def _cmd_probe(args: argparse.Namespace) -> None:
    from sales_hub_messaging.adapters import build_adapters
    from sales_hub_messaging.domain.enums import Channel

    settings = Settings()
    adapters = build_adapters(settings)
    try:
        adapter = adapters[Channel(args.channel)]
    except KeyError:
        print(f"کانال {args.channel} فعال/پیکربندی نشده است.", file=sys.stderr)
        sys.exit(2)

    started = datetime.now(UTC)
    try:
        if args.file:
            result = await adapter.send_document(args.to, Path(args.file), args.caption or "")
        else:
            result = await adapter.send_text(args.to, args.text or "تست اتصال Sales Hub")
    except Exception as exc:  # noqa: BLE001
        print(f"FAILED: {type(exc).__name__}: {exc}", file=sys.stderr)
        sys.exit(1)
    elapsed = (datetime.now(UTC) - started).total_seconds()
    print(
        json.dumps(
            {
                "channel": args.channel,
                "external_message_id": result.external_message_id,
                "elapsed_s": round(elapsed, 2),
            },
            ensure_ascii=False,
        )
    )


async def _cmd_reconcile(args: argparse.Namespace) -> None:
    from sales_hub_messaging.adapters.telegram_user import TelegramUserAdapter

    settings = Settings()
    adapter = TelegramUserAdapter(settings.telegram_user)
    await adapter.start()
    try:
        found = await adapter.find_ref_code(args.to, args.ref)
        print(json.dumps({"ref": args.ref, "found": found}, ensure_ascii=False))
    finally:
        await adapter.close()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser("sales-hub-messaging")
    parser.add_argument("-v", "--verbose", action="store_true")
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("send-worker", help="اجرای worker ارسال")
    p.add_argument("--channels", help="مثال: bale,eitaa,telegram_user (پیش‌فرض: همه)")
    p.add_argument(
        "--multi-tenant",
        action="store_true",
        help="فاز R&D: آداپتورها از اتصال‌های هر مستأجر در DB ساخته می‌شوند "
        "(به‌جای تنظیمات سراسری)",
    )
    p.set_defaults(func=_cmd_send_worker)

    p = sub.add_parser("crm-sync-worker", help="اجرای worker همگام‌سازی CRM")
    p.add_argument(
        "--multi-tenant",
        action="store_true",
        help="فاز R&D: هر مستأجر سرور پیام‌گستر خودش را دارد "
        "(tenant_crm_configs)؛ fallback به CRM سراسری برای مستأجر system",
    )
    p.set_defaults(func=_cmd_crm_sync_worker)

    p = sub.add_parser(
        "migrate",
        help="اعمال مایگریشن‌ها با جدول tracking (idempotent — جایگزین psql دستی)",
    )
    p.add_argument(
        "--dir",
        default="migrations",
        help="پوشهٔ مایگریشن‌ها (پیش‌فرض: migrations/ از ریشهٔ مخزن)",
    )
    p.set_defaults(func=_cmd_migrate)
    p = sub.add_parser(
        "crm-backfill",
        help="انتقال سوابق: تاریخچهٔ بله → صف CRM → پروندهٔ مشتری پیام‌گستر",
    )
    p.add_argument("--tenant", required=True, help="شناسهٔ مستأجر (UUID)")
    p.add_argument("--days", type=int, default=30, help="بازهٔ سوابق (پیش‌فرض ۳۰ روز)")
    p.add_argument(
        "--channel",
        default=None,
        help="کانال — فقط داخل خانوادهٔ بله (پیش‌فرض: پیکربندی sync_channels)",
    )
    p.add_argument("--batch", type=int, default=500, help="سقف هر اجرا (پیش‌فرض ۵۰۰)")
    p.add_argument(
        "--no-starts", action="store_true", help="رخدادهای استارت را سابقه نکن"
    )
    p.add_argument(
        "--until-drained",
        action="store_true",
        help="تا تخلیهٔ کامل ادامه بده (بچ‌به‌بچ) — برای انتقال سوابق بزرگ",
    )
    p.set_defaults(func=_cmd_crm_backfill)

    p = sub.add_parser(
        "sms-reconcile",
        help="Reconcile وضعیت تحویل پیامک — UNKNOWNهای SMS.ir با گزارش رسمی قطعی می‌شوند",
    )
    p.add_argument(
        "--once", action="store_true",
        help="یک چرخهٔ واحد (برای cron/systemd) — پیش‌فرض: حلقهٔ daemon",
    )
    p.add_argument(
        "--interval-s", type=float, default=120.0,
        help="فاصلهٔ چرخه‌ها در حالت daemon (پیش‌فرض ۱۲۰ ثانیه)",
    )
    p.add_argument(
        "--horizon-h", type=int, default=48,
        help="افق استعلام: UNKNOWNهای قدیمی‌تر از این دیگر پرسیده نمی‌شوند (پیش‌فرض ۴۸ ساعت)",
    )
    p.add_argument("--batch", type=int, default=100, help="سقف هر چرخه (پیش‌فرض ۱۰۰)")
    p.set_defaults(func=_cmd_sms_reconcile)

    p = sub.add_parser("reaper", help="جاروی صف (worker_lost / consent_revoked)")
    p.set_defaults(func=_cmd_reaper)

    p = sub.add_parser("api", help="اجرای API داخلی")
    p.add_argument("--host", default=None, help="پیش‌فرض از تنظیمات SHM_API__HOST")
    p.add_argument("--port", type=int, default=None, help="پیش‌فرض از تنظیمات SHM_API__PORT")
    p.set_defaults(func=_cmd_api)

    p = sub.add_parser("probe", help="تست مستقیم یک کانال (ابزار POC)")
    p.add_argument("--channel", required=True)
    p.add_argument("--to", required=True, help="chat_id / user_guid / phone مقصد تست")
    p.add_argument("--text", default=None)
    p.add_argument("--file", default=None, help="مسیر PDF تست")
    p.add_argument("--caption", default=None)
    p.set_defaults(func=_cmd_probe)

    p = sub.add_parser("reconcile", help="جست‌وجوی کد پیگیری در چت (تلگرام MTProto)")
    p.add_argument("--ref", required=True, help="کد پیگیری مثل SH-1A2B3C4D")
    p.add_argument("--to", required=True, help="phone یا peer مقصد")
    p.set_defaults(func=_cmd_reconcile)

    p = sub.add_parser(
        "campaign",
        help="کمپین هوشمند: ارسال به مخاطبین CRM با انتخاب خودکار کانال",
    )
    p.add_argument("--message", default="", help="متن پیام (زیرنویس اولین فایل)")
    p.add_argument(
        "--file", action="append", dest="files", help="PDF پیوست (تکرارپذیر)"
    )
    p.add_argument(
        "--mode",
        default="auto",
        choices=["auto", "bot_only", "sms_only"],
        help="auto=باتِ استارت‌شده وگرنه پیامک؛ bot_only=فقط استارت‌کرده‌ها؛ "
        "sms_only=همه با پیامک",
    )
    p.add_argument("--bot-channel", default="bale", help="کانال بات (پیش‌فرض bale)")
    p.add_argument(
        "--sms-channel",
        default="bale_safir",
        help="کانال پیامک (پیش‌فرض bale_safir؛ smsir=پیامک واقعی فقط-متن)",
    )
    p.add_argument("--q", default="", help="فیلتر نام/شماره/کد مشتری در مخاطبین CRM")
    p.add_argument("--limit", type=int, default=2000, help="سقف مخاطبان کمپین")
    p.add_argument(
        "--auto-consent",
        action="store_true",
        help="رضایت مخاطبین سینک‌شدهٔ CRM را GRANTED ثبت کن (تصمیم صریح شما)",
    )
    p.add_argument(
        "--dry-run", action="store_true", help="فقط آمار؛ هیچ ارسال/ثبتی انجام نشود"
    )
    p.add_argument("--tenant", default=None, help="شناسهٔ مستأجر (پیش‌فرض: system)")
    p.add_argument("--idempotency-key", default=None, help="کلید idempotency کمپین")
    p.set_defaults(func=_cmd_campaign)

    return parser


def main(argv: list[str] | None = None) -> None:
    parser = build_parser()
    args = parser.parse_args(argv)
    _setup_logging(args.verbose)
    if asyncio.iscoroutinefunction(args.func):
        _run_async_with_signals(args.func(args))
    else:
        args.func(args)


def _run_async_with_signals(coro: Any) -> None:
    """اجرای coroutine با هندل SIGTERM/SIGINT برای graceful shutdown.

    ⭐ ``asyncio.run`` فقط SIGINT را به KeyboardInterrupt تبدیل می‌کند؛ SIGTERM
    (سیگنالی که ``docker stop`` / k8s می‌فرستند) هندل نمی‌شود و پس از مهلت grace
    به SIGKILL ختم می‌شود — pool بسته نمی‌شود و آیتم‌های SENDING/SYNCING برای
    reaper به‌جا می‌مانند. اینجا هر دو سیگنال، task اصلی را cancel می‌کنند تا
    حلقهٔ run_forever از ``_stopping`` مطلع شود و ``finally: await pool.close()``
    اجرا شود.
    """
    import signal

    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    task = loop.create_task(coro)

    def _cancel(signum: int, _frame: Any) -> None:
        logging.getLogger(__name__).info(
            "سیگنال %s دریافت شد — در حال توقف graceful", signum
        )
        task.cancel()

    for sig in (signal.SIGINT, signal.SIGTERM):
        # ویندوز add_signal_handler را پیاده‌سازی نکرده؛ KeyboardInterrupt کفایت می‌کند.
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, _cancel, sig, None)

    try:
        loop.run_until_complete(task)
    except asyncio.CancelledError:
        logging.getLogger(__name__).info("shutdown کامل شد")
    finally:
        loop.close()


if __name__ == "__main__":
    main()
