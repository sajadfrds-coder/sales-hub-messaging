"""CLI ورودی عملیاتی.

نمونه‌ها::

    python -m sales_hub_messaging send-worker --channels bale,eitaa
    python -m sales_hub_messaging crm-sync-worker
    python -m sales_hub_messaging api
    python -m sales_hub_messaging probe --channel bale --to 123456 --text "تست"
    python -m sales_hub_messaging probe --channel telegram_bot --to 111 --file doc.pdf
    python -m sales_hub_messaging reconcile --ref SH-1A2B3C4D --to 98912xxxxxxx
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import sys
from datetime import UTC, datetime
from pathlib import Path

from sales_hub_messaging import security
from sales_hub_messaging.config import Settings


def _setup_logging(verbose: bool) -> None:
    logging.basicConfig(
        level=logging.DEBUG if verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s :: %(message)s",
    )


async def _cmd_send_worker(args: argparse.Namespace) -> None:
    import sales_hub_messaging.db as db_mod
    from sales_hub_messaging.adapters import build_adapters
    from sales_hub_messaging.domain.enums import Channel
    from sales_hub_messaging.sending.worker import SendWorker

    settings = Settings()
    security.init(settings.security.master_key)
    channels = [Channel(c) for c in (args.channels.split(",") if args.channels else [])] or None
    pool = await db_mod.create_pool(settings.database.url)
    adapters = build_adapters(settings)
    if channels is not None:
        adapters = {ch: a for ch, a in adapters.items() if ch in channels}
    if not adapters:
        print("هیچ کانالی با تنظیمات فعلی فعال نیست.", file=sys.stderr)
        sys.exit(2)
    worker = SendWorker(pool, adapters, settings)
    try:
        await worker.run_forever(list(adapters))
    finally:
        await pool.close()


async def _cmd_crm_sync_worker(_args: argparse.Namespace) -> None:
    import sales_hub_messaging.db as db_mod
    from sales_hub_messaging.crm.payamgostar import PayamgostarCrmGateway
    from sales_hub_messaging.crm_sync.worker import CrmSyncWorker

    settings = Settings()
    pool = await db_mod.create_pool(settings.database.url)
    gateway = PayamgostarCrmGateway(settings.crm)
    worker = CrmSyncWorker(pool, gateway, settings)
    try:
        await worker.run_forever()
    finally:
        await pool.close()


async def _cmd_reaper(_args: argparse.Namespace) -> None:
    import sales_hub_messaging.db as db_mod
    from sales_hub_messaging.sending.reaper import sweep

    settings = Settings()
    pool = await db_mod.create_pool(settings.database.url)
    try:
        while True:
            result = await sweep(pool, settings.worker.sending_lease_s)
            if result["unknown"] or result["cancelled"]:
                print(json.dumps(result, ensure_ascii=False))
            await asyncio.sleep(30)
    except KeyboardInterrupt:
        pass
    finally:
        await pool.close()


def _cmd_api(args: argparse.Namespace) -> None:
    """اجرای API داخلی — تابع sync است؛ ``uvicorn.run`` خودش event loop می‌سازد.

    ⚠️ این تابع نباید داخل ``asyncio.run`` اجرا شود (باگ تاریخی این پروژه):
    ``uvicorn.run`` یک event loop جدید می‌سازد و اجرای آن داخل loopِ در حال
    اجرا با ``RuntimeError: This event loop is already running`` شکست می‌خورد.
    """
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
    """ارسال مستقیم به یک مقصد تستی — ابزار اصلی گام‌های POC."""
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
    """بررسی اینکه پیام حاوی کد پیگیری در چت مقصد ثبت شده است (MTProto)."""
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
    p.set_defaults(func=_cmd_send_worker)

    p = sub.add_parser("crm-sync-worker", help="اجرای worker همگام‌سازی CRM")
    p.set_defaults(func=_cmd_crm_sync_worker)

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

    return parser


def main(argv: list[str] | None = None) -> None:
    parser = build_parser()
    args = parser.parse_args(argv)
    _setup_logging(args.verbose)
    # دستورهای sync (مثل ``api`` که خودش uvicorn.run و در نتیجه event loop
    # می‌سازد) مستقیم اجرا می‌شوند؛ فقط coroutineها با asyncio.run.
    if asyncio.iscoroutinefunction(args.func):
        asyncio.run(args.func(args))
    else:
        args.func(args)


if __name__ == "__main__":
    main()
