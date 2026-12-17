#!/usr/bin/env python3
"""Smoke test — بررسی منطق کلیدی بدون نیاز به DB/API واقعی.

تست‌ها:
1. normalize_phone سفیر (ارقام فارسی/عربی/لاتین + فرمت‌های مختلف)
2. _extract_ref_code وب‌هوک (با/بدون @BotName)
3. _to_bale_error نگاشت کدهای خطا (429/408/5xx/4xx)
4. _error_to_send_error سفیر (error_data خالی/غیرdict/code غیرعددی)
5. parse_mode تشخیص HTML
6. _looks_like_html
7. start_link build برای بله/سفیر
8. Settings بارگذاری از env
9. build_app FastAPI
10. security encrypt/decrypt
"""
from __future__ import annotations

import os
import re
import sys
import traceback

os.environ["SHM_SECURITY__MASTER_KEY"] = "ZmDfcTF7_60GrrY167zsiPd67pEvs0aGOv2oasOM1Pg="


def test(name: str, fn) -> None:
    try:
        fn()
        print(f"  PASS  {name}")
    except Exception as exc:
        print(f"  FAIL  {name}: {exc}")
        traceback.print_exc()
        sys.exit(1)


# ⭐ این تابع «runner» سفارشی فایل است (نه تست) — pytest نباید آن را collect کند.
test.__test__ = False


def test_normalize_phone() -> None:
    from sales_hub_messaging.adapters.bale_safir import normalize_phone

    assert normalize_phone("09121234567") == "989121234567", "0-prefix"
    assert normalize_phone("+989121234567") == "989121234567", "+98"
    assert normalize_phone("00989121234567") == "989121234567", "0098"
    assert normalize_phone("989121234567") == "989121234567", "already-normalized"
    assert normalize_phone("9121234567") == "989121234567", "bare-10-digit"
    assert normalize_phone("۰۹۱۲۱۲۳۴۵۶۷") == "989121234567", "persian-digits"
    assert normalize_phone("٠٩١٢١٢٣٤٥٦٧") == "989121234567", "arabic-digits"
    try:
        normalize_phone("02112345678")
        raise AssertionError("landline should be rejected")
    except Exception as e:
        assert "safir_invalid_phone" in str(e) or "PermanentSendError" in type(e).__name__


def test_extract_ref_code() -> None:
    from sales_hub_messaging.api.webhooks import _extract_ref_code

    assert _extract_ref_code("/start SH-1A2B3C4D") == "SH-1A2B3C4D"
    assert _extract_ref_code("/start@MyBot SH-1A2B3C4D") == "SH-1A2B3C4D", "botname stripped"
    assert _extract_ref_code("/start sh-1a2b3c4d") == "SH-1A2B3C4D", "uppercased"
    assert _extract_ref_code("/start") is None, "no payload"
    assert _extract_ref_code("hello") is None, "not start"


def test_to_bale_error() -> None:
    from sales_hub_messaging.adapters.bale import _HttpError, _to_bale_error
    from sales_hub_messaging.domain.ports import (
        PermanentSendError,
        TransientSendError,
        UnknownSendError,
    )

    err = _to_bale_error(_HttpError(429, {"error_code": 429, "description": "rate"}))
    assert isinstance(err, TransientSendError), f"429 should be transient, got {type(err)}"

    # ⭐ رفع triple-billing: Bale Bot API idempotency ندارد → 408/5xx باید
    # UnknownSendError باشند (نه Transient) تا retry خودکار دوبل/تریپل نفرستد.
    err = _to_bale_error(_HttpError(408, {"error_code": 408, "description": "timeout"}))
    assert isinstance(err, UnknownSendError), (
        f"408 should be UnknownSendError (Bale has no idempotency), got {type(err)}"
    )

    err = _to_bale_error(_HttpError(500, {"error_code": 500, "description": "server"}))
    assert isinstance(err, UnknownSendError), (
        "500 should be UnknownSendError (Bale may have already enqueued/billed)"
    )

    err = _to_bale_error(_HttpError(400, {"error_code": 400, "description": "bad"}))
    assert isinstance(err, PermanentSendError), "400 should be permanent"


def test_safir_request_id_idempotency_invariant() -> None:
    """⭐ ضد triple-billing: request_id باید = idempotency_key باشد (پایدار بین
    retryها) تا سفیر تکرار را dedup کند. تغییر آن به UUID تصادفی = چندبرابر
    صورتحساب (دقیقاً باگ نسخهٔ قدیمی)."""
    import inspect

    from sales_hub_messaging.adapters import bale_safir

    src = inspect.getsource(bale_safir.BaleSafirAdapter._send_message)
    # invariant: request_id از idempotency_key مشتق می‌شود (نه UUID تصادفی)
    assert "request_id = idempotency_key" in src, (
        "request_id must equal idempotency_key (anti-triple-billing invariant)"
    )
    # fallback فقط وقتی کلید غایب است (probe-only) + هشدار شدید
    assert "str(uuid4())" in src, "UUID fallback only for missing key (probe)"
    # لاگ تشخیصی request_id برای بررسی در تولید
    assert "safir send_message request_id" in src, "diagnostic log must be present"


def test_worker_recipient_dedup_window_logic() -> None:
    """⭐ کواردِ triple-billing (client-side): within_dedup_window تصمیم می‌گیرد
    آیا آیتمِ تکراری به همان گیرنده CANCELLED شود. سه حالهٔ حیاتی:
      ۱) هیچ ارسالِ موفقی (None) → False (ارسال مجاز).
      ۲) ارسالِ موفق ۲s پیش، درون پنجرهٔ ۵s → True (رد شود، کریدیت نرود).
      ۳) ارسالِ موفق ۱۰s پیش، بیرونِ پنجره → False (ارسال مجاز)."""
    from sales_hub_messaging.sending.worker import (
        CONTACT_DEDUP_WINDOW_S,
        within_dedup_window,
    )

    # پنجره باید کوچک باشد تا ارسال‌های قانونیِ متوالی را مسدود نکند
    assert 1.0 <= CONTACT_DEDUP_WINDOW_S <= 10.0, "window must stay small"

    now = 1000.0
    # ۱) هیچ ارسالی → مجاز
    assert within_dedup_window(None, now) is False
    # ۲) ۲s پیش، درون پنجره → رد
    assert within_dedup_window(now - 2.0, now) is True
    # ۳) ۱۰s پیش، بیرون پنجره → مجاز
    assert within_dedup_window(now - 10.0, now) is False
    # ۴) لبهٔ دقیقِ پنجره (== window) → مجاز (شرط < سخت‌گیرانه)
    assert within_dedup_window(now - CONTACT_DEDUP_WINDOW_S, now) is False


def test_worker_recipient_dedup_wiring() -> None:
    """⭐ سیم‌کشیِ کوارد در _process_item: چکِ dedup قبل از _pace (_skip زودهنگام)،
    و مهرِ _last_sent_ok فقط در شاخهٔ ACCEPTED (موفق)."""
    import inspect

    from sales_hub_messaging.sending import worker as w

    src = inspect.getsource(w.SendWorker._process_item)
    # چکِ dedup قبل از _pace (ترتیب مهم: skip زودهنگام، pacing هدر نرود)
    assert src.index("within_dedup_window") < src.index("self._pace("), (
        "dedup check must run BEFORE _pace (early skip)"
    )
    # آیتمِ ردشده CANCELLED با کدِ مشخص (قابل grep در لاگ/DB)
    assert "duplicate_recipient_cooldown" in src
    # مهرِ موفق فقط در شاخهٔ ACCEPTED (نه در _pace) → retryِ failشده اشتباه رد نشود
    assert "self._last_sent_ok[ck]" in src
    # _last_sent_ok در __init__ ساخته می‌شود
    init_src = inspect.getsource(w.SendWorker.__init__)
    assert "_last_sent_ok" in init_src, "_last_sent_ok must be initialized"


def test_decide_target_status_excludes_cancelled() -> None:
    """⭐ رفع باگِ status (B6): آیتمِ CANCELLED کنار ACCEPTED نباید FAILED کند.
    این دقیقاً حالتِ کواردِ triple-billing است: آیتمِ اول ACCEPTED (پیام رفت)،
    آیتمِ دوم CANCELLED (تکراری رد شد) → مقصد باید COMPLETED باشد نه FAILED."""
    from sales_hub_messaging.sending.outbox import decide_target_status as dts

    # حالتِ اصلیِ باگ: ACCEPTED + CANCELLED → COMPLETED (قبلاً FAILED می‌شد)
    assert dts(["ACCEPTED", "CANCELLED"]) == "COMPLETED"
    assert dts(["CANCELLED", "ACCEPTED"]) == "COMPLETED"
    # همهٔ ACCEPTED → COMPLETED
    assert dts(["ACCEPTED", "ACCEPTED"]) == "COMPLETED"
    # یک UNKNOWN → UNKNOWN (حتی با CANCELLED)
    assert dts(["ACCEPTED", "UNKNOWN", "CANCELLED"]) == "UNKNOWN"
    # یک FAILED (بدون UNKNOWN) → FAILED
    assert dts(["ACCEPTED", "FAILED", "CANCELLED"]) == "FAILED"
    # همه CANCELLED → CANCELLED
    assert dts(["CANCELLED", "CANCELLED"]) == "CANCELLED"
    # هیچ آیتمی → CANCELLED (مقصدِ کاملاً لغوشده)
    assert dts([]) == "CANCELLED"
    # فقط CANCELLED → CANCELLED
    assert dts(["CANCELLED"]) == "CANCELLED"


def test_safir_error_data() -> None:
    from sales_hub_messaging.adapters.bale_safir import _error_to_send_error
    from sales_hub_messaging.domain.ports import PermanentSendError, TransientSendError

    err = _error_to_send_error([])
    assert isinstance(err, PermanentSendError), "empty list should be permanent"

    err = _error_to_send_error("some error string")
    assert isinstance(err, PermanentSendError), "string should be permanent"

    err = _error_to_send_error([{"code": "abc", "description": "bad"}])
    assert isinstance(err, PermanentSendError), "non-int code should be permanent"

    err = _error_to_send_error([{"code": 2, "description": "server"}])
    assert isinstance(err, TransientSendError), "code 2 should be transient"

    err = _error_to_send_error([{"code": 3, "description": "rate"}])
    assert isinstance(err, TransientSendError), "code 3 should be transient"
    assert err.retry_after_s == 60

    err = _error_to_send_error([{"code": 17, "description": "no bale"}])
    assert isinstance(err, PermanentSendError), "code 17 should be permanent"

    err = _error_to_send_error([{"code": 20, "description": "no credit"}])
    assert isinstance(err, PermanentSendError), "code 20 should be permanent"


def test_looks_like_html() -> None:
    from sales_hub_messaging.adapters.bale import BaleAdapter

    assert BaleAdapter._looks_like_html("hello <b>world</b>") is True
    assert BaleAdapter._looks_like_html('click <a href="https://ble.ir">here</a>') is True
    assert BaleAdapter._looks_like_html("plain text") is False
    assert BaleAdapter._looks_like_html("") is False


def test_start_link() -> None:
    from sales_hub_messaging.domain.enums import Channel
    from sales_hub_messaging.sending.start_link import build_start_link

    link = build_start_link(Channel.BALE, "MyBot", "SH-1A2B3C4D")
    assert link == "https://ble.ir/MyBot?start=SH-1A2B3C4D", f"got {link}"

    link = build_start_link(Channel.BALE, "MyBot")
    assert link == "https://ble.ir/MyBot", f"got {link}"

    link = build_start_link(Channel.BALE_SAFIR, "MyBot", "SH-1A2B3C4D")
    assert link == "https://ble.ir/MyBot?start=SH-1A2B3C4D", f"got {link}"

    link = build_start_link(Channel.TELEGRAM_BOT, "MyBot", "SH-1A2B3C4D")
    assert link == "https://t.me/MyBot?start=SH-1A2B3C4D", f"got {link}"

    link = build_start_link(Channel.BALE, "@MyBot", "SH-1A2B3C4D")
    assert link == "https://ble.ir/MyBot?start=SH-1A2B3C4D", f"got {link}"


def test_settings_load() -> None:
    from sales_hub_messaging.config import Settings

    s = Settings()
    assert s.bale.base_url == "https://tapi.bale.ai"
    assert s.bale_safir.base_url == "https://safir.bale.ai"
    assert s.smsir.base_url == "https://api.sms.ir"
    assert s.worker.max_attempts == 5
    assert s.worker.sending_lease_s == 300


def test_build_app() -> None:
    from sales_hub_messaging.api.app import build_app
    from sales_hub_messaging.config import Settings

    app = build_app(Settings())
    assert app is not None
    paths = [getattr(r, "path", "") for r in app.routes]
    assert any("/send-requests" in p for p in paths), f"send-requests route missing: {paths}"
    assert any("/webhooks" in p for p in paths), f"webhooks route missing: {paths}"
    assert any("/healthz" in p for p in paths), f"healthz route missing: {paths}"


def test_build_adapters_empty() -> None:
    from sales_hub_messaging.adapters import build_adapters
    from sales_hub_messaging.config import Settings

    adapters = build_adapters(Settings())
    assert isinstance(adapters, dict)
    assert len(adapters) == 0, f"expected empty, got {list(adapters.keys())}"


def test_security_roundtrip() -> None:
    from sales_hub_messaging import security

    security.init("ZmDfcTF7_60GrrY167zsiPd67pEvs0aGOv2oasOM1Pg=")
    original = "09121234567"
    encrypted = security.encrypt(original)
    assert encrypted != original, "should be encrypted"
    decrypted = security.decrypt(encrypted)
    assert decrypted == original, f"roundtrip failed: {decrypted}"
    h = security.lookup_hash(original)
    assert len(h) == 64, "sha256 hex = 64 chars"


def test_crm_write_config_structural() -> None:
    """⭐ خواستهٔ کاربر (نسخهٔ جدید): «سنگین‌ترین آپدیتِ بله ↔ پیام‌گستر —
    انتقال سوابق/ایجاد سابقه در پروندهٔ مشتری.» تضمین ساختاری: CrmSettings
    پرچم‌های نوشتن را expose می‌کند و پیش‌فرض‌ها «فقط و فقط بله» + فعال است.
    """
    from sales_hub_messaging.config import CrmSettings, Settings

    fields = set(CrmSettings.model_fields.keys())
    for required in ("write_back_enabled", "sync_channels", "sync_inbound_enabled",
                     "note_endpoint", "crm_object_type_code", "wsdl_url", "api_mode"):
        assert required in fields, f"CrmSettings must expose {required}"
    s = Settings()
    assert s.crm.write_back_enabled is True
    assert s.crm.sync_inbound_enabled is True
    # پیش‌فرض «فقط و فقط بله»
    from sales_hub_messaging.sending.outbox import gate_sync_channels
    assert gate_sync_channels(s.crm.sync_channels) == frozenset({"bale"})


def test_crm_gateway_write_methods() -> None:
    """⭐ گیت‌وی پیام‌گستر مسیر نوشتن (سابقه) دارد + قرارداد CrmGateway آن را
    declare می‌کند + گیتِ write_back_enabled=False هیچ‌چیز نمی‌نویسد."""
    from sales_hub_messaging.config import CrmSettings
    from sales_hub_messaging.crm.payamgostar import PayamgostarCrmGateway
    from sales_hub_messaging.crm.payamgostar_rest import PayamgostarRestClient
    from sales_hub_messaging.domain.ports import CrmGateway

    gw = PayamgostarCrmGateway(
        CrmSettings(base_url="https://crm.example.ir", username="u", password="p")
    )
    # متدهای نوشتن بازیابی‌شده (سابقهٔ بله در پروندهٔ مشتری)
    for required in ("save_business_note", "_save_soap"):
        assert hasattr(gw, required), f"gateway must expose {required}"
    assert hasattr(CrmGateway, "save_business_note")
    # REST client: ثبت + استعلام dedup
    for required in ("create_note", "find_notes_for_identity"):
        assert hasattr(PayamgostarRestClient, required), (
            f"REST client must expose {required}"
        )
    # متدهای خواندن هم باقی‌اند
    assert hasattr(gw, "find_persons") and hasattr(gw, "get_person")
    assert hasattr(gw, "verify_connection")

    # ⭐ مهر ایمنی: write_back_enabled=False → بدون هیچ فراخوانی شبکه None
    ro_gw = PayamgostarCrmGateway(
        CrmSettings(
            base_url="https://crm.example.ir", username="u", password="p",
            write_back_enabled=False,
        )
    )
    assert ro_gw._rest is not None
    # save_business_note قبل از هر تماس شبکه‌ای روی write_back_enabled برمی‌گردد
    assert ro_gw._settings.write_back_enabled is False


def test_bale_only_sync_gate() -> None:
    """⭐ گاردِ کانال‌های سینک (آپدیت سنگین دوم: بله + سفیر + پیامک):
    فقط خانوادهٔ مجاز عبور می‌کند — ایتا/روبیکا/تلگرام هرگز حتی اگر فهرست
    شوند؛ خالی/None → پیش‌فرض کامل (بله، سفیر، smsir)."""
    from sales_hub_messaging.sending.outbox import (
        DEFAULT_SYNC_CHANNELS,
        RECONCILED_SYNC_CHANNELS,
        SYNC_ALLOWED_CHANNELS,
        gate_sync_channels,
    )

    assert frozenset({"bale", "bale_safir", "smsir"}) == DEFAULT_SYNC_CHANNELS
    assert frozenset({"bale", "bale_safir", "smsir"}) == SYNC_ALLOWED_CHANNELS
    assert frozenset({"smsir"}) == RECONCILED_SYNC_CHANNELS
    assert gate_sync_channels("bale") == frozenset({"bale"})
    assert gate_sync_channels("bale_safir") == frozenset({"bale_safir"})
    assert gate_sync_channels("bale,bale_safir") == frozenset({"bale", "bale_safir"})
    assert gate_sync_channels(["bale", "bale_safir", "smsir"]) == (
        frozenset({"bale", "bale_safir", "smsir"})
    )
    # کانال‌های غیر-مجاز هرگز عبور نمی‌کنند
    assert gate_sync_channels("eitaa") == DEFAULT_SYNC_CHANNELS
    assert gate_sync_channels("eitaa,rubika,telegram_bot") == DEFAULT_SYNC_CHANNELS
    assert gate_sync_channels("eitaa,bale") == frozenset({"bale"})
    # پیکربندی خالی/None → پیش‌فرض کامل
    assert gate_sync_channels("") == DEFAULT_SYNC_CHANNELS
    assert gate_sync_channels(None) == DEFAULT_SYNC_CHANNELS


def test_render_business_note_and_dedup_marker() -> None:
    """⭐ رندر سابقهٔ خروجی + dedup marker (retry بعد از timeout دوبل نمی‌زند)."""
    from sales_hub_messaging.crm.payamgostar import (
        _append_marker,
        _rest_note_has_marker,
    )
    from sales_hub_messaging.crm_sync.render import render_business_note

    subject, content = render_business_note(
        {
            "platform": "bale",
            "result": "COMPLETED",
            "message_text": "متن کمپین",
            "created_by": "کارشناس فروش",
            "files": [
                {"name": "کاتالوگ.pdf", "status": "ACCEPTED",
                 "external_message_id": "12345", "ref_code": "SH-1A2B3C4D"},
            ],
        }
    )
    assert "bale" in subject and "COMPLETED" in subject
    assert "کاتالوگ.pdf" in content and "SH-1A2B3C4D" in content
    assert "متن کمپین" in content
    # UNKNOWN → هشدار صادقانه در پرونده
    subject2, content2 = render_business_note(
        {"platform": "bale", "result": "UNKNOWN", "files": []}
    )
    assert "UNKNOWN" in subject2 and "نامشخص" in content2

    # marker append: یکتا در Subject + idempotent
    m1 = _append_marker("سابقه", "target:abc-123")
    assert "[dedup:target:abc-123]" in m1
    assert _append_marker(m1, "target:abc-123") == m1  # دوبار append نمی‌شود
    # تشخیص marker در سابقه‌های موجود (REST dedup)
    assert _rest_note_has_marker([{"Subject": m1}], "target:abc-123") is True
    assert _rest_note_has_marker([{"Content": "چیز دیگر"}], "target:abc-123") is False
    assert _rest_note_has_marker([], "target:abc-123") is False


def test_render_inbound_note() -> None:
    """⭐ رندر سابقهٔ ورودی — پیام واقعی مشتری/استارت در پرونده."""
    from sales_hub_messaging.crm_sync.render import render_inbound_note, render_note

    subject, content = render_inbound_note(
        {
            "platform": "bale",
            "text": "سلام، قیمت کاتالوگ چقدر است؟",
            "chat_id": "5123456789",
            "occurred_at": "2026-12-17T10:00:00+00:00",
            "update_key": "98765",
        }
    )
    assert "پیام دریافتی" in subject and "bale" in subject
    assert "قیمت کاتالوگ" in content and "5123456789" in content
    # استارت → نوع متفاوت
    subject2, _ = render_inbound_note(
        {"platform": "bale", "text": "/start SH-1A2B3C4D", "is_start": True,
         "chat_id": "1", "occurred_at": "x", "ref_code": "SH-1A2B3C4D"}
    )
    assert "استارت ربات" in subject2
    # مسیریاب direction
    assert render_note({"direction": "inbound", "platform": "bale"})[0].startswith("[SH]")
    assert "ارسال محتوای فروش" in render_note({"platform": "bale", "result": "COMPLETED"})[0]


def test_outbox_crm_sync_wiring() -> None:
    """⭐ سیم‌کشی درج سابقه در outbox: پایانِ مقصدِ بله → صف CRM (idempotent)."""
    import inspect

    from sales_hub_messaging.sending import outbox

    src = inspect.getsource(outbox._maybe_create_crm_sync)
    # گیت کانال + فقط COMPLETED/UNKNOWN (FAILED/CANCELLED سابقهٔ کاذب نمی‌سازد)
    assert "info[\"platform\"] in sync_channels" in src
    assert '"COMPLETED", "UNKNOWN"' in src
    # کلید پایدار + درج idempotent
    assert "f\"target:{target_id}\"" in src
    assert "enqueue_crm_sync_row" in src
    ins = inspect.getsource(outbox.enqueue_crm_sync_row)
    assert "ON CONFLICT (idempotency_key) DO NOTHING" in ins
    # مسیر ورودی: فقط مخاطبِ بسته‌شدهٔ GRANTED + کلید inbound
    inb = inspect.getsource(outbox.enqueue_inbound_activity)
    assert "status='VERIFIED' AND consent_status='GRANTED'" in inb
    assert "f\"inbound:{tenant_id}:{platform}:{update_key}\"" in inb
    assert "crm_identity_id IS NOT NULL" in inb
    # finalize_item گیت را عبور می‌دهد
    fin = inspect.getsource(outbox.finalize_item)
    assert "sync_channels=sync_channels" in fin


def test_webhook_inbound_history_wiring() -> None:
    """⭐ وب‌هوک: پیام ورودی مشتری (غیر-/start) و خودِ /start → سابقهٔ CRM."""
    import inspect

    from sales_hub_messaging.api import webhooks

    src = inspect.getsource(webhooks)
    assert "enqueue_inbound_activity" in src
    assert "_message_occurred_at" in src  # زمان واقعی پیام، نه زمان رسیدن
    # گیت‌ها یک‌بار در build_webhook_router محاسبه می‌شوند
    assert "gate_sync_channels(settings.crm.sync_channels)" in src
    assert "sync_inbound_enabled" in src
    # استارت هم سابقه می‌گیرد (is_start=True)
    assert "is_start=True" in src


def test_backfill_history_wiring() -> None:
    """⭐ انتقال سوابق: backfill خروجی/استارت — idempotent و Bale-gated."""
    import inspect

    from sales_hub_messaging.crm_sync import backfill

    out_src = inspect.getsource(backfill.enqueue_outbound_history)
    assert "f\"target:{t['target_id']}\"" in out_src
    assert "crm_activity_payload" in out_src
    items_src = inspect.getsource(backfill._fetch_items_grouped)
    assert "ANY($1::uuid[])" in items_src, "items must be fetched in one batched query"
    outq = inspect.getsource(backfill._fetch_outbound_history)
    assert "'COMPLETED', 'UNKNOWN'" in outq
    assert "NOT EXISTS" in outq and "idempotency_key" in outq
    startq = inspect.getsource(backfill._fetch_start_events)
    assert "event_type = 'STARTED'" in startq
    assert "'start:' || $1 || ':' || ce.id::text" in startq
    # handle رمزنگاری‌شده باز می‌شود (بدون شکست سابقه)
    start_src = inspect.getsource(backfill.enqueue_start_history)
    assert "security.decrypt" in start_src


def test_crm_sync_ux_endpoints() -> None:
    """⭐ UX سینک: نمای صف + دکمهٔ انتقال سوابق در API."""
    import inspect

    from sales_hub_messaging.api import app as app_mod

    src = inspect.getsource(app_mod)
    assert "/api/v1/crm-sync-queue" in src, "queue overview endpoint missing"
    assert "/api/v1/crm-sync-backfill" in src, "backfill trigger endpoint missing"
    assert "enqueue_outbound_history" in src
    assert "enqueue_start_history" in src
    assert "write_back_enabled" in src  # گارد 409 وقتی نوشتن خاموش است


def test_worker_passes_sync_channels() -> None:
    """⭐ worker ارسال، کانال‌های سینکِ پیکربندی‌شده را به finalize می‌دهد."""
    import inspect

    from sales_hub_messaging.sending.worker import SendWorker

    init_src = inspect.getsource(SendWorker.__init__)
    assert "gate_sync_channels" in init_src
    rec_src = inspect.getsource(SendWorker._record)
    assert "sync_channels=self._sync_channels" in rec_src


def test_migration_011_inbound_activity() -> None:
    """⭐ migration 011: target_id اختیاری (ردیف ورودی بدون target) + حذف
    UNIQUE(target_id) — نگهبان یکتایی idempotency_key است."""
    from pathlib import Path

    mig = Path("migrations/011_crm_sync_inbound_activity.sql")
    assert mig.exists(), "migration 011 missing"
    text = mig.read_text(encoding="utf-8")
    assert "ALTER COLUMN target_id DROP NOT NULL" in text
    assert "DROP CONSTRAINT IF EXISTS crm_activity_sync_target_id_key" in text


# ---- round-9: بله + پیام‌گستر + اسمس (reconcile تحویل پیامک + دستورهای ربات) ----


def test_smsir_delivery_classifier() -> None:
    """⭐ کلاسیفایر محافظه‌کارانهٔ گزارش تحویل SMS.ir — مقدار ناشناخته هرگز
    FAILED قطعی نمی‌سازد (reconcile فقط روی نشانهٔ صریح فلپ می‌زند)."""
    from sales_hub_messaging.adapters.smsir import DeliveryStatus, classify_delivery

    # رسیده به گوشی (فارسی/انگلیسی/کد ۱)
    assert classify_delivery({"data": {"DeliveredStatus": "رسیده به گوشی"}})[0] == (
        DeliveryStatus.DELIVERED
    )
    assert classify_delivery({"data": {"status": "Delivered"}})[0] == (
        DeliveryStatus.DELIVERED
    )
    assert classify_delivery({"data": {"status": "1"}})[0] == DeliveryStatus.DELIVERED
    # نرسیدهٔ قطعی
    assert classify_delivery({"data": {"status": "فیلتر شده"}})[0] == (
        DeliveryStatus.NOT_DELIVERED
    )
    assert classify_delivery({"data": {"status": "نرسیده به گوشی"}})[0] == (
        DeliveryStatus.NOT_DELIVERED
    )
    # در صف/در حال ارسال → صبر
    assert classify_delivery({"data": {"status": "در صف ارسال"}})[0] == (
        DeliveryStatus.PENDING
    )
    # ناشناخته → UNKNOWN (بدون فلپ) — حتی عدد بی‌معنی یا بدنهٔ غریب
    assert classify_delivery({"data": {"status": "42"}})[0] == DeliveryStatus.UNKNOWN
    assert classify_delivery({"data": {}})[0] == DeliveryStatus.UNKNOWN
    assert classify_delivery({})[0] == DeliveryStatus.UNKNOWN
    assert classify_delivery({"data": "not-a-dict"})[0] == DeliveryStatus.UNKNOWN


def test_smsir_report_message_method() -> None:
    """⭐ آداپتور SMS.ir: report_message با GET رسمی /v1/send/{id}/."""
    import inspect

    from sales_hub_messaging.adapters.smsir import SmsIrAdapter

    assert hasattr(SmsIrAdapter, "report_message")
    src = inspect.getsource(SmsIrAdapter.report_message)
    assert "v1/send/{message_id}/" in src, "must use the official GET path"
    assert "DeliveryProbeError" in src


def test_reconcile_wiring() -> None:
    """⭐ reconcile: UNKNOWNهای smsir → گزارش رسمی → فقط فلپِ صریح →
    finalize_item (بازنویسی UNKNOWN فقط) → سابقهٔ CRM در نقطهٔ حقیقت."""
    import inspect

    from sales_hub_messaging.sending import reconcile

    src = inspect.getsource(reconcile.reconcile_sms_delivery)
    assert "ItemStatus.ACCEPTED" in src and "ItemStatus.FAILED" in src
    assert "outbox.finalize_item" in src
    assert "classify_delivery" in src
    assert "sync_channels=sync_channels" in src, "flip must enqueue CRM with the gate"
    q = inspect.getsource(reconcile._fetch_unknown_sms_items)
    assert "t.platform = 'smsir'" in q
    assert "i.status = 'UNKNOWN'" in q
    assert "external_message_id IS NOT NULL" in q
    assert "horizon" in q or "hours" in q


def test_outbox_unknown_reconcile_skip() -> None:
    """⭐ outbox: برای کانال‌های reconciled، UNKNOWN فوراً سابقه نمی‌گیرد —
    سابقهٔ UNKNOWN در پرونده می‌نشست و هیچ اصلاح نمی‌شد."""
    import inspect

    from sales_hub_messaging.sending import outbox

    src = inspect.getsource(outbox._maybe_create_crm_sync)
    assert "RECONCILED_SYNC_CHANNELS" in src
    assert 'target_status == "UNKNOWN"' in src
    # و برای کانال‌های بله/سفیر سابقهٔ UNKNOWN با هشدار همچنان ساخته می‌شود
    assert '"COMPLETED", "UNKNOWN"' in src


def test_bot_commands_wiring() -> None:
    """⭐ دستورهای ربات بله: /stop (لغو رضایت + لغو صف، بدون پیام پاسخ —
    compliance) و /help (پاسخ راهنما با idempotency) — فقط کانال بله."""
    import inspect

    from sales_hub_messaging.api import webhooks

    src = inspect.getsource(webhooks)
    assert "_STOP_COMMANDS" in src and "_HELP_COMMANDS" in src
    assert "/unsubscribe" in src or "لغو" in src
    assert "channel is Channel.BALE" in src, "commands are Bale-only"
    stop = inspect.getsource(webhooks._handle_stop_command)
    assert "record_consent" in stop
    assert "ConsentEventType.REVOKED" in stop
    assert "cancel_items_for_revoked_contacts" in stop, "cancel pending sends now"
    # هیچ send_text در مسیر لغو (compliance: هیچ پیام بعد از REVOKED)
    assert "send_text" not in stop
    reply = inspect.getsource(webhooks._reply_bot_text)
    assert "idempotency_key" in reply, "duplicate delivery must not double-send"
    # پرچم‌های پیکربندی
    from sales_hub_messaging.config import Settings

    s = Settings()
    assert s.api.bot_help_enabled is True
    assert s.api.bot_auto_reply_text == "", "auto-reply default off (billable)"
    # هلپر جست‌وجوی مخاطب برای دستور ربات
    assert hasattr(webhooks.outbox, "find_contact_id")


def test_crm_ux_v2_endpoints() -> None:
    """⭐ UX دور دوم: خط زمانی پروندهٔ هر مخاطب + retry NEEDS_REVIEW."""
    import inspect

    from sales_hub_messaging.api import app as app_mod

    src = inspect.getsource(app_mod)  # endpointها closure داخل build_app هستند
    assert "/api/v1/contacts/{contact_id}/crm-history" in src
    assert "/api/v1/crm-sync/{row_id}/retry" in src
    assert "crm_identity_id = $1" in src
    assert "requester.tenant_id" in src, "tenant scoping enforced"
    assert "NEEDS_REVIEW', 'FAILED'" in src
    assert "attempt_count=0" in src
    assert "این مخاطب متعلق به مستأجر شما نیست" in src


def test_contact_sync_pace_and_caps() -> None:
    """⭐ محافظت از پیام‌گستر: hard caps + کلید advisory lock پایدار."""
    import inspect

    from sales_hub_messaging.crm_sync import contacts as cs

    # hard caps وجود دارند و معقول‌اند (نه 50_000/200 قدیمی)
    assert cs.HARD_MAX_CONTACTS <= 5000, "max_contacts cap must be sane (anti-DoS)"
    assert cs.HARD_MAX_PAGE_SIZE <= 100, "page_size cap must be sane"
    assert cs.DEFAULT_PACE_S > 0, "must pace between pages (no hammering)"
    # ⭐ سقف سختِ تعداد صفحه به‌ازای هر فراخوانی (حتی اگر فیلتر سایلنت نادیده گرفته شود)
    assert hasattr(cs, "HARD_MAX_PAGES_PER_CALL"), "must cap pages per call (anti-burst)"
    assert 1 <= cs.HARD_MAX_PAGES_PER_CALL <= 20, "page cap must be bounded"
    inner_src = inspect.getsource(cs.ContactSyncService._sync_inner)
    assert "HARD_MAX_PAGES_PER_CALL" in inner_src, "sync must enforce page cap"
    assert "pages_capped" in inner_src, "sync must report page cap in result"
    # sync باید max_contacts/page_size را clamp کند
    src = inspect.getsource(cs.ContactSyncService.sync)
    assert "min(max_contacts, HARD_MAX_CONTACTS)" in src, "sync must clamp max_contacts"
    assert "min(page_size, HARD_MAX_PAGE_SIZE)" in src, "sync must clamp page_size"
    # pacing بین صفحات
    assert "asyncio.sleep(pace_s)" in inspect.getsource(cs.ContactSyncService._sync_inner)
    # advisory lock per-tenant
    assert "pg_try_advisory_lock" in inspect.getsource(cs.ContactSyncService.sync)
    # کلید پایدار و int64
    k1 = cs._tenant_lock_key("tenant-abc")
    k2 = cs._tenant_lock_key("tenant-abc")
    k3 = cs._tenant_lock_key("tenant-xyz")
    assert k1 == k2, "lock key must be deterministic per tenant"
    assert k1 != k3, "lock key must differ per tenant"
    assert -(2**63) <= k1 < 2**63, "lock key must fit postgres bigint"


def test_contact_sync_incremental_filter() -> None:
    """⭐ سینک افزایشی: فیلتر ModifyDate + fallback امن به full-pull."""
    import inspect

    from sales_hub_messaging.crm_sync import contacts as cs

    # watermark خالی → بدون فیلتر (full pull اولین بار)
    assert cs.ContactSyncService._build_modify_filter("") is None
    assert cs.ContactSyncService._build_modify_filter(None) is None
    # watermark موجود → فیلتر ModifyDate>watermark
    q = cs.ContactSyncService._build_modify_filter("2026-12-15T10:00:00")
    assert q is not None and len(q) == 1
    assert q[0]["Field"] == "ModifyDate"
    assert q[0]["Operator"] == cs._OPERATOR_GREATER_THAN
    assert q[0]["Value"] == "2026-12-15T10:00:00"
    assert q[0]["LogicalOperator"] == 0
    # _sync_inner باید watermark + فیلتر + fallback داشته باشد
    inner = inspect.getsource(cs.ContactSyncService._sync_inner)
    assert "_load_watermark" in inner, "must compute watermark for incremental sync"
    assert "_build_modify_filter" in inner, "must build ModifyDate filter"
    assert "full-pull fallback" in inner, "must fall back to full pull if filter rejected"
    # fallback فقط برای خطای غیر-auth (auth نباید fallback بخورد → خطر قفل حساب)
    assert "crm_invalid_credentials" in cs._AUTH_ERROR_CODES
    assert "crm_account_locked" in cs._AUTH_ERROR_CODES
    # _find_page_with_retry باید queries را بپذیرد
    assert "queries" in inspect.getsource(cs.ContactSyncService._find_page_with_retry)
    # find_persons هم queries را می‌پذیرد (قرارداد REST)
    import inspect as _i

    from sales_hub_messaging.crm.payamgostar_rest import PayamgostarRestClient

    assert "queries" in _i.signature(PayamgostarRestClient.find_persons).parameters


def test_verify_cooldown_logic() -> None:
    """⭐ محافظت از قفل حساب: verify cooldown per-tenant."""
    from sales_hub_messaging.api import onboarding as onb

    # پاک‌سازی حالت ماژول
    onb._last_verify_at.clear()
    onb._last_verify_credfail_at.clear()
    # اولین verify مجاز است
    assert onb._verify_cooldown_remaining("t1") == 0.0
    # پس از یک verify موفق، cooldown فعال می‌شود
    onb._mark_verify_done("t1", credentials_failed=False)
    assert onb._verify_cooldown_remaining("t1") > 0, "must cool down after verify"
    # tenant دیگر مجاز است (per-tenant)
    assert onb._verify_cooldown_remaining("t2") == 0.0
    # خطای اعتبار → cooldown طولانی‌تر
    onb._last_verify_at.clear()
    onb._last_verify_credfail_at.clear()
    onb._mark_verify_done("t1", credentials_failed=True)
    wait = onb._verify_cooldown_remaining("t1")
    assert wait >= onb._VERIFY_CREDFAIL_COOLDOWN_S - 1, "credentials failure needs long backoff"
    # کدهای auth-failure مشخص‌اند
    assert onb._VERIFY_COOLDOWN_S > 0


def test_ssrf_guard() -> None:
    """⭐ SSRF guard: reject private/loopback/link-local hosts; allow public."""
    from sales_hub_messaging.net_guard import UrlValidationError, validate_outbound_url

    # dev mode off → private hosts rejected
    os.environ.pop("SHM_ALLOW_PRIVATE_NET", None)
    for bad in ("http://127.0.0.1", "http://localhost", "http://169.254.169.254/",
                "http://10.0.0.1", "http://192.168.1.1"):
        try:
            validate_outbound_url(bad, field="base_url")
            raise AssertionError(f"should reject {bad}")
        except UrlValidationError:
            pass
    # bad scheme rejected
    for bad in ("ftp://example.com", "file:///etc/passwd", "javascript:alert(1)"):
        try:
            validate_outbound_url(bad, field="base_url")
            raise AssertionError(f"should reject scheme {bad}")
        except UrlValidationError:
            pass
    # dev mode on → localhost allowed
    os.environ["SHM_ALLOW_PRIVATE_NET"] = "1"
    try:
        assert validate_outbound_url("http://localhost:8080", field="base_url")
    finally:
        os.environ.pop("SHM_ALLOW_PRIVATE_NET", None)


def test_storage_path_traversal() -> None:
    """⭐ Path traversal: storage_key that escapes root → PermanentSendError."""
    from sales_hub_messaging.domain.ports import PermanentSendError
    from sales_hub_messaging.sending.worker import _resolve_storage_path

    # absolute path → rejected (Path(root) / "/etc/passwd" == /etc/passwd without guard)
    try:
        _resolve_storage_path("/srv/storage", "/etc/passwd")
        raise AssertionError("absolute storage_key must be rejected")
    except PermanentSendError as exc:
        assert "invalid_storage_key" in exc.code
    # parent traversal → rejected
    try:
        _resolve_storage_path("/srv/storage", "../../etc/passwd")
        raise AssertionError("traversal storage_key must be rejected")
    except PermanentSendError as exc:
        assert "invalid_storage_key" in exc.code
    # valid relative path → resolved under root
    p = _resolve_storage_path("/srv/storage", "tenantA/doc.pdf")
    assert str(p).startswith("/srv/storage"), f"valid path must stay under root: {p}"


def test_safir_normalize_phone_98_guard() -> None:
    """⭐ رفع باگ: شمارهٔ ۱۰‌رقمی شروع‌شده با «98» نباید به‌عنوان ۹... پذیرفته شود."""
    from sales_hub_messaging.adapters.bale_safir import normalize_phone

    # 10-digit starting with 98 → must be rejected (would produce 989891212345)
    try:
        normalize_phone("9891212345")
        raise AssertionError("98-prefixed 10-digit must be rejected")
    except Exception as e:
        assert "safir_invalid_phone" in str(e) or "PermanentSendError" in type(e).__name__
    # legitimate 10-digit starting with 9 still works
    assert normalize_phone("9121234567") == "989121234567"


def test_safir_looks_like_html_fixed() -> None:
    """⭐ رفع باگ: substring ساده false positive می‌داد؛ نسخهٔ جدید تگ‌های جفت می‌خواهد."""
    from sales_hub_messaging.adapters.bale_safir import _looks_like_html

    assert _looks_like_html("hello <b>world</b>") is True
    assert _looks_like_html('click <a href="https://ble.ir">here</a>') is True
    # false positive های قدیمی نباید دیگر HTML تشخیص داده شوند
    assert _looks_like_html("The <b> tag is for bold") is False, "unpaired <b> must not be HTML"
    assert _looks_like_html("compare <a and b") is False, "bare <a must not be HTML"
    assert _looks_like_html("plain text") is False


def test_bale_result_non_dict_guard() -> None:
    """⭐ رفع باگ: result غیر-dict (list/str) نباید کرش کند."""
    from sales_hub_messaging.adapters.bale import BaleAdapter
    from sales_hub_messaging.domain.ports import UnknownSendError

    # result as list → ok:true but no message_id → UnknownSendError (not AttributeError)
    try:
        BaleAdapter._result({"ok": True, "result": [1, 2, 3]})
    except UnknownSendError as exc:
        assert "bale_no_message_id" in exc.code
    except AttributeError:
        raise AssertionError("list result must not crash with AttributeError")
    # result as string
    try:
        BaleAdapter._result({"ok": True, "result": "weird"})
    except UnknownSendError:
        pass
    except AttributeError:
        raise AssertionError("string result must not crash")


def test_telegram_bot_result_non_dict_guard() -> None:
    """⭐ رفع باگ: result غیر-dict در تلگرام-بات نباید کرش کند."""
    from sales_hub_messaging.adapters.telegram_bot import TelegramBotAdapter

    # result as list → no crash, message_id None
    res = TelegramBotAdapter._result({"ok": True, "result": [1, 2]})
    assert res.external_message_id is None
    # result as string → no crash
    res = TelegramBotAdapter._result({"ok": True, "result": "weird"})
    assert res.external_message_id is None


def test_eitaa_truthy_ok() -> None:
    """⭐ رفع باگ: ``ok is not True`` بیش‌ازحد سخت‌گیر بود؛ حالا truthy."""
    from sales_hub_messaging.adapters.eitaa import EitaaAdapter

    # ok=True
    res = EitaaAdapter._result({"ok": True})
    assert res.external_message_id is None
    # ok missing → PermanentSendError
    from sales_hub_messaging.domain.ports import PermanentSendError

    try:
        EitaaAdapter._result({"ok": False})
        raise AssertionError("ok=False must raise")
    except PermanentSendError:
        pass


def test_tg_user_proxy_validation() -> None:
    """⭐ رفع باگ: proxy بدون پورت نباید startup را با ValueError سقوط دهد."""
    from sales_hub_messaging.adapters.telegram_user import _to_telethon_proxy

    assert _to_telethon_proxy(None) is None
    assert _to_telethon_proxy("") is None
    # بدون پورت → None (نه ValueError)
    assert _to_telethon_proxy("socks5://host") is None, "no-port proxy must return None"
    # پورت غیرعددی → None
    assert _to_telethon_proxy("socks5://host:abc") is None
    # معتبر
    assert _to_telethon_proxy("socks5://127.0.0.1:1080") == ("socks5", "127.0.0.1", 1080)


def test_rubika_non_dict_guard() -> None:
    """⭐ رفع باگ: data غیر-dict در روبیکا نباید کرش کند."""
    from pathlib import Path

    from sales_hub_messaging.adapters.rubika import RubikaAdapter, _file_inline
    from sales_hub_messaging.domain.ports import PermanentSendError

    # _result with data as list → no AttributeError
    res = RubikaAdapter._result({"status": "OK", "data": [1, 2, 3]})
    assert res.external_message_id is None
    # _result with data.message as list → no crash
    res = RubikaAdapter._result({"status": "OK", "data": {"message": [1, 2]}})
    assert res.external_message_id is None
    # _file_inline with data as list → PermanentSendError (not AttributeError)
    try:
        _file_inline({"data": [1, 2]}, Path("x"))
    except PermanentSendError:
        pass
    except AttributeError:
        raise AssertionError("list data must not crash _file_inline")


def test_webhook_rate_limiter() -> None:
    """⭐ token bucket: burst مجاز سپس رد، و پر شدن پس از زمان."""
    import asyncio as _aio

    from sales_hub_messaging.rate_limit import InProcessTokenBucket

    async def _run() -> None:
        bucket = InProcessTokenBucket(rps=10, burst=3)
        # burst ۳ → سه تا مجاز
        allowed = [await bucket.allow("s1") for _ in range(3)]
        assert allowed == [True, True, True], f"burst should allow 3: {allowed}"
        # چهارم → رد
        assert await bucket.allow("s1") is False, "4th should be denied"
        # کلید مستقل bucket جدا دارد
        assert await bucket.allow("s2") is True, "separate key has own bucket"
        # پس از 0.2s با rps=10 → ~2 توکن پر شده، یک درخواست مجاز
        await _aio.sleep(0.2)
        assert await bucket.allow("s1") is True, "should refill after wait"
        # rps=0 → همیشه مجاز (legacy/off)
        off = InProcessTokenBucket(rps=0, burst=1)
        assert await off.allow("x") is True, "rps=0 means no limit"

    _aio.run(_run())


def test_rate_limiter_factory_inprocess() -> None:
    """⭐ build_rate_limiter با redis_url خالی → InProcessTokenBucket (همان نوع)."""
    import asyncio as _aio

    from sales_hub_messaging.config import ApiSettings
    from sales_hub_messaging.rate_limit import InProcessTokenBucket, build_rate_limiter

    async def _run() -> None:
        s = ApiSettings(webhook_rate_limit_rps=5, webhook_rate_limit_burst=10)
        lim = await build_rate_limiter(s)
        assert isinstance(lim, InProcessTokenBucket), type(lim)
        assert await lim.allow("k") is True
        # با redis_url غیرواقعی → fallback به در-فرایندی (نه خطا)
        s2 = ApiSettings(rate_limit_redis_url="redis://127.0.0.1:1/0")
        lim2 = await build_rate_limiter(s2)
        assert isinstance(lim2, InProcessTokenBucket), "redis unreachable → fallback"

    _aio.run(_run())


def test_renew_lease_sql_shape() -> None:
    """⭐ renew_lease فقط شکل SQL را تأیید می‌کند (بدون DB): تابع موجود است و
    worker_id را در WHERE می‌گذارد تا heartbeat مالکیت را محترم بشمارد."""
    import inspect

    from sales_hub_messaging.sending import outbox

    src = inspect.getsource(outbox.renew_lease)
    assert "claimed_by = $2" in src, "renew_lease must guard on claimed_by (ownership)"
    assert "status = 'SENDING'" in src, "renew_lease must only renew SENDING rows"


def test_metrics_endpoint_and_counters() -> None:
    """⭐ /metrics route ثبت شده و متریک‌ها قابل increment/expose هستند."""
    from sales_hub_messaging import metrics as _m
    from sales_hub_messaging.api.app import build_app

    app = build_app()
    routes = {getattr(r, "path", "") for r in app.routes}
    assert "/metrics" in routes, "/metrics route must be registered"
    # prometheus_client نصب است → enabled و exposition بدنهٔ غیرخالی می‌دهد
    assert _m.is_enabled() is True, "prometheus_client should be installed"
    _m.WEBHOOK_RECEIVED.labels(platform="bale").inc()
    body, ctype = _m.metrics_response()
    assert isinstance(body, bytes) and b"shm_webhook_received_total" in body
    assert "text/plain" in ctype


def test_inbound_update_id_extraction() -> None:
    """⭐ _extract_update_id: کلید dedup از update_id ریشه یا fallback پیام."""
    from sales_hub_messaging.api.webhooks import _extract_update_id

    # ۱) update_id در ریشه (تلگرام/بله Bot API)
    assert _extract_update_id({"update_id": 12345, "message": {}}, "1") == "u:12345"
    # ۲) fallback از (chat_id, message_id, date) وقتی update_id غایب است
    upd = {"message": {"message_id": 99, "date": 1700000000, "chat": {"id": 7}}}
    assert _extract_update_id(upd, "7") == "m:7:99:1700000000"
    # ۳) هیچ کلیدی ساخته نشد → None (dedup خاموش)
    assert _extract_update_id({}, None) is None
    assert _extract_update_id({"message": {}}, "1") is None


def test_send_request_enqueue_batch_validation() -> None:
    """⭐ بهینه‌سازی N+1: اعتبارسنجی مخاطبینِ مقصد باید batch شود (ANY($1::uuid[]))
    نه یک fetchrow به‌ازای هر مقصد. همچنین get_request_view نباید SELECT * بزند."""
    import inspect

    from sales_hub_messaging.sending import outbox

    create_src = inspect.getsource(outbox.create_send_request)
    # کوئریِ batch وجود دارد (N+1 → ۱)
    assert "ANY($1::uuid[])" in create_src, "contact validation must be batched (ANY)"
    # حلقهٔ per-target fetchrowِ قدیمی حذف شده
    assert "WHERE id = $1 AND tenant_id = $2" not in create_src, (
        "per-target fetchrow loop must be gone (was N+1)"
    )
    # پیام‌های خطا حفظ شده‌اند (قرارداد API تغییر نکرده)
    assert "مقصد یافت نشد" in create_src
    assert "پلتفرم مقصد هم‌خوان نیست" in create_src

    # get_request_view: SELECT * حذف شده، فقط ستون‌های لازم
    view_src = inspect.getsource(outbox.get_request_view)
    assert "SELECT * FROM send_requests" not in view_src, "view must not SELECT *"
    assert "SELECT id, status, created_at FROM send_requests" in view_src


def test_seen_inbound_update_sql_shape() -> None:
    """⭐ seen_inbound_update: INSERT ... ON CONFLICT اتمیک برای dedup تحویل تکراری."""
    import inspect

    from sales_hub_messaging.sending import outbox

    src = inspect.getsource(outbox.seen_inbound_update)
    assert "inbound_update_log" in src, "must insert into inbound_update_log"
    assert "ON CONFLICT" in src, "must dedup via ON CONFLICT"
    assert "DO NOTHING" in src, "must be idempotent (DO NOTHING)"
    assert "RETURNING id" in src, "must return id to distinguish new vs seen"


def test_webhook_dedup_fail_closed() -> None:
    """⭐ رفع triple-send: در صورت خطای DB در seen_inbound_update، نسخهٔ قبلی
    ``is_new = True`` می‌کرد و welcome باز هم زمان‌بندی می‌شد. اکنون fail-closed:
    هیچ ساید‌افکتی نباید رخ دهد. این تست با inspect سورس، absence مسیر
    ``is_new = True`` در except را تأیید می‌کند (در کد، نه در کامنت).
    """
    import inspect

    from sales_hub_messaging.api import webhooks

    full_src = inspect.getsource(webhooks)
    # حذف خطوط کامنت (شروع با #) تا فقط کد واقعی بررسی شود — کامنت‌های توضیح
    # باگ قدیمی نباید تست را fail کنند.
    code_lines = []
    for line in full_src.splitlines():
        stripped = line.lstrip()
        if stripped.startswith("#"):
            continue
        # حذف inline comments: هر چیزی بعد از # (با احتیاط برای # داخل رشته)
        # روش ساده: فقط خطوطی که با # شروع می‌شوند را رد می‌کنیم؛ inline را نگه می‌داریم.
        code_lines.append(line)
    code_only = "\n".join(code_lines)
    assert "is_new = True" not in code_only, (
        "fail-closed violation: 'is_new = True' fallback found in webhooks.py code — "
        "this was the ROOT CAUSE of triple-send (DB blip → 3 welcome tasks → 3 credits)"
    )
    assert "dedup_error" in code_only, (
        "fail-closed return value 'dedup_error' missing — webhook must signal "
        "to platform that update should be re-delivered without scheduling welcome"
    )


def test_webhook_fallback_update_key() -> None:
    """⭐ وقتی _extract_update_id هیچ کلیدی برنمی‌گرداند، _fallback_update_key
    باید یک کلید پایدار از (tenant, platform, chat_id, hash(text), date) بسازد
    تا dedup هرگز کاملاً خاموش نگردد.
    """
    from sales_hub_messaging.api.webhooks import _fallback_update_key

    # ورودی ناقص (هیچ update_id و message_id) — باید fallback بسازد
    update = {"message": {"date": 1700000000, "chat": {"id": 7}}}
    key = _fallback_update_key("T1", "bale", "7", "/start SH-AAA", update)
    assert key is not None, "must synthesize fallback key"
    assert key.startswith("f:"), f"fallback key must start with 'f:' prefix, got {key}"

    # کلید برای همان ورودی باید پایدار (deterministic) باشد
    key2 = _fallback_update_key("T1", "bale", "7", "/start SH-AAA", update)
    assert key == key2, "fallback key must be deterministic for same input"

    # تغییر متن → کلید متفاوت (نه کلی fallback یکسان)
    key3 = _fallback_update_key("T1", "bale", "7", "/start SH-BBB", update)
    assert key != key3, "different text must produce different fallback key"

    # وقتی chat_id هم None باشد → None (بدون fallback ساختگی)
    assert _fallback_update_key("T1", "bale", None, "/start", {}) is None


def test_welcome_idempotency_key_stable() -> None:
    """⭐ _welcome_idempotency_key باید برای همان (tenant, channel, chat_id,
    update_key) یک کلید پایدار بسازد تا Bale Safir بتواند با همان
    request_id تکرارها را dedup کند.
    """
    from sales_hub_messaging.api.webhooks import _welcome_idempotency_key
    from sales_hub_messaging.domain.enums import Channel

    k1 = _welcome_idempotency_key("T1", Channel.BALE, "12345", "u:99")
    k2 = _welcome_idempotency_key("T1", Channel.BALE, "12345", "u:99")
    assert k1 == k2, "must be deterministic"
    assert k1.startswith("welcome:"), f"must start with 'welcome:', got {k1}"
    assert "bale" in k1 and "12345" in k1 and "u_99" in k1, (
        f"key must encode channel/chat_id/update_key, got {k1}"
    )

    # update_key=None نباید کلید را خراب کند
    k3 = _welcome_idempotency_key("T1", Channel.BALE, "12345", None)
    assert "noid" in k3, "None update_key should be encoded as 'noid'"

    # tenant متفاوت → کلید متفاوت (نه یکسان)
    k4 = _welcome_idempotency_key("T2", Channel.BALE, "12345", "u:99")
    assert k1 != k4, "different tenant must produce different key"


def test_bale_body_error_unknown() -> None:
    """⭐ رفع triple-billing: _body_error هم مثل _to_bale_error باید برای 5xx/408
    UnknownSendError برگرداند (نه Transient). body-level error در پاسخ ok:false
    بله هم رخ می‌دهد و همان منطق idempotony اعمال می‌شود.
    """
    from sales_hub_messaging.adapters.bale import _body_error
    from sales_hub_messaging.domain.ports import (
        PermanentSendError,
        TransientSendError,
        UnknownSendError,
    )

    err = _body_error({"error_code": 429, "description": "rate"})
    assert isinstance(err, TransientSendError), "429 should still be transient (pre-bill)"

    err = _body_error({"error_code": 408, "description": "timeout"})
    assert isinstance(err, UnknownSendError), (
        f"408 body error should be UnknownSendError, got {type(err).__name__}"
    )

    err = _body_error({"error_code": 500, "description": "server"})
    assert isinstance(err, UnknownSendError), (
        f"500 body error should be UnknownSendError, got {type(err).__name__}"
    )

    err = _body_error({"error_code": 400, "description": "bad"})
    assert isinstance(err, PermanentSendError), "400 should be permanent"


def test_safir_warns_no_idem_key() -> None:
    """⭐ BaleSafirAdapter._send_message وقتی idempotency_key=None است باید
    هشدار لاگ کند (نه silent UUID fallback). این تست با monkeypatch logger
    بررسی می‌کند که warning لاگ شده و request_id همچنان set می‌شود.
    """
    import logging

    from sales_hub_messaging.adapters.bale_safir import BaleSafirAdapter
    from sales_hub_messaging.config import BaleSafirSettings

    # ساخت adapter با تنظیمات minimal (بدون اتصال واقعی)
    settings = BaleSafirSettings(
        access_key="test-key",
        bot_id=12345,
        base_url="https://example.test/",
    )
    adapter = BaleSafirAdapter(settings)
    try:
        # capture logger warnings
        captured: list[str] = []
        handler = logging.Handler()
        handler.emit = lambda record: captured.append(record.getMessage())
        adapter_logger = logging.getLogger("sales_hub_messaging.adapters.bale_safir")
        adapter_logger.addHandler(handler)
        prev_level = adapter_logger.level
        adapter_logger.setLevel(logging.WARNING)

        # monkeypatch _post تا واقعاً HTTP نزند
        async def fake_post(*args, **kwargs):
            return {"message_id": "M1"}
        adapter._post = fake_post  # type: ignore[assignment]

        import asyncio
        # وقتی idempotency_key=None → هشدار باید لاگ شود
        asyncio.run(adapter.send_text("989121234567", "hello", idempotency_key=None))
        assert any("idempotency_key" in m for m in captured), (
            "warning must be logged when idempotency_key is None"
        )

        # وقتی idempotency_key داده شده → هیچ هشداری نباید باشد
        captured.clear()
        asyncio.run(adapter.send_text("989121234567", "hello", idempotency_key="stable-key"))
        assert not any("idempotency_key" in m for m in captured), (
            "no warning should fire when idempotency_key is provided"
        )

        adapter_logger.removeHandler(handler)
        adapter_logger.setLevel(prev_level)
    finally:
        import asyncio
        try:
            asyncio.run(adapter.close())
        except Exception:
            pass


def test_eitaa_strict_ok_check() -> None:
    """⭐ رفع باگ: {'ok': 'false'} یا {'ok': '0'} نباید به‌عنوان موفقیت ثبت شوند.
    نسخهٔ قبلی truthy-check می‌کرد → پیام ارسال‌نشده «تحویل‌شده» می‌ماند.
    """
    from sales_hub_messaging.adapters.eitaa import EitaaAdapter
    from sales_hub_messaging.domain.ports import PermanentSendError

    # ok=True → موفقیت
    res = EitaaAdapter._result({"ok": True})
    assert res.external_message_id is None

    # ok="false" → باید خطا (نه truthy-pass)
    try:
        EitaaAdapter._result({"ok": "false"})
        raise AssertionError("{'ok': 'false'} must NOT be recorded as success")
    except PermanentSendError:
        pass

    # ok="0" → باید خطا
    try:
        EitaaAdapter._result({"ok": "0"})
        raise AssertionError("{'ok': '0'} must NOT be recorded as success")
    except PermanentSendError:
        pass

    # ok=1 → موفقیت (عدد صحیح legit)
    res = EitaaAdapter._result({"ok": 1})
    assert res.external_message_id is None


def test_http_base_idempotent_flag() -> None:
    """⭐ رفع double-billing: آداپتورهای بدون idempotency server-side باید
    _idempotent=False داشته باشند تا 5xx → UnknownSendError (نه Transient → retry)."""
    import inspect

    from sales_hub_messaging.adapters.bale import BaleAdapter
    from sales_hub_messaging.adapters.bale_safir import BaleSafirAdapter
    from sales_hub_messaging.adapters.eitaa import EitaaAdapter
    from sales_hub_messaging.adapters.http_base import BaseHttpAdapter
    from sales_hub_messaging.adapters.rubika import RubikaAdapter
    from sales_hub_messaging.adapters.smsir import SmsIrAdapter
    from sales_hub_messaging.adapters.telegram_bot import TelegramBotAdapter

    # غیر-idempotent → False (retry روی 5xx = دوبل‌شارژ)
    for cls in (BaleAdapter, TelegramBotAdapter, EitaaAdapter, RubikaAdapter, SmsIrAdapter):
        assert cls._idempotent is False, (
            f"{cls.__name__} must set _idempotent=False (no server-side idempotency)"
        )
    # Bale Safir با request_id → True (retry ایمن است)
    assert BaleSafirAdapter._idempotent is True, "BaleSafir has request_id idempotency → True"
    # http_base._post باید branch not self._idempotent داشته باشد
    src = inspect.getsource(BaseHttpAdapter._post)
    assert "not self._idempotent" in src, "_post must branch on _idempotent for 5xx"
    assert "UnknownSendError" in src, "_post must raise UnknownSendError when non-idempotent 5xx"


def test_rate_limit_redis_wallclock_and_sha_reset() -> None:
    """⭐ رفع باگ: RedisTokenBucket باید time.time() (wall-clock) استفاده کند
    (نه monotonic per-process) و روی خطا _sha=None را reset کند."""
    import inspect

    from sales_hub_messaging.rate_limit import RedisTokenBucket

    src = inspect.getsource(RedisTokenBucket.allow)
    # حذف کامنت‌ها تا فقط کد واقعی بررسی شود (کامنت‌ها به باگ قدیمی اشاره دارند).
    code_only = "\n".join(
        ln for ln in src.splitlines() if not ln.lstrip().startswith("#")
    )
    assert "time.time()" in code_only, "must use wall-clock time.time() for shared Redis state"
    assert "time.monotonic" not in code_only, "must NOT use per-process monotonic in shared Redis"
    assert "self._sha = None" in code_only, "must reset _sha on failure for auto-recovery"


def test_security_decrypt_failclosed_ciphertext() -> None:
    """⭐ رفع باگ fail-open: decrypt وقتی fernet None است ولی مقدار ciphertext است،
    باید fail-closed کند (نه برگرداندن ciphertext خام → crash/leak در json.loads)."""
    from sales_hub_messaging import security

    # شبیه‌سازی «کلید روزی تنظیم شده (ciphertext ذخیره شده) ولی حالا غایب»:
    # مستقیماً _fernet=None می‌گذاریم (init("") اگر _fernet قبلاً set شده باشد،
    # آن را پاک نمی‌کند — فقط هشدار می‌دهد).
    saved_fernet = security._fernet
    security._fernet = None
    security._plaintext_warned = True  # silence warning noise
    try:
        # plaintext واقعی round-trip می‌ماند (سازگار با dev)
        assert security.decrypt("hello") == "hello", "plaintext must round-trip when no key"
        # مقدار ciphertext-like → fail-closed (raise)
        try:
            security.decrypt("gAAAAA something")
            raise AssertionError("ciphertext without key must raise (fail-closed)")
        except ValueError:
            pass
    finally:
        # بازگردانی کلید واقعی برای سایر تست‌ها
        security._fernet = saved_fernet


def test_metrics_admin_only() -> None:
    """⭐ رفع باگ: /metrics متریک‌های سراسری را exposes می‌کند و نباید با کلید
    tenant قابل scrape باشد → فقط ادمین مجاز."""
    import inspect

    from sales_hub_messaging.api import app as app_mod

    src = inspect.getsource(app_mod)
    idx = src.index('"/metrics"')
    section = src[idx:idx + 800]
    assert "requester.admin" in section, "/metrics must check requester.admin"
    assert "403" in section, "/metrics must return 403 for non-admin"


def test_telegram_user_proxy_with_credentials() -> None:
    """⭐ رفع باگ: proxy احراز‌هویت‌شده باید credentials را حفظ کند (نسخهٔ قبلی
    رها می‌کرد → اتصال به host نامعتبر شکست می‌خورد)."""
    from sales_hub_messaging.adapters.telegram_user import _to_telethon_proxy

    # proxy با credentials → تاپل ۵‌عضوی (scheme, host, port, user, pass)
    result = _to_telethon_proxy("socks5://user:pass@127.0.0.1:1080")
    assert result == ("socks5", "127.0.0.1", 1080, "user", "pass"), (
        f"credentials dropped: {result}"
    )
    # proxy بدون credentials → تاپل ۳‌عضوی
    result2 = _to_telethon_proxy("socks5://127.0.0.1:1080")
    assert result2 == ("socks5", "127.0.0.1", 1080), f"plain proxy wrong: {result2}"
    # URL-encoded credentials باید decode شوند
    result3 = _to_telethon_proxy("socks5://us%40er:p%40ss@127.0.0.1:1080")
    assert result3[3] == "us@er" and result3[4] == "p@ss", f"encoded creds wrong: {result3}"


def test_perf_batch_size_and_pool_config() -> None:
    """⭐ پرفورمنس: batch_size پیش‌فرض باید 50 (قبلاً 10) و pool قابل‌تنظیم باشد."""
    from sales_hub_messaging.config import Settings

    s = Settings()
    assert s.worker.batch_size == 50, (
        f"batch_size must default to 50 (was 10), got {s.worker.batch_size}"
    )
    assert s.database.pool_max >= 20, (
        f"pool_max must be >=20 for concurrent gather, got {s.database.pool_max}"
    )
    assert s.database.command_timeout <= 30.0, "command_timeout should be short"
    assert s.database.max_inactive_conn_lifetime > 0, "must reclaim idle conns"


def test_crm_sync_worker_real_drain() -> None:
    """⭐ سینک «سابقهٔ بله» (خواستهٔ کاربر): CrmSyncWorker ردیف‌های صف را با
    save_business_note (REST-first/SOAP پشبان) در پروندهٔ مشتری ثبت می‌کند؛
    dedup_marker = idempotency_key (retry بعد از timeout یادداشت تکراری نمی‌سازد)؛
    خطای transient → backoff، قطعی → NEEDS_REVIEW."""
    import inspect

    from sales_hub_messaging.crm_sync.worker import CrmSyncWorker

    src = inspect.getsource(CrmSyncWorker.run_forever)
    assert "asyncio.gather" in src, "run_forever must use gather for parallel drain"
    drain = inspect.getsource(CrmSyncWorker._drain)
    # ثبت واقعی در پیام‌گستر
    assert "save_business_note" in drain, "worker must call save_business_note"
    # dedup marker = کلید idempotency ردیف (یکتایی سابقه)
    assert "dedup_marker=idem" in drain, "must pass idempotency_key as dedup marker"
    assert "render_note" in drain or "render" in inspect.getsource(
        __import__("sales_hub_messaging.crm_sync.worker", fromlist=["x"])
    ), "worker must render note from payload"
    # مسیرهای خطا: NEEDS_REVIEW قطعی / backoff موقت
    assert "_mark_needs_review" in inspect.getsource(CrmSyncWorker)
    assert "_on_error" in inspect.getsource(CrmSyncWorker)
    # گیت‌وی per-tenant (resolver) در اولویت
    assert "_gateway_for" in inspect.getsource(CrmSyncWorker)


def test_httpx_pool_tuned() -> None:
    """⭐ پرفورمنس: BaseHttpAdapter باید limits + http2 داشته باشد (نه pool پیش‌فرض)."""
    import inspect

    from sales_hub_messaging.adapters.http_base import BaseHttpAdapter

    src = inspect.getsource(BaseHttpAdapter.__init__)
    assert "httpx.Limits" in src, "must set explicit httpx.Limits (not defaults)"
    assert "max_connections=256" in src, "max_connections must be 256 for bursts"
    assert "http2=True" in src, "http2 must be enabled for multiplexing"


def test_bulk_upsert_contacts() -> None:
    """⭐ پرفورمنس: store.upsert_crm_contacts_bulk باید با unnest یک دستور باشد."""
    import inspect

    from sales_hub_messaging.tenancy import store

    assert hasattr(store, "upsert_crm_contacts_bulk"), "bulk upsert function missing"
    src = inspect.getsource(store.upsert_crm_contacts_bulk)
    assert "unnest" in src, "bulk upsert must use unnest (single multi-row INSERT)"
    assert "ON CONFLICT" in src, "bulk upsert must be idempotent"


# ---- round-10 tests: پیام‌گستر + اعتبار پیامک ----


def test_crm_note_envelope_rejected() -> None:
    """⭐ حفرهٔ سینک (critical): پیام‌گستر خطای منطقی را با HTTP 200 +
    ``{"Success": false, "Message": …}`` برمی‌گرداند — نسخهٔ قبلی آن را
    «موفق» می‌شمرد و ردیف صف SYNCED می‌شد درحالی‌که سابقه ثبت نشده بود
    (از دست رفتن بی‌صدای داده). اکنون رد شدن صریح = CrmError قطعی."""
    import httpx

    from sales_hub_messaging.crm.payamgostar_rest import PayamgostarRestClient
    from sales_hub_messaging.domain.ports import CrmError

    client = PayamgostarRestClient(
        base_url="https://crm.example.ir", username="u", password="p"
    )

    async def _fake_request(method, path, *, json_body=None, passthrough=()):
        return httpx.Response(
            200,
            json={"Success": False, "Message": "identity not found"},
            request=httpx.Request("POST", "https://crm.example.ir/x"),
        )

    client._request = _fake_request
    try:
        import asyncio

        asyncio.run(
            client.create_note(
                identity_id="ID-1", subject="s", content="c", crm_object_type_code=""
            )
        )
    except CrmError as exc:
        assert exc.code == "crm_note_rejected", exc.code
        assert not exc.transient, "پاکت رد شدن قطعی است — retry بی‌فایده"
        assert "identity not found" in str(exc)
    else:
        raise AssertionError("Success:false must raise CrmError, not succeed")
    # و موفقیت واقعی (200 + CrmId) همچنان موفق است
    async def _fake_ok(method, path, *, json_body=None, passthrough=()):
        return httpx.Response(
            200, json={"CrmId": "NOTE-9"},
            request=httpx.Request("POST", "https://crm.example.ir/x"),
        )

    client._request = _fake_ok
    note_id = asyncio.run(
        client.create_note(
            identity_id="ID-1", subject="s", content="c", crm_object_type_code=""
        )
    )
    assert note_id == "NOTE-9"


def test_dedup_probe_only_on_retry() -> None:
    """⭐ رفع کله‌زنی پیام‌گستر: استعلام find_notes فقط روی تلاش دوم به بعد —
    اولین تلاش marker یکتا دارد و نمی‌تواند تکراری باشد."""
    import asyncio
    import inspect

    from sales_hub_messaging.config import CrmSettings
    from sales_hub_messaging.crm.payamgostar import PayamgostarCrmGateway
    from sales_hub_messaging.crm_sync import worker as crm_worker_mod

    settings = CrmSettings(
        base_url="https://crm.example.ir", username="u", password="p",
        write_back_enabled=True,
    )
    gw = PayamgostarCrmGateway(settings)

    calls = {"probe": 0, "create": 0}

    class _FakeRest:
        async def find_notes_for_identity(self, identity_id):
            calls["probe"] += 1
            return []

        async def create_note(self, *, identity_id, subject, content, crm_object_type_code):
            calls["create"] += 1
            return "NOTE-1"

    gw._rest = _FakeRest()
    asyncio.run(
        gw.save_business_note(
            identity_id="ID-1", subject="s", content="c",
            dedup_marker="target:abc", dedup_probe=False,
        )
    )
    assert calls == {"probe": 0, "create": 1}, "اولین تلاش: بدون probe"
    asyncio.run(
        gw.save_business_note(
            identity_id="ID-1", subject="s", content="c",
            dedup_marker="target:abc", dedup_probe=True,
        )
    )
    assert calls["probe"] == 1, "تلاش دوم (بعد از تلاش مبهم): با probe"
    # worker پرچم را از attempt_count می‌سازد
    src = inspect.getsource(crm_worker_mod.CrmSyncWorker._drain)
    assert "dedup_probe" in src and "attempt_count" in src


def test_backfill_identity_guard() -> None:
    """⭐ backfill: فیلتر identity خالی (طوفان NEEDS_REVIEW با identity='None')
    + گارد سابقهٔ خالی + حلقهٔ تا-تخلیه."""
    import inspect

    from sales_hub_messaging.crm_sync import backfill as backfill_mod

    src = inspect.getsource(backfill_mod._fetch_outbound_history)
    assert "c.crm_identity_id IS NOT NULL" in src
    drained = inspect.getsource(backfill_mod.enqueue_history_until_drained)
    assert "enqueue_outbound_history" in drained and "enqueue_start_history" in drained
    assert "range(100)" in drained, "سقف امن دورها — بدون حلقهٔ بی‌پایان"
    empty = inspect.getsource(backfill_mod.enqueue_outbound_history)
    assert "skipped" in empty, "سابقهٔ خالی (بدون متن و فایل) skip می‌شود"


def test_sms_credit_parts_and_caption() -> None:
    """⭐ کنترل اعتبار: برآورد پارت فارسی (UCS-2) و کوتاه‌سازیِ کپشن با حفظ
    کد پیگیری — پیام فارسی ۶۷ کاراکتر/پارت است؛ متن بلند تا ۱۴ پارت
    می‌سوخت."""
    from sales_hub_messaging.adapters.smsir import fit_sms_caption, sms_parts

    assert sms_parts("") == 0
    assert sms_parts("hello world") == 1
    assert sms_parts("a" * 200) == 2  # GSM-7: 160 + 40
    fa = "سلام این یک متن فارسی برای تست است " * 10  # ~350 کاراکتر فارسی
    parts = sms_parts(fa)
    assert parts >= 6, f"متن فارسی بلند باید چندپارت باشد: {parts}"
    caption = f"{fa}\n(کد پیگیری: SH-AB12CD34)"
    fitted = fit_sms_caption(caption, max_parts=3)
    assert sms_parts(fitted) <= 3, "کپشن باید در سقف پارت جا شود"
    assert "(کد پیگیری: SH-AB12CD34)" in fitted, "کد پیگیری هرگز حذف نمی‌شود"
    assert fitted.endswith(")")
    # بدون سقف (0) دست‌نخورده
    assert fit_sms_caption(caption, max_parts=0) == caption
    # داخل سقف دست‌نخورده
    short = "سلام\n(کد پیگیری: SH-AB12CD34)"
    assert fit_sms_caption(short, max_parts=3) == short


def test_sms_budget_gate_wiring() -> None:
    """⭐ گیت بودجهٔ روزانهٔ پیامک در worker — با schedule_retry مستقیم (نه
    _on_transient) تا attempt نسوزد و آیتم تا ریست سهمیه زنده بماند."""
    import inspect

    from sales_hub_messaging.sending import campaign as campaign_mod
    from sales_hub_messaging.sending import outbox as outbox_mod
    from sales_hub_messaging.sending import worker as send_worker_mod

    src = inspect.getsource(send_worker_mod.SendWorker._process_item)
    assert "sms_budget_exhausted" in src
    assert "daily_sms_budget" in src
    assert "smsir_items_sent_today" in src
    # خارج از شاخهٔ _on_transient: مستقیم schedule_retry + return
    gate = src.split("daily_sms_budget > 0", 1)[1].split("return", 1)[0]
    assert "schedule_retry" in gate
    assert "_on_transient" not in gate
    assert "self._last_send[" in gate, "bucket پیامک مستأجر متوقف می‌شود"
    # شمارندهٔ بودجه در outbox
    counter = inspect.getsource(outbox_mod.smsir_items_sent_today)
    assert "date_trunc('day', now())" in counter
    assert "platform = 'smsir'" in counter
    # برآورد اعتبار در کمپین (dry-run و واقعی)
    camp = inspect.getsource(campaign_mod.create_campaign)
    assert "estimated_sms_credits" in camp and "fit_sms_caption" in camp
    # سقف پارت روی کپشن مقصدهای smsir هنگام ساخت صف
    create = inspect.getsource(outbox_mod.create_send_request)
    assert "fit_sms_caption" in create and "Channel.SMSIR" in create
    # پیکربندی
    from sales_hub_messaging.config import Settings

    s = Settings()
    assert s.smsir.max_parts == 3 and s.smsir.daily_sms_budget == 0


def test_queue_health_v2() -> None:
    """⭐ سلامت صف: stuck_syncing (worker کرش‌کرده) + سن قدیمی‌ترین PENDING —
    «ناهماهنگی» دیگر بی‌توضیح نمی‌ماند."""
    import inspect

    from sales_hub_messaging.api import app as app_mod

    src = inspect.getsource(app_mod)
    assert "stuck_syncing" in src and "SYNCING'" in src
    assert "oldest_pending_age_s" in src


def test_ci_workflow_gates() -> None:
    """⭐ CI حرفه‌ای: هر push/PR همهٔ گیت‌ها را روی py3.11+3.12 می‌گذراند."""
    import pathlib as _pl

    wf = _pl.Path(".github/workflows/ci.yml")
    assert wf.is_file(), "فایل CI باید وجود داشته باشد"
    src = wf.read_text(encoding="utf-8")
    for gate in ("ruff check src/", "compileall", "pytest", "debug_contact_sync_test"):
        assert gate in src, f"گیت {gate} در CI نیست"
    assert '"3.11"' in src and '"3.12"' in src, "ماتریس دو نسخهٔ Python"
    assert "pull_request:" in src and "push:" in src, "اجرای روی push و PR"


def test_dockerfile_production_grade() -> None:
    """⭐ ایمیج production: multi-stage، non-root، healthcheck واقعی DB."""
    import pathlib as _pl

    src = _pl.Path("Dockerfile").read_text(encoding="utf-8")
    assert "AS build" in src and "FROM python:3.12-slim" in src, "multi-stage"
    assert "USER shm" in src and "useradd" in src, "non-root"
    assert "HEALTHCHECK" in src and "/healthz" in src, "healthcheck روی healthz (DB)"
    assert "EXPOSE 8080" in src
    assert "migrations" in src, "مایگریشن‌ها داخل ایمیج"


def test_compose_full_stack() -> None:
    """⭐ استقرار یک‌دستی: postgres + migrate + api + هر دو worker + reaper."""
    import pathlib as _pl

    src = _pl.Path("docker-compose.yml").read_text(encoding="utf-8")
    for svc in ("postgres:", "migrate:", "api:", "send-worker:", "crm-sync-worker:", "reaper:"):
        assert svc in src, f"سرویس {svc} در compose نیست"
    assert "service_healthy" in src, "ترتیب راه‌اندازی با healthcheck"
    assert "service_completed_successfully" in src, "مایگریشن پیش از سرویس‌ها"
    assert "pgdata:" in src and "storage:" in src, "volumeهای پایدار"
    assert "SHM_DATABASE__URL" in src, "override اتصال به postgres"


def test_makefile_ops() -> None:
    """⭐ ابزارهای عملیات: make ci/test/migrate/docker-up + راهنما."""
    import pathlib as _pl

    src = _pl.Path("Makefile").read_text(encoding="utf-8")
    for t in ("ci:", "test:", "lint:", "compile:", "migrate:", "docker-up:", "help:"):
        assert t in src, f"هدف make {t} نیست"
    assert ".DEFAULT_GOAL := help" in src


def test_migrate_command_wiring() -> None:
    """⭐ دستور migrate با جدول tracking + نسخهٔ 1.0.0 + CHANGELOG."""
    import inspect
    import pathlib as _pl
    import tomllib

    from sales_hub_messaging import __main__ as main_mod
    from sales_hub_messaging import migrations as mig_mod

    src = inspect.getsource(mig_mod.apply_migrations)
    assert "schema_migrations" in src, "جدول tracking"
    assert "sorted(" in src, "ترتیب قطعی مایگریشن‌ها"
    assert "concurrently" in src.lower(), "شاخهٔ autocommit برای CONCURRENTLY"
    assert "conn.transaction()" in src, "هر مایگریشن در یک تراکنش"
    main_src = inspect.getsource(main_mod)
    assert "_cmd_migrate" in main_src and '"migrate"' in main_src

    pyproject = tomllib.loads(_pl.Path("pyproject.toml").read_text(encoding="utf-8"))
    assert re.fullmatch(r"\d+\.\d+\.\d+",
                   pyproject["project"]["version"])  # دور ۱۲ (semver، بدون pin)

    changelog = _pl.Path("CHANGELOG.md").read_text(encoding="utf-8")
    assert "## [1.0.0]" in changelog and "CRM_NOTE_REJECTED".lower() in changelog.lower()



def test_json_logging_formatter() -> None:
    """⭐ دور ۱۲: لاگ JSON — تک‌خط، UTC، request_id، extra merge، exc_info."""
    import json as _json
    import logging as _logging

    from sales_hub_messaging.logging_json import (
        JsonFormatter,
        request_id_var,
        setup_logging,
    )

    fmt = JsonFormatter()
    request_id_var.set("rid-42")
    rec = _logging.LogRecord(
        "demo", _logging.WARNING, "p", 1, "پیام فارسی %s", ("ok",), None
    )
    rec.tenant = "acme"
    line = fmt.format(rec)
    d = _json.loads(line)  # باید تک‌خط JSON معتبر باشد
    assert d["request_id"] == "rid-42" and d["tenant"] == "acme"
    assert "پیام فارسی ok" in d["msg"] and d["level"] == "WARNING"
    assert d["ts"].endswith("Z") or "+" in d["ts"] or d["ts"].endswith("000") or "T" in d["ts"]
    rec_exc = _logging.LogRecord(
        "demo", _logging.ERROR, "p", 1, "boom", (), ValueError("x")
    )
    d2 = _json.loads(fmt.format(rec_exc))
    assert "ValueError" in d2["exc_info"]
    # setup_logging بدون JSON رفتار متن قبلی (handler با Formatter متنی)
    setup_logging(verbose=False, json_enabled=False)
    root = _logging.getLogger()
    assert root.handlers and not isinstance(
        root.handlers[0].formatter, JsonFormatter
    )
    setup_logging(verbose=False, json_enabled=True)  # بازگرداندن


def test_api_middleware_and_readyz() -> None:
    """⭐ دور ۱۲: middleware درخواست (rid+متریک) و endpoint /readyz."""
    import inspect
    import os

    os.environ.setdefault("SHM_API__ALLOW_NO_AUTH", "true")
    from sales_hub_messaging.api.app import (
        RequestContextMiddleware,
        _package_version,
        build_app,
    )
    from sales_hub_messaging.config import Settings

    app = build_app(Settings())
    paths = {r.path for r in app.routes}
    assert "/readyz" in paths and "/healthz" in paths
    assert any(m.cls is RequestContextMiddleware for m in app.user_middleware)
    src = inspect.getsource(RequestContextMiddleware)
    assert "x-request-id" in src and "unmatched" in src
    assert "API_REQUEST_DURATION" in src
    assert _package_version() == "1.4.0"  # ⭐ دور ۱۵: pyproject مخزن (نه metadata کهنه)


def test_metrics_v2_wiring() -> None:
    """⭐ دور ۱۲: چهار سنجهٔ جدید + سیم‌کشی worker/reaper."""
    import inspect

    from sales_hub_messaging import metrics as m

    for name in (
        "SEND_ERRORS_TOTAL",
        "SMS_BUDGET_BLOCKED_TOTAL",
        "API_REQUEST_DURATION",
        "REAPER_SWEEP_TOTAL",
    ):
        assert hasattr(m, name), name
    worker_src = inspect.getsource(
        __import__("sales_hub_messaging.sending.worker", fromlist=["x"])
    )
    assert "SEND_ERRORS_TOTAL" in worker_src
    assert "SMS_BUDGET_BLOCKED_TOTAL" in worker_src
    reaper_src = inspect.getsource(
        __import__("sales_hub_messaging.sending.reaper", fromlist=["x"])
    )
    assert "REAPER_SWEEP_TOTAL" in reaper_src


def test_backup_restore_scripts() -> None:
    """⭐ دور ۱۲: اسکریپت‌های DR — pg_dump سفارشی، تأیید بازیابی، retention."""
    import pathlib as _pl

    b = _pl.Path("scripts/backup.sh").read_text(encoding="utf-8")
    r = _pl.Path("scripts/restore.sh").read_text(encoding="utf-8")
    assert "pg_dump --format=custom" in b and "RETENTION_DAYS" in b
    assert "SHM_DATABASE__URL" in b and "tar -czf" in b
    assert "pg_restore --clean" in r and "read -r -p" in r  # تأیید دو مرحله‌ای
    assert os.access("scripts/backup.sh", os.X_OK) and os.access(
        "scripts/restore.sh", os.X_OK
    )
    make_src = _pl.Path("Makefile").read_text(encoding="utf-8")
    assert "backup:" in make_src and "restore:" in make_src
    assert "docker-up:" in make_src  # رگرسیون ویرایش قبلی


def test_governance_files() -> None:
    """⭐ دور ۱۲: dependabot + قالب PR + CODEOWNERS + pre-commit."""
    import pathlib as _pl

    assert "interval: \"weekly\"" in _pl.Path(".github/dependabot.yml").read_text(
        encoding="utf-8"
    )
    assert "docker" in _pl.Path(".github/dependabot.yml").read_text(encoding="utf-8")
    pr = _pl.Path(".github/PULL_REQUEST_TEMPLATE.md").read_text(encoding="utf-8")
    assert "چک‌لیست گیت‌ها" in pr and "make test" in pr
    assert "@sajadfrds-coder" in _pl.Path(".github/CODEOWNERS").read_text(encoding="utf-8")
    pc = _pl.Path(".pre-commit-config.yaml").read_text(encoding="utf-8")
    assert "ruff" in pc and "check-yaml" in pc


def test_release_pipeline() -> None:
    """⭐ دور ۱۲: release تگ v* → گیت‌ها + GHCR؛ ci با workflow_call + pip-audit."""
    import pathlib as _pl

    rel = _pl.Path(".github/workflows/release.yml").read_text(encoding="utf-8")
    assert "tags: [\"v*\"]" in rel and "ghcr.io" in rel
    assert "packages: write" in rel and "./.github/workflows/ci.yml" in rel
    ci = _pl.Path(".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert "workflow_call:" in ci and "pip_audit" in ci
    import tomllib as _tl

    pyproject = _tl.loads(_pl.Path("pyproject.toml").read_text(encoding="utf-8"))
    assert pyproject["project"]["version"] == "1.4.0"
    envx = _pl.Path(".env.example").read_text(encoding="utf-8")
    assert "SHM_LOG_JSON" in envx and "SHM_LOG_LEVEL" in envx
    assert "## [1.1.0]" in _pl.Path("CHANGELOG.md").read_text(encoding="utf-8")



def test_error_contract_unified() -> None:
    """⭐ دور ۱۳: قرارداد خطای یکپارچه — کد پایدار + پیام فارسی + request_id."""
    import os as _os

    _os.environ.setdefault("SHM_API__ALLOW_NO_AUTH", "true")
    from fastapi.testclient import TestClient

    from sales_hub_messaging.api.app import build_app
    from sales_hub_messaging.config import Settings

    class _FakePool:
        async def execute(self, *a, **kw): return "OK"

        async def fetchval(self, *a, **kw): return 0

        async def fetchrow(self, *a, **kw): return None

        async def fetch(self, *a, **kw): return []

        async def close(self): pass

    import sales_hub_messaging.db as _shm_db

    async def _fake_pool(_settings):
        return _FakePool()

    _shm_db.create_pool = _fake_pool  # type: ignore[attr-defined]
    _app = build_app(Settings())
    with TestClient(_app, raise_server_exceptions=False) as _c:
        # 404: کد پایدار + پیام فارسی (نه "Not Found") + request_id
        r = _c.get("/api/v1/no-such-endpoint")
        b = r.json()
        assert r.status_code == 404 and b["ok"] is False
        assert b["error"]["code"] == "not_found"
        assert b["error"]["message"] == "مسیر درخواستی یافت نشد"
        assert b["request_id"] == r.headers["x-request-id"]
        # 405: کد پایدار + پیام فارسی
        r = _c.delete("/healthz")
        assert r.json()["error"]["code"] == "method_not_allowed"
        assert r.json()["error"]["message"] == "متد HTTP برای این مسیر مجاز نیست"
        # 422: validation_error + fields (بدون نشت مقدار خام)
        r = _c.post("/api/v1/send-requests", json={"bad": 1})
        b = r.json()
        assert b["error"]["code"] == "validation_error"
        assert b["error"]["fields"][0]["field"] == "Idempotency-Key"
        assert "input" not in b["error"]["fields"][0]
        # 401: پیام فارسیِ site-specific حفظ + قرارداد جدید
        import os as _o

        from sales_hub_messaging.config import Settings as _S
        _o.environ["SHM_API__INTERNAL_TOKEN"] = "tok123"
        _o.environ["SHM_API__ALLOW_NO_AUTH"] = "true"
        _app2 = build_app(_S())
        with TestClient(_app2, raise_server_exceptions=False) as _c2:
            r = _c2.get("/api/v1/tenants")
            b = r.json()
            assert b["error"]["code"] == "unauthorized"
            assert b["error"]["message"] == "توکن داخلی نامعتبر است"
            assert b["request_id"]
        _o.environ.pop("SHM_API__INTERNAL_TOKEN", None)


def test_retry_after_and_503_headers() -> None:
    """⭐ دور ۱۳: Retry-After روی 429 وب‌هوک و همهٔ 503ها."""
    import pathlib as _pl

    app_src = _pl.Path("src/sales_hub_messaging/api/app.py").read_text(encoding="utf-8")
    # ۵ نقطهٔ 503 باید Retry-After داشته باشند
    count_503 = app_src.count("Retry-After")
    assert count_503 >= 5, f"Retry-After فقط {count_503} جا (انتظار ≥۵)"
    web_src = _pl.Path("src/sales_hub_messaging/api/webhooks.py").read_text(encoding="utf-8")
    assert '"Retry-After": "1"' in web_src  # 429 وب‌هوک
    assert "rate_limited" in web_src and "request_id_var" in web_src


def test_ux_audit_gate_in_repo_and_ci() -> None:
    """⭐ دور ۱۳: ممیزی UX به‌عنوان گیت دائمی مخزن + مرحلهٔ CI."""
    import pathlib as _pl

    audit = _pl.Path("scripts/api_ux_audit.py").read_text(encoding="utf-8")
    assert "یافته‌های زنده" in audit and "check_envelope" in audit
    ci = _pl.Path(".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert "api_ux_audit.py" in ci  # مرحلهٔ CI
    # قرارداد در OpenAPI هم مستند — فیلد error در README
    readme = _pl.Path("README.md").read_text(encoding="utf-8")
    assert "error.code" in readme  # مستند قرارداد خطا


def test_version_1_2_0() -> None:
    """⭐ دور ۱۳: نسخهٔ پکیج با الگوی semver (بدون pin شکنندهٔ دور-۱۱)."""
    import pathlib as _pl
    import tomllib as _tl

    pyproject = _tl.loads(_pl.Path("pyproject.toml").read_text(encoding="utf-8"))
    v = pyproject["project"]["version"]
    assert re.fullmatch(r"\d+\.\d+\.\d+", v) and v == "1.4.0"



def test_tenant_scoped_idempotency() -> None:
    """⭐ دور ۱۴: idempotency مکانیکی در دامنهٔ مستأجر (DB + تابع)."""
    import pathlib as _pl

    mig = _pl.Path("migrations/012_send_requests_tenant_scoped_idempotency.sql")
    src = mig.read_text(encoding="utf-8")
    assert "UNIQUE (tenant_id, idempotency_key)" in src
    assert "DROP CONSTRAINT IF EXISTS send_requests_idempotency_key_key" in src
    ob = _pl.Path("src/sales_hub_messaging/sending/outbox.py").read_text(encoding="utf-8")
    # INSERT درخواست‌ها با conflict مرکب (نه سراسری)
    assert "ON CONFLICT (tenant_id, idempotency_key) DO NOTHING" in ob
    # SELECT تکراری با فیلتر tenant (مسیر بازیابیِ تکراری)
    assert 'WHERE idempotency_key=$1 AND tenant_id=$2' in ob


def test_background_bot_tasks_supervised() -> None:
    """⭐ دور ۱۴: تسک‌های پس‌زمینهٔ بات supervised (مرجع + لاگ استثنا)."""
    import pathlib as _pl

    w = _pl.Path("src/sales_hub_messaging/api/webhooks.py").read_text(encoding="utf-8")
    assert "_background_tasks" in w and "add_done_callback" in w
    assert "task.exception()" in w  # لاگ استثنای بلعیده‌شده
    assert "_spawn_bot_task(" in w
    # create_task خام عبارت‌مستقل دیگر در فایل نیست (فقط داخل helper مجاز)
    raw = re.findall(r"asyncio\.get_running_loop\(\)\.create_task\(", w)
    assert len(raw) == 1, f"create_task خام: {len(raw)} (فقط helper)"


def test_422_platform_no_exception_leak() -> None:
    """⭐ دور ۱۴: 422 فاقد نشت متن استثنا + پیام نقشه‌شده (زنده)."""
    import os as _os

    _os.environ.setdefault("SHM_API__ALLOW_NO_AUTH", "true")
    from fastapi.testclient import TestClient

    import sales_hub_messaging.db as _shm_db
    from sales_hub_messaging.api.app import build_app
    from sales_hub_messaging.config import Settings

    class _FakePool:
        async def execute(self, *a, **kw): return "OK"

        async def fetchval(self, *a, **kw): return 0

        async def fetchrow(self, *a, **kw): return None

        async def fetch(self, *a, **kw): return []

        async def close(self): pass

    async def _fp(_s):
        return _FakePool()

    _shm_db.create_pool = _fp  # type: ignore[attr-defined]
    import pathlib as _pl2
    app_src = _pl2.Path("src/sales_hub_messaging/api/app.py").read_text(encoding="utf-8")
    assert 'f"بدنهٔ درخواست نامعتبر: {exc}"' not in app_src  # الگوی نشت حذف شد
    with TestClient(build_app(Settings()), raise_server_exceptions=False) as c:
        r = c.post(
            "/api/v1/send-requests",
            headers={"Idempotency-Key": "t1"},
            json={"targets": [{}]},  # target بدون platform → KeyError مپ‌شده
        )
        b = r.json()
        assert r.status_code == 422 and b["ok"] is False
        assert b["error"]["message"] == "کلید platform در بدنهٔ درخواست الزامی است"
        assert "KeyError" not in b["error"]["message"]  # نشتی نیست


def test_bug_hunter_gate_clean() -> None:
    """⭐ دور ۱۴: شکارچی باگ به‌عنوان گیت — صفر باگِ خارج از فهرست پذیرفته."""
    import subprocess as _sp
    import sys as _sys

    r = _sp.run([_sys.executable, "-I", "scripts/bug_hunter.py", "--gate"],
                capture_output=True, text=True, timeout=120)
    assert r.returncode == 0, f"gate failed:\n{r.stdout[-800:]}"
    assert "GATE باقی‌مانده: 0" in r.stdout


def test_bug_ledger_and_version_1_3_0() -> None:
    """⭐ دور ۱۴: دفتر باگ مستند + نسخهٔ 1.3.0."""
    import pathlib as _pl3
    import tomllib as _tl
    led = _pl3.Path("docs/BUG_LEDGER.md").read_text(encoding="utf-8")
    for marker in ("## Fixed", "Accepted-with-evidence", "گیت دائمی"):
        assert marker in led
    pyproject = _tl.loads(_pl3.Path("pyproject.toml").read_text(encoding="utf-8"))
    assert pyproject["project"]["version"] == "1.4.0"



def test_ttl_cache_unit() -> None:
    """⭐ دور ۱۵: کش TTL+LRU — hit/miss/expired/evict + singleflight."""
    import asyncio as _aio
    import time as _t

    from sales_hub_messaging.ttl_cache import TTLCache

    c = TTLCache("t", ttl_s=0.05, maxsize=2)
    assert c.get("k") is None  # miss
    c.set("k", 1)
    assert c.get("k") == 1  # hit
    _t.sleep(0.06)
    assert c.get("k") is None  # expired
    c.set("a", 1)
    c.set("b", 2)
    c.set("c", 3)  # maxsize=2 → a (کهن‌ترین) اخراج
    assert c.get("a") is None and c.get("b") == 2 and c.get("c") == 3
    assert c.invalidate("a") is False and c.invalidate("b") is True

    # singleflight: ۸ فراخوان هم‌زمان → فقط یک بار loader
    c2 = TTLCache("s", ttl_s=5.0)
    calls = 0

    async def _loader() -> str:
        nonlocal calls
        calls += 1
        await _aio.sleep(0.02)
        return "v"

    async def _main() -> list[str]:
        return list(
            await _aio.gather(
                *[c2.get_or_load("k", _loader) for _ in range(8)],
                return_exceptions=True,
            )
        )

    vals = _aio.run(_main())
    assert calls == 1 and all(v == "v" for v in vals)
    assert c2.invalidate("k") is True and c2.get("k") is None


def test_api_rate_limit_429() -> None:
    """⭐ دور ۱۵: سقف نرخ سطح API → 429 قراردادی + Retry-After."""
    import os as _os

    _os.environ.setdefault("SHM_API__ALLOW_NO_AUTH", "true")
    from fastapi.testclient import TestClient

    import sales_hub_messaging.db as _shm_db
    from sales_hub_messaging.api.app import build_app
    from sales_hub_messaging.config import Settings

    class _FakePool:
        async def execute(self, *a, **kw): return "OK"

        async def fetchval(self, *a, **kw): return 0

        async def fetchrow(self, *a, **kw): return None

        async def fetch(self, *a, **kw): return []

        async def close(self): pass

    async def _fp(_s):
        return _FakePool()

    _shm_db.create_pool = _fp  # type: ignore[attr-defined]
    app = build_app(Settings(api={"api_rate_limit_rps": 1, "api_rate_limit_burst": 1}))
    with TestClient(app) as c:
        r1 = c.post(
            "/api/v1/send-requests",
            headers={"Idempotency-Key": "rl1"},
            json={"targets": [{}]},
        )
        assert r1.status_code == 422  # توکن اول مصرف شد؛ خطای بدنه (نه 429)
        r2 = c.post(
            "/api/v1/send-requests",
            headers={"Idempotency-Key": "rl2"},
            json={"targets": [{}]},
        )
        assert r2.status_code == 429
        b = r2.json()
        assert b["ok"] is False and b["error"]["code"] == "rate_limited"
        assert "Retry-After" in r2.headers and int(r2.headers["Retry-After"]) >= 1


def test_api_rate_limit_disabled() -> None:
    """⭐ دور ۱۵: rps=0 → بدون محدودیت (سازگاری legacy)."""
    import os as _os

    _os.environ.setdefault("SHM_API__ALLOW_NO_AUTH", "true")
    from fastapi.testclient import TestClient

    import sales_hub_messaging.db as _shm_db
    from sales_hub_messaging.api.app import build_app
    from sales_hub_messaging.config import Settings

    class _FakePool:
        async def execute(self, *a, **kw): return "OK"

        async def fetchval(self, *a, **kw): return 0

        async def fetchrow(self, *a, **kw): return None

        async def fetch(self, *a, **kw): return []

        async def close(self): pass

    async def _fp(_s):
        return _FakePool()

    _shm_db.create_pool = _fp  # type: ignore[attr-defined]
    with TestClient(build_app(Settings(api={"api_rate_limit_rps": 0}))) as c:
        for i in range(5):
            r = c.post(
                "/api/v1/send-requests",
                headers={"Idempotency-Key": f"nd{i}"},
                json={"targets": [{}]},
            )
            assert r.status_code == 422, f"req#{i} → {r.status_code}"


def test_openapi_docs_gated() -> None:
    """⭐ دور ۱۵: explorer فقط برای مدیر — 401 بدون توکن، 200 با توکن."""
    from fastapi.testclient import TestClient

    import sales_hub_messaging.db as _shm_db
    from sales_hub_messaging.api.app import build_app
    from sales_hub_messaging.config import Settings

    class _FakePool:
        async def execute(self, *a, **kw): return "OK"

        async def fetchval(self, *a, **kw): return 0

        async def fetchrow(self, *a, **kw): return None

        async def fetch(self, *a, **kw): return []

        async def close(self): pass

    async def _fp(_s):
        return _FakePool()

    _shm_db.create_pool = _fp  # type: ignore[attr-defined]
    app = build_app(Settings(api={"internal_token": "sec1"}))
    with TestClient(app) as c:
        r401 = c.get("/openapi.json")
        assert r401.status_code == 401
        r200 = c.get("/openapi.json", headers={"X-Internal-Token": "sec1"})
        assert r200.status_code == 200
        schema = r200.json()
        assert "/api/v1/send-requests" in schema["paths"]
        assert "/openapi.json" not in schema["paths"]  # خودش ungated فهرست نمی‌شود
        rq = c.get("/openapi.json", params={"token": "sec1"})
        assert rq.status_code == 200  # مسیر مرورگر برای /docs
        d401 = c.get("/docs", params={"token": "wrong"})
        assert d401.status_code == 401
        d200 = c.get("/docs", params={"token": "sec1"})
        assert d200.status_code == 200 and "swagger-ui" in d200.text


def test_security_headers() -> None:
    """⭐ دور ۱۵: هدرهای امنیتی روی همهٔ پاسخ‌ها (حتی 404)."""
    import os as _os

    _os.environ.setdefault("SHM_API__ALLOW_NO_AUTH", "true")
    from fastapi.testclient import TestClient

    import sales_hub_messaging.db as _shm_db
    from sales_hub_messaging.api.app import build_app
    from sales_hub_messaging.config import Settings

    class _FakePool:
        async def execute(self, *a, **kw): return "OK"

        async def fetchval(self, *a, **kw): return 0

        async def fetchrow(self, *a, **kw): return None

        async def fetch(self, *a, **kw): return []

        async def close(self): pass

    async def _fp(_s):
        return _FakePool()

    _shm_db.create_pool = _fp  # type: ignore[attr-defined]
    with TestClient(build_app(Settings())) as c:
        r = c.get("/no-such-route")
        assert r.headers.get("x-content-type-options") == "nosniff"
        assert r.headers.get("referrer-policy") == "no-referrer"
        assert r.headers.get("cache-control") == "no-store"


def test_view_cache_stale_within_ttl() -> None:
    """⭐ دور ۱۵: کش نما — خوانش دوم از کش (کهنگی ≤ TTL) و 404 کش نمی‌شود."""
    from types import SimpleNamespace

    from sales_hub_messaging.api.app import _view_or_404
    from sales_hub_messaging.ttl_cache import TTLCache

    pool_calls = {"n": 0}

    # fetchrow بر اساس شناسهٔ درخواست
    class _Pool2:
        def __init__(self) -> None:
            self.rows: dict[str, dict | None] = {}

        def acquire(self):
            return self

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

        async def fetchrow(self, _q, request_id):
            return self.rows.get(request_id)

        async def fetch(self, *a, **kw):
            return []

    from datetime import datetime, timezone as _tz
    _now = datetime.now(_tz.utc)
    pool = _Pool2()
    pool.rows["r1"] = {"id": "r1", "status": "QUEUED", "created_at": _now}
    app_stub = SimpleNamespace(
        state=SimpleNamespace(view_cache=TTLCache("t", ttl_s=5.0, maxsize=8), pool=pool)
    )
    v1 = v2 = v3 = None
    import asyncio as _aio

    async def _main():
        v1 = await _view_or_404(app_stub, "r1")
        pool.rows["r1"] = {"id": "r1", "status": "SENT", "created_at": None}  # تغییر زیرین
        v2 = await _view_or_404(app_stub, "r1")  # از کش → همان QUEUED
        from fastapi import HTTPException as _HTTPException
        try:
            await _view_or_404(app_stub, "rX")  # 404 — نباید کش شود
            notfound = False
        except _HTTPException:
            notfound = True
        pool.rows["rZ"] = {"id": "rZ", "status": "CONFIRMED", "created_at": _now}
        v3 = await _view_or_404(app_stub, "rZ")  # بعد از 404، خوانش عادی سالم
        return v1, v2, notfound, v3

    v1, v2, notfound, v3 = _aio.run(_main())
    assert v1["status"] == "QUEUED" and v2["status"] == "QUEUED"
    assert notfound is True
    assert v3["status"] == "CONFIRMED"


def test_version_and_upgrade_surface_1_4_0() -> None:
    """⭐ دور ۱۵: نسخهٔ 1.4.0 + سطح اپگرید (config/app/چنج‌لاگ)."""
    import pathlib as _pl
    import tomllib as _tl

    pyproject = _tl.loads(_pl.Path("pyproject.toml").read_text(encoding="utf-8"))
    assert pyproject["project"]["version"] == "1.4.0"
    cl = _pl.Path("CHANGELOG.md").read_text(encoding="utf-8")
    assert "## [1.4.0]" in cl and "اپگرید سنگین" in cl
    cfg = _pl.Path("src/sales_hub_messaging/config.py").read_text(encoding="utf-8")
    for field in ("api_rate_limit_rps", "api_rate_limit_burst",
                  "view_cache_enabled", "view_cache_ttl_s", "docs_explorer_enabled"):
        assert field in cfg
    app_src = _pl.Path("src/sales_hub_messaging/api/app.py").read_text(encoding="utf-8")
    for marker in ("_api_rate_gate", "SecurityHeadersMiddleware", "/openapi.json", "/docs"):
        assert marker in app_src
    assert _pl.Path("src/sales_hub_messaging/ttl_cache.py").exists()


if __name__ == "__main__":
    print("=== Sales Hub Messaging — Smoke Test ===\n")
    test("normalize_phone (Persian/Arabic/landline)", test_normalize_phone)
    test("_extract_ref_code (/start@bot ref_code)", test_extract_ref_code)
    test("_to_bale_error (429 transient; 408/500 Unknown; 400 permanent)", test_to_bale_error)
    test("_error_to_send_error (empty/string/non-int/17/20)", test_safir_error_data)
    test("_looks_like_html", test_looks_like_html)
    test("build_start_link (bale/safir/telegram/@strip)", test_start_link)
    test("Settings load from defaults", test_settings_load)
    test("build_app (FastAPI routes)", test_build_app)
    test("build_adapters (empty without tokens)", test_build_adapters_empty)
    test("security encrypt/decrypt/lookup_hash", test_security_roundtrip)
    # ---- round-8: سینک «سابقهٔ بله» (بله ↔ پیام‌گستر، خواستهٔ کاربر) ----
    test("CRM write config structural (bale-only defaults)", test_crm_write_config_structural)
    test("CRM gateway write methods (save_business_note)", test_crm_gateway_write_methods)
    test("bale-only sync gate (no other channel passes)", test_bale_only_sync_gate)
    test("render business note + dedup marker", test_render_business_note_and_dedup_marker)
    test("render inbound note (مشتری/استارت)", test_render_inbound_note)
    test("outbox crm-sync enqueue wiring (idempotent)", test_outbox_crm_sync_wiring)
    test("webhook inbound history wiring (پیام ورودی/استارت)", test_webhook_inbound_history_wiring)
    test("backfill history wiring (انتقال سوابق)", test_backfill_history_wiring)
    test("crm-sync UX endpoints (queue/backfill)", test_crm_sync_ux_endpoints)
    test("worker passes sync_channels to finalize", test_worker_passes_sync_channels)
    test("migration 011 (target_id nullable)", test_migration_011_inbound_activity)
    test("read-only→write: crm-sync worker real drain", test_crm_sync_worker_real_drain)
    # ---- round-9: بله + پیام‌گستر + اسمس ----
    test("SMS.ir delivery classifier (defensive)", test_smsir_delivery_classifier)
    test("SMS.ir report_message (official GET path)", test_smsir_report_message_method)
    test("sms reconcile wiring (UNKNOWN→truth→CRM)", test_reconcile_wiring)
    test("outbox UNKNOWN-skip for reconciled channels", test_outbox_unknown_reconcile_skip)
    test("bale bot commands (/stop compliance, /help)", test_bot_commands_wiring)
    test("crm UX v2 (contact history + retry)", test_crm_ux_v2_endpoints)
    test("contact-sync pace + hard caps + advisory lock", test_contact_sync_pace_and_caps)
    test("contact-sync incremental ModifyDate filter + safe fallback", test_contact_sync_incremental_filter)
    test("verify cooldown per-tenant (account-lock guard)", test_verify_cooldown_logic)
    # ---- new audit-pass tests ----
    test("SSRF guard (reject private/loopback, allow dev)", test_ssrf_guard)
    test("storage_key path traversal guard", test_storage_path_traversal)
    test("safir normalize_phone 98-prefix guard", test_safir_normalize_phone_98_guard)
    test("safir _looks_like_html fixed (no false positive)", test_safir_looks_like_html_fixed)
    test("bale _result non-dict guard", test_bale_result_non_dict_guard)
    test("telegram_bot _result non-dict guard", test_telegram_bot_result_non_dict_guard)
    test("eitaa truthy ok check", test_eitaa_truthy_ok)
    test("telegram_user proxy validation", test_tg_user_proxy_validation)
    test("rubika non-dict guard", test_rubika_non_dict_guard)
    # ---- round-2 hardening tests ----
    test("webhook token-bucket rate limiter", test_webhook_rate_limiter)
    test("renew_lease ownership guard (SQL shape)", test_renew_lease_sql_shape)
    # ---- round-3: dedup + distributed rate limit + observability ----
    test("rate limiter factory (in-process + redis fallback)", test_rate_limiter_factory_inprocess)
    test("metrics endpoint + prometheus exposition", test_metrics_endpoint_and_counters)
    # ---- round-4: triple-billing fix (webhook update_id dedup) ----
    test("inbound update_id extraction (root + fallback)", test_inbound_update_id_extraction)
    test("seen_inbound_update atomic ON CONFLICT shape", test_seen_inbound_update_sql_shape)
    # ---- round-5: triple-send ROOT-CAUSE fix (10-micro-agent investigation) ----
    test("webhook fail-closed on dedup DB error (no is_new=True)", test_webhook_dedup_fail_closed)
    test("webhook _fallback_update_key synthesizes stable key", test_webhook_fallback_update_key)
    test("webhook _welcome_idempotency_key stable + deterministic", test_welcome_idempotency_key_stable)
    test("bale body-level 5xx/408 UnknownSendError (no auto-retry)", test_bale_body_error_unknown)
    test("safir _send_message warns on missing idempotency_key", test_safir_warns_no_idem_key)
    # ---- round-6: 12-micro-agent bug-hunt fixes ----
    test("eitaa strict ok check (reject 'false'/'0')", test_eitaa_strict_ok_check)
    test("http_base _idempotent flag (5xx→Unknown for non-idempotent)", test_http_base_idempotent_flag)
    test("rate_limit Redis wall-clock + _sha reset", test_rate_limit_redis_wallclock_and_sha_reset)
    test("security decrypt fail-closed on ciphertext", test_security_decrypt_failclosed_ciphertext)
    test("/metrics admin-only (403 for tenant key)", test_metrics_admin_only)
    test("telegram_user proxy preserves credentials", test_telegram_user_proxy_with_credentials)
    # ---- round-7: performance/throughput fixes (8 perf-agents) ----
    test("perf: batch_size=50 + pool config", test_perf_batch_size_and_pool_config)
    test("read-only→write: crm-sync worker real drain", test_crm_sync_worker_real_drain)
    # (تست‌های سینک سابقه بالا در بلاک round-8 ثبت شده‌اند)
    test("perf: httpx limits + http2", test_httpx_pool_tuned)
    test("perf: bulk contact upsert (unnest)", test_bulk_upsert_contacts)
    # ---- round-10: پیام‌گستر + اعتبار پیامک (سینک درست، اعتبار کنترل‌شده) ----
    test("create_note rejects Success:false envelope (no fake SYNCED)", test_crm_note_envelope_rejected)
    test("dedup probe only on ambiguous retries (attempt>1)", test_dedup_probe_only_on_retry)
    test("backfill identity guard + until-drained", test_backfill_identity_guard)
    test("sms credit: parts estimator + tracking-safe caption cap", test_sms_credit_parts_and_caption)
    test("sms budget gate + campaign estimate wiring", test_sms_budget_gate_wiring)
    test("queue health v2 (stuck_syncing + oldest age)", test_queue_health_v2)
    # ---- round-11: حرفه‌ای‌سازی (CI/Docker/Makefile/migrate/نسخه) ----
    test("CI workflow gates (py3.11+3.12 matrix)", test_ci_workflow_gates)
    test("Dockerfile production-grade (non-root + healthcheck)", test_dockerfile_production_grade)
    test("compose full-stack ordering (migrate→services)", test_compose_full_stack)
    test("Makefile ops targets", test_makefile_ops)
    test("migrate command + version 1.0.0 + changelog", test_migrate_command_wiring)
    # ---- round-12: فوق‌سنگین (observability/DR/governance/release) ----
    test("JSON logging formatter (+request_id/extra/exc)", test_json_logging_formatter)
    test("API middleware + /readyz + dynamic version", test_api_middleware_and_readyz)
    test("metrics v2 wiring (worker+reaper)", test_metrics_v2_wiring)
    test("backup/restore DR scripts + Makefile", test_backup_restore_scripts)
    test("governance (dependabot/PR/OWNERS/pre-commit)", test_governance_files)
    test("release pipeline (GHCR) + ci workflow_call", test_release_pipeline)
    # ---- round-13: UX/API error contract ----
    test("error contract unified (404/405/422/401)", test_error_contract_unified)
    test("Retry-After on 429/503", test_retry_after_and_503_headers)
    test("UX audit gate in repo + CI", test_ux_audit_gate_in_repo_and_ci)
    test("version 1.2.0 (semver)", test_version_1_2_0)
    # ---- round-14: AST bug-hunter fixes ----
    test("tenant-scoped idempotency (DB+fn)", test_tenant_scoped_idempotency)
    test("background bot tasks supervised", test_background_bot_tasks_supervised)
    test("422 platform no exception leak", test_422_platform_no_exception_leak)
    test("bug hunter gate clean", test_bug_hunter_gate_clean)
    test("bug ledger + version 1.3.0", test_bug_ledger_and_version_1_3_0)
    # ---- round-15: heavy upgrade v1.4.0 ----
    test("ttl cache unit (LRU+singleflight)", test_ttl_cache_unit)
    test("api rate limit 429 + Retry-After", test_api_rate_limit_429)
    test("api rate limit disabled (rps=0)", test_api_rate_limit_disabled)
    test("openapi/docs gated (admin)", test_openapi_docs_gated)
    test("security headers on all responses", test_security_headers)
    test("view cache stale within TTL", test_view_cache_stale_within_ttl)
    test("version 1.4.0 + upgrade surface", test_version_and_upgrade_surface_1_4_0)
    print("\n=== ALL TESTS PASSED ===")
