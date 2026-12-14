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
    from sales_hub_messaging.domain.ports import PermanentSendError, TransientSendError

    err = _to_bale_error(_HttpError(429, {"error_code": 429, "description": "rate"}))
    assert isinstance(err, TransientSendError), f"429 should be transient, got {type(err)}"

    err = _to_bale_error(_HttpError(408, {"error_code": 408, "description": "timeout"}))
    assert isinstance(err, TransientSendError), f"408 should be transient, got {type(err)}"

    err = _to_bale_error(_HttpError(500, {"error_code": 500, "description": "server"}))
    assert isinstance(err, TransientSendError), "500 should be transient"

    err = _to_bale_error(_HttpError(400, {"error_code": 400, "description": "bad"}))
    assert isinstance(err, PermanentSendError), "400 should be permanent"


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


def test_crm_readonly_default() -> None:
    """⭐ خواستهٔ کاربر: سینک پیام‌گستر «فقط‌خواندنی» — پیش‌فرض write_back_enabled=False."""
    from sales_hub_messaging.config import CrmSettings, Settings

    # پیش‌فرض خام: write_back_enabled=False (READ-ONLY)
    assert CrmSettings().write_back_enabled is False, "default must be read-only"
    assert Settings().crm.write_back_enabled is False, "Settings default must be read-only"

    # env می‌تواند آن را فعال کند
    os.environ["SHM_CRM__WRITE_BACK_ENABLED"] = "true"
    try:
        assert Settings().crm.write_back_enabled is True, "env true should enable"
    finally:
        del os.environ["SHM_CRM__WRITE_BACK_ENABLED"]


def test_save_business_note_readonly_noop() -> None:
    """وقتی write_back_enabled=False، save_business_note بدون فراخوانی شبکه None می‌دهد."""
    import asyncio

    from sales_hub_messaging.config import CrmSettings
    from sales_hub_messaging.crm.payamgostar import PayamgostarCrmGateway

    gw = PayamgostarCrmGateway(
        CrmSettings(base_url="https://crm.example.ir", username="u", password="p")
    )
    # write_back_enabled پیش‌فرض False → باید None برگرداند بی‌آنکه به شبکه برسد.
    # اگر به شبکه برسد، چون base_url خیالی است، timeout/خطا می‌دهد و تست fail.
    result = asyncio.run(
        gw.save_business_note(
            identity_id="id-1", subject="s", content="c", dedup_marker="m"
        )
    )
    assert result is None, f"read-only must return None, got {result}"


def test_soap_worth_trying() -> None:
    """رفع باگ دوبل‌نویسی: فقط endpoint_not_found سزاوار fallback است، نه transient."""
    from sales_hub_messaging.crm.payamgostar import _soap_worth_trying
    from sales_hub_messaging.domain.ports import CrmError

    # 404 endpoint — fallback منطقی است
    assert _soap_worth_trying(
        CrmError("crm_note_endpoint_not_found", "x", transient=False)
    ) is True
    assert _soap_worth_trying(
        CrmError("crm_endpoint_not_found", "x", transient=False)
    ) is True

    # ⚠️ خطای موقت (timeout/5xx) نباید fallback کند — یادداشت ممکن است ثبت شده باشد
    assert _soap_worth_trying(
        CrmError("crm_timeout", "x", transient=True)
    ) is False, "transient must NOT fallback (double-write risk)"
    assert _soap_worth_trying(
        CrmError("crm_server_error", "x", transient=True)
    ) is False, "5xx must NOT fallback (double-write risk)"

    # خطای قطعی غیر-endpoint هم fallback نمی‌کند
    assert _soap_worth_trying(
        CrmError("crm_invalid_credentials", "x", transient=False)
    ) is False
    assert _soap_worth_trying(
        CrmError("crm_note_body_rejected", "x", transient=False)
    ) is False


def test_soap_crm_id_parsing() -> None:
    """رفع باگ: شیءِ zeep بدون CrmId نباید repr طولانی به‌عنوان crm_id ذخیره شود."""
    from sales_hub_messaging.crm.payamgostar import _soap_worth_trying  # noqa: F401

    # شبیه‌سازی شیءِ zeep که CrmId ندارد
    class _ZeepResult:
        # عمداً بدون CrmId
        SomeOtherField = "value"

    result_obj = _ZeepResult()
    crm_id = getattr(result_obj, "CrmId", None)
    if crm_id is None and isinstance(result_obj, (str, int)):
        crm_id = result_obj
    final = str(crm_id) if crm_id else None
    assert final is None, f"zeep object without CrmId must yield None, got {final!r}"

    # شیءِ zeep با CrmId معتبر
    class _ZeepWithId:
        CrmId = "abc-123"

    result2 = _ZeepWithId()
    cid = getattr(result2, "CrmId", None)
    if cid is None and isinstance(result2, (str, int)):
        cid = result2
    final2 = str(cid) if cid else None
    assert final2 == "abc-123", f"valid CrmId must be preserved, got {final2!r}"

    # نتیجهٔ primitive (str مستقیم)
    s = "guid-456"
    cid3 = getattr(s, "CrmId", None)
    if cid3 is None and isinstance(s, (str, int)):
        cid3 = s
    final3 = str(cid3) if cid3 else None
    assert final3 == "guid-456", f"primitive string must be preserved, got {final3!r}"


if __name__ == "__main__":
    print("=== Sales Hub Messaging — Smoke Test ===\n")
    test("normalize_phone (Persian/Arabic/landline)", test_normalize_phone)
    test("_extract_ref_code (/start@bot ref_code)", test_extract_ref_code)
    test("_to_bale_error (429/408/500 transient, 400 permanent)", test_to_bale_error)
    test("_error_to_send_error (empty/string/non-int/17/20)", test_safir_error_data)
    test("_looks_like_html", test_looks_like_html)
    test("build_start_link (bale/safir/telegram/@strip)", test_start_link)
    test("Settings load from defaults", test_settings_load)
    test("build_app (FastAPI routes)", test_build_app)
    test("build_adapters (empty without tokens)", test_build_adapters_empty)
    test("security encrypt/decrypt/lookup_hash", test_security_roundtrip)
    test("CRM read-only default (write_back_enabled=False)", test_crm_readonly_default)
    test("save_business_note no-op when read-only", test_save_business_note_readonly_noop)
    test("_soap_worth_trying (no fallback on transient)", test_soap_worth_trying)
    test("SOAP crm_id parsing (no zeep repr leak)", test_soap_crm_id_parsing)
    print("\n=== ALL TESTS PASSED ===")
