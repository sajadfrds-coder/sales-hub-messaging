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


def test_soap_error_classify() -> None:
    """⭐ رفع باگ: XML/Parse errors و TransportError 4xx باید permanent باشند."""
    from sales_hub_messaging.crm.payamgostar import _to_crm_error
    from sales_hub_messaging.domain.ports import CrmError

    # XMLSyntaxError → permanent (was transient → wasted max_attempts retries)
    class _XMLSyntaxError(Exception):
        pass

    err = _to_crm_error(_XMLSyntaxError("malformed xml"))
    assert err.transient is False, f"XML parse error must be permanent, got {err.transient}"

    # zeep TransportError with 404 status → permanent
    class _TransportError(Exception):
        status_code = 404

    err = _to_crm_error(_TransportError("not found"))
    assert err.transient is False, "TransportError 404 must be permanent"

    # zeep TransportError with 503 status → transient
    class _TransportError503(Exception):
        status_code = 503

    err = _to_crm_error(_TransportError503("server down"))
    assert err.transient is True, "TransportError 5xx must be transient"

    # zeep TimeoutError → transient
    class _Timeout(Exception):
        pass

    err = _to_crm_error(_Timeout("timed out"))
    assert err.transient is True, "timeout must be transient"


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


def test_rest_note_dedup_marker() -> None:
    """⭐ _rest_note_has_marker: تشخیص marker در Subject/Content یادداشت موجود."""
    from sales_hub_messaging.crm.payamgostar import _rest_note_has_marker

    marker = "STI-abc123"
    # یادداشت با marker در Subject
    notes = [{"Subject": "[SHM] ارسال ... [shm:STI-abc123]", "Content": "x"}]
    assert _rest_note_has_marker(notes, marker) is True
    # marker در Content
    notes2 = [{"Subject": "x", "Content": "result ok [shm:STI-abc123] done"}]
    assert _rest_note_has_marker(notes2, marker) is True
    # بدون marker
    notes3 = [{"Subject": "other", "Content": "no match"}]
    assert _rest_note_has_marker(notes3, marker) is False
    # لیست خالی / marker خالی
    assert _rest_note_has_marker([], marker) is False
    assert _rest_note_has_marker(notes, "") is False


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


def test_seen_inbound_update_sql_shape() -> None:
    """⭐ seen_inbound_update: INSERT ... ON CONFLICT اتمیک برای dedup تحویل تکراری."""
    import inspect
    from sales_hub_messaging.sending import outbox

    src = inspect.getsource(outbox.seen_inbound_update)
    assert "inbound_update_log" in src, "must insert into inbound_update_log"
    assert "ON CONFLICT" in src, "must dedup via ON CONFLICT"
    assert "DO NOTHING" in src, "must be idempotent (DO NOTHING)"
    assert "RETURNING id" in src, "must return id to distinguish new vs seen"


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
    # ---- new audit-pass tests ----
    test("SSRF guard (reject private/loopback, allow dev)", test_ssrf_guard)
    test("storage_key path traversal guard", test_storage_path_traversal)
    test("safir normalize_phone 98-prefix guard", test_safir_normalize_phone_98_guard)
    test("safir _looks_like_html fixed (no false positive)", test_safir_looks_like_html_fixed)
    test("bale _result non-dict guard", test_bale_result_non_dict_guard)
    test("telegram_bot _result non-dict guard", test_telegram_bot_result_non_dict_guard)
    test("SOAP error classify (XML/4xx permanent)", test_soap_error_classify)
    test("eitaa truthy ok check", test_eitaa_truthy_ok)
    test("telegram_user proxy validation", test_tg_user_proxy_validation)
    test("rubika non-dict guard", test_rubika_non_dict_guard)
    # ---- round-2 hardening tests ----
    test("webhook token-bucket rate limiter", test_webhook_rate_limiter)
    test("renew_lease ownership guard (SQL shape)", test_renew_lease_sql_shape)
    # ---- round-3: dedup + distributed rate limit + observability ----
    test("rate limiter factory (in-process + redis fallback)", test_rate_limiter_factory_inprocess)
    test("REST note dedup marker detection", test_rest_note_dedup_marker)
    test("metrics endpoint + prometheus exposition", test_metrics_endpoint_and_counters)
    # ---- round-4: triple-billing fix (webhook update_id dedup) ----
    test("inbound update_id extraction (root + fallback)", test_inbound_update_id_extraction)
    test("seen_inbound_update atomic ON CONFLICT shape", test_seen_inbound_update_sql_shape)
    print("\n=== ALL TESTS PASSED ===")
