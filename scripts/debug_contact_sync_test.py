"""دیباگ عملکردی: منطق سینک افزایشی + fallback را واقعاً اجرا می‌کند (نه فقط
چکِ وجود رشته در سورس). با fake gateway/pool/resolver، _sync_inner را در
چهار سناریو می‌سنجد.

اجرای مستقیم:
    PYTHONPATH=src python3 scripts/debug_contact_sync_test.py
"""

from __future__ import annotations

import asyncio
import sys
from typing import Any

from sales_hub_messaging.crm.payamgostar_rest import PersonPage
from sales_hub_messaging.crm_sync import contacts as cs
from sales_hub_messaging.crm_sync.contacts import ContactSyncService
from sales_hub_messaging.domain.ports import CrmError

# ------------------------------- fakes --------------------------------------


class FakeGateway:
    """فراخوانی‌های find_persons را ثبت می‌کند و بر اساس queries رفتار می‌کند."""

    def __init__(self) -> None:
        self.calls: list[tuple[int, Any]] = []  # (page_number, queries)
        self.pages: dict[int, PersonPage] = {}
        self.reject_filter = False  # اگر True، روی فراخوانیِ دارای queries خطا بده
        self.reject_with_auth = False

    async def find_persons(
        self, *, page_number: int = 1, page_size: int = 50, queries=None
    ) -> PersonPage:
        self.calls.append((page_number, queries))
        if queries is not None and self.reject_with_auth:
            raise CrmError(
                "crm_invalid_credentials", "bad creds (test)", transient=False
            )
        if queries is not None and self.reject_filter:
            raise CrmError(
                "crm_person_bad_payload", "filter not supported (test)", transient=False
            )
        return self.pages.get(page_number, PersonPage(items=[], total=0, page_number=page_number))


class FakePool:
    """fetchval برای start_run/watermark، execute برای finish_run."""

    def __init__(self, watermark: str = "") -> None:
        self._watermark = watermark
        self.executes: list[str] = []

    async def fetchval(self, sql, *args):
        if "MAX(crm_modify_date)" in sql:
            return self._watermark or None
        if "RETURNING id" in sql:  # _start_run
            return "run-1"
        return None

    async def execute(self, sql, *args):
        self.executes.append(sql)


class FakeResolver:
    def __init__(self, gw: FakeGateway) -> None:
        self._gw = gw

    async def get(self, tenant_id: str) -> Any:
        return self._gw


def _patch_upsert(monkey: dict[str, int]) -> None:
    """store.upsert_crm_contacts_bulk را در فضای نامِ contacts جایگزین می‌کند."""

    async def _fake(pool, tenant_id, contacts):
        monkey["n"] = monkey.get("n", 0) + len(contacts)
        return len(contacts)

    cs.store.upsert_crm_contacts_bulk = _fake


def _person(pid: str) -> dict[str, Any]:
    return {
        "CrmId": pid,
        "FirstName": "n",
        "LastName": str(pid),
        "PhoneContacts": [],
        "ModifyDate": "2026-12-15T10:00:00",
    }


# ------------------------------- scenarios ----------------------------------


async def scenario_incremental_one_new_page() -> None:
    """watermark موجود + فیلتر پذیرفته → فقط ۱ فراخوانی با فیلتر."""
    gw = FakeGateway()
    gw.pages = {1: PersonPage(items=[_person("p1")], total=1, page_number=1)}
    pool = FakePool(watermark="2026-12-01T00:00:00")
    upsert = {}
    _patch_upsert(upsert)
    svc = ContactSyncService(pool, FakeResolver(gw))

    res = await svc._sync_inner("t1", max_contacts=100, page_size=50, pace_s=0)

    assert len(gw.calls) == 1, f"expected 1 call, got {len(gw.calls)}: {gw.calls}"
    pg, q = gw.calls[0]
    assert pg == 1 and q is not None and q[0]["Field"] == "ModifyDate", gw.calls
    assert res["incremental"] is True, res
    assert res["contacts_upserted"] == 1, res
    assert res["pages_fetched"] == 1, res
    print("  PASS  incremental: 1 new contact → 1 filtered call")


async def scenario_no_new_contacts() -> None:
    """هیچ مخاطب جدیدی نیست → فیلتر، صفحهٔ خالی → ۱ فراخوانی (به‌جای ۴۰)."""
    gw = FakeGateway()
    gw.pages = {1: PersonPage(items=[], total=0, page_number=1)}
    pool = FakePool(watermark="2026-12-15T10:00:00")
    _patch_upsert({})
    svc = ContactSyncService(pool, FakeResolver(gw))

    res = await svc._sync_inner("t1", max_contacts=2000, page_size=50, pace_s=0)

    assert len(gw.calls) == 1, gw.calls
    assert gw.calls[0][1] is not None, "should use filter"
    assert res["contacts_upserted"] == 0, res
    assert res["incremental"] is True, res
    print("  PASS  incremental: no new contacts → 1 call (not 40-page full pull)")


async def scenario_fallback_on_filter_rejected() -> None:
    """پیام‌گستر فیلتر را رد کرد → fallback به full pull (queries=None)."""
    gw = FakeGateway()
    gw.reject_filter = True  # فراخوانیِ دارای queries خطا می‌دهد
    gw.pages = {1: PersonPage(items=[_person("p1"), _person("p2")], total=2, page_number=1)}
    pool = FakePool(watermark="2026-12-01T00:00:00")
    _patch_upsert({})
    svc = ContactSyncService(pool, FakeResolver(gw))

    res = await svc._sync_inner("t1", max_contacts=100, page_size=50, pace_s=0)

    # دو فراخوانی: صفحهٔ ۱ با فیلتر (خطا) → صفحهٔ ۱ بدون فیلتر (fallback)
    assert len(gw.calls) == 2, gw.calls
    assert gw.calls[0][1] is not None, "first call must use filter"
    assert gw.calls[1][1] is None, "fallback call must have no filter"
    assert res["incremental"] is False, res  # filter_disabled
    assert res["contacts_upserted"] == 2, res
    print("  PASS  fallback: filter rejected → full-pull retry, incremental=False")


async def scenario_auth_error_no_fallback() -> None:
    """خطای auth نباید fallback بخورد (خطر قفل حساب) — مستقیماً propagate."""
    gw = FakeGateway()
    gw.reject_with_auth = True
    pool = FakePool(watermark="2026-12-01T00:00:00")
    _patch_upsert({})
    svc = ContactSyncService(pool, FakeResolver(gw))

    raised = False
    try:
        await svc._sync_inner("t1", max_contacts=100, page_size=50, pace_s=0)
    except CrmError as exc:
        raised = True
        assert exc.code == "crm_invalid_credentials", exc
    assert raised, "auth error must propagate (not fall back to full pull)"
    # فقط ۱ فراخوانی (با فیلتر)؛ fallback یک فراخوانیِ اضافیِ auth نزده است
    assert len(gw.calls) == 1, f"auth must not trigger extra call: {gw.calls}"
    print("  PASS  auth error propagates immediately (no fallback, no extra auth)")


async def scenario_first_sync_no_watermark() -> None:
    """اولین سینک (بدون watermark) → بدون فیلتر، full pull."""
    gw = FakeGateway()
    gw.pages = {
        1: PersonPage(items=[_person(f"p{i}") for i in range(3)], total=3, page_number=1),
        2: PersonPage(items=[], total=3, page_number=2),
    }
    pool = FakePool(watermark="")  # هیچ مخاطب قبلی
    _patch_upsert({})
    svc = ContactSyncService(pool, FakeResolver(gw))

    res = await svc._sync_inner("t1", max_contacts=100, page_size=50, pace_s=0)

    assert gw.calls[0][1] is None, f"no watermark → no filter, got {gw.calls}"
    assert res["contacts_upserted"] == 3, res
    print("  PASS  first sync (no watermark) → full pull, no filter")


async def scenario_page_cap_when_filter_silently_ignored() -> None:
    """سقف سخت صفحه: حتی اگر پیام‌گستر فیلتر را سایلنت نادیده بگیرد (همه را
    برگرداند)، سینک در HARD_MAX_PAGES_PER_CALL متوقف می‌شود — نه ۴۰ صفحه."""
    gw = FakeGateway()
    # شبیه‌سازیِ «فیلتر نادیده گرفته شد»: سرور با وجود queries، ۱۲ صفحهٔ پُر
    # برمی‌گرداند (بیشتر از سقف ۱۰). persons همه ModifyDate قدیمی دارند.
    gw.pages = {
        p: PersonPage(items=[_person(f"p{p}-{i}") for i in range(50)], total=600, page_number=p)
        for p in range(1, 13)
    }
    pool = FakePool(watermark="2026-12-01T00:00:00")  # watermark موجود → فیلتر ارسال می‌شود
    _patch_upsert({})
    svc = ContactSyncService(pool, FakeResolver(gw))

    res = await svc._sync_inner("t1", max_contacts=2000, page_size=50, pace_s=0)

    cap = cs.HARD_MAX_PAGES_PER_CALL
    assert len(gw.calls) == cap, f"must stop at {cap} pages, got {len(gw.calls)}: {gw.calls}"
    assert res["pages_fetched"] == cap, res
    assert res["pages_capped"] is True, res
    # صفحهٔ (cap+1) هرگز فراخوانی نشده
    assert all(c[0] <= cap for c in gw.calls), gw.calls
    print(f"  PASS  page-cap: filter silently ignored → stopped at {cap} pages (not 40)")


async def main() -> int:
    failures = 0
    for fn in (
        scenario_incremental_one_new_page,
        scenario_no_new_contacts,
        scenario_fallback_on_filter_rejected,
        scenario_auth_error_no_fallback,
        scenario_first_sync_no_watermark,
        scenario_page_cap_when_filter_silently_ignored,
    ):
        try:
            await fn()
        except AssertionError as exc:
            failures += 1
            print(f"  FAIL  {fn.__name__}: {exc}")
        except Exception as exc:  # noqa: BLE001
            failures += 1
            print(f"  ERROR {fn.__name__}: {type(exc).__name__}: {exc}")
    print()
    print("=== ALL FUNCTIONAL TESTS PASSED ===" if not failures else f"=== {failures} FAILED ===")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
