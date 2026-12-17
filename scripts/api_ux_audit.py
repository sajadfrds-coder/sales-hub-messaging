"""ممیزی زندهٔ UX API — نسخهٔ دور ۱۳: راستی‌آزمایی قرارداد جدید.

خروجی مورد انتظار: «یافته‌های زنده: 0» — هر یافته یعنی رگرسیون قرارداد خطا.
"""
import os
import sys

sys.path.insert(0, "/home/z/my-project/sales-hub-messaging/src")
os.environ.setdefault(
    "SHM_SECURITY__MASTER_KEY", "ZmDfcTF7_60GrrY167zsiPd67pEvs0aGOv2oasOM1Pg="
)

import json

from fastapi.testclient import TestClient


class FakePool:
    async def execute(self, *a, **kw): return "OK"

    async def fetchval(self, *a, **kw): return 0

    async def fetchrow(self, *a, **kw): return None

    async def fetch(self, *a, **kw): return []

    async def close(self): pass


def build(env: dict[str, str]):
    for k in list(os.environ):
        if k.startswith("SHM_"):
            del os.environ[k]
    os.environ.update(env)
    os.environ.setdefault("SHM_API__ALLOW_NO_AUTH", "true")
    import sales_hub_messaging.db as shm_db
    from sales_hub_messaging.api import app as app_mod
    from sales_hub_messaging.config import Settings

    async def _fake_pool(settings):
        return FakePool()

    shm_db.create_pool = _fake_pool  # type: ignore[attr-defined]
    return app_mod.build_app(Settings())


OPEN = {"SHM_API__ALLOW_NO_AUTH": "true"}
SEC = {"SHM_API__INTERNAL_TOKEN": "tok123", "SHM_API__ALLOW_NO_AUTH": "true"}

findings: list[str] = []


def check_envelope(b: object, where: str) -> None:
    """قرارداد جدید: ok/error.code/message فارسی/request_id."""
    if not isinstance(b, dict):
        findings.append(f"{where}: بدنهٔ JSON نیست: {str(b)[:80]}")
        return
    if b.get("ok") is not False or not isinstance(b.get("error"), dict):
        findings.append(
            f"{where}: قرارداد ok/error شکسته: "
            f"{json.dumps(b, ensure_ascii=False)[:120]}"
        )
        return
    err = b["error"]
    if not err.get("code") or not err.get("message"):
        findings.append(f"{where}: error.code/message خالی: {err}")
    if "request_id" not in b or not b.get("request_id"):
        findings.append(f"{where}: request_id در بدنه نیست")


def probe(method: str, url: str, env=OPEN, **kw):
    with TestClient(build(env), raise_server_exceptions=False) as c:
        r = getattr(c, method)(url, **kw)
        try:
            b = r.json()
        except Exception:  # noqa: BLE001 — پاسخ JSON نیست؛ متن خام کافی است
            b = r.text[:120]
        print(f"[{r.status_code}] {method} {url} → {json.dumps(b, ensure_ascii=False)[:150]}")
        return r, b


# 404/405 — کد پایدار + پیام فارسی + request_id
r, b = probe("get", "/api/v1/no-such-endpoint")
check_envelope(b, "404")
if isinstance(b, dict) and b["error"]["message"] == "Not Found":
    findings.append("F1: پیام 404 هنوز انگلیسی")
r, b = probe("delete", "/healthz")
check_envelope(b, "405")
if isinstance(b, dict) and b["error"]["message"] == "Method Not Allowed":
    findings.append("F2: پیام 405 هنوز انگلیسی")

# 422 — کد validation_error + fields
r, b = probe("post", "/api/v1/send-requests", json={"bad": 1})
check_envelope(b, "422")
if isinstance(b, dict) and not b["error"].get("fields"):
    findings.append("F3: 422 فاقد error.fields")

# 401 — پیام فارسی site-specific حفظ شده + قرارداد جدید
r, b = probe("get", "/api/v1/tenants", SEC)
check_envelope(b, "401")

# 503 سلامت — Retry-After (با توکن غلط نمی‌شود؛ اینجا ساختاری: هدر از استثنا)
# ↷ پوشش کامل در تست‌های ساختاری smoke_test.

# رفتار success دست‌نخورده؟
r, b = probe("get", "/healthz")
if not (isinstance(b, dict) and b.get("ok") is True):
    findings.append("success-shape: /healthz تغییر کرده (رگرسیون)")

print("=" * 72)
print(f"### یافته‌های زنده: {len(findings)}")
for f in findings:
    print(" •", f)
sys.exit(1 if findings else 0)
