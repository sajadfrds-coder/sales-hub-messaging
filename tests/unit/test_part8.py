"""تست‌های بخش ۸ (v1.15.0) — تبدیل سند نقشه‌راه به کد.

پوشش:
  ۱) توکن لینک اختصاصی مستقل (۵.۱): issue idempotent / resolve یک‌بارمصرف /
     انقضا / مصرف‌کنندهٔ دیگر؛
  ۲) purpose (۱۱.۲): enqueue_conversation_reply بدون گارد GRANTED؛
     کمپین همان گاردهای سخت‌گیر؛
  ۳) مسیر صف پایدار (۱۱.۳): مخاطب شناسایی‌شده → enqueue (نه adapter)؛
  ۴) ترتیب مکالمه (۱۰.۵): CLAIM بر اساس (identity, sequence)؛
  ۵) sequence از update_key؛
  ۶) قرارداد مستندات (migration 018 + CHANGELOG).
"""

import asyncio
import contextlib
from typing import Any

TEN = "00000000-0000-0000-0000-000000000001"


class _Ts:
    """datetime ماک با isoformat/timestamp."""

    def __init__(self, iso: str = "2026-12-27T10:00:00+00:00"):
        from datetime import datetime

        self._dt = datetime.fromisoformat(iso)

    def isoformat(self):
        return self._dt.isoformat()

    def timestamp(self):
        return self._dt.timestamp()


class _Conn:
    """conn قابل برنامه‌ریزی — rows: list dict / fetchval: مقدار."""

    def __init__(self, rows: list[dict[str, Any]] | None = None,
                 val: Any = None):
        self.rows = rows or []
        self.val = val
        self.executed: list[str] = []
        self._call = 0

    async def fetchrow(self, sql, *a):
        if "customer_link_tokens" in sql:
            idx = min(self._call, max(len(self.rows) - 1, 0))
            return self.rows[idx] if self.rows else None
        return self.rows[0] if self.rows else None

    async def fetchval(self, sql, *a):
        if self.val is not None:
            self._call += 1
            return self.val  # توکن جدید درج شد
        return self.rows[0] if self.rows else None

    async def execute(self, sql, *a):
        self.executed.append(sql[:120])
        return "UPDATE 1"


class _Pool:
    def __init__(self, conn: _Conn):
        self.conn = conn

    def acquire(self):
        pool = self

        @contextlib.asynccontextmanager
        async def _c():
            yield pool.conn

        return _c()


def _rec(d: dict) -> Any:
    class _R(dict):
        def __getattr__(self, n):
            try:
                return self[n]
            except KeyError as exc:
                raise AttributeError(n) from exc

    return _R(d)


# ------------------------------------------------------------ ۱) توکن


def test_issue_link_token_idempotent() -> None:
    from sales_hub_messaging.crm_sync import link_tokens

    # توکن فعال موجود → همان برگردد (نه تازه)
    class _ConnExisting(_Conn):
        async def fetchval(self, sql, *a):
            return "SH-EXISTING1"  # توکن فعال موجود

    ref = asyncio.run(link_tokens.issue_link_token(
        _ConnExisting(), tenant_id=TEN, crm_identity_id="pid-1",
    ))
    assert ref == "SH-EXISTING1"

    # هیچ توکنی → تازه صادر شود؛ SELECT فعال None، INSERT انجام می‌شود
    class _ConnFresh(_Conn):
        async def fetchval(self, sql, *a):
            return None if sql.lstrip().upper().startswith("SELECT") else 1

    ref2 = asyncio.run(link_tokens.issue_link_token(
        _ConnFresh(), tenant_id=TEN, crm_identity_id="pid-1",
    ))
    assert ref2.startswith("SH-") and len(ref2) == 11


def test_resolve_link_token_consumes_once() -> None:
    from sales_hub_messaging.crm_sync import link_tokens

    # توکن استفاده‌نشده → identity + مصرف (UPDATE اجرا شد)
    conn = _Conn(rows=[_rec({
        "id": 7, "crm_identity_id": "pid-9", "used_at": None,
        "used_by_chat": None, "expires_at": _future(),
    })])
    ident, consumed = asyncio.run(link_tokens.resolve_link_token(
        conn, tenant_id=TEN, ref_code="SH-1A2B3C4D", chat_id="55",
    ))
    assert ident == "pid-9" and consumed is True
    assert any("used_at" in sql for sql in conn.executed)

    # مصرف‌شده توسط همان chat → همان identity، بدون مصرف مجدد
    conn2 = _Conn(rows=[_rec({
        "id": 7, "crm_identity_id": "pid-9", "used_at": _Ts(),
        "used_by_chat": "55", "expires_at": _future(),
    })])
    ident2, consumed2 = asyncio.run(link_tokens.resolve_link_token(
        conn2, tenant_id=TEN, ref_code="SH-1A2B3C4D", chat_id="55",
    ))
    assert ident2 == "pid-9" and consumed2 is False

    # مصرف‌شده توسط chat دیگر → رد (لینک forward شده)
    conn3 = _Conn(rows=[_rec({
        "id": 7, "crm_identity_id": "pid-9", "used_at": _Ts(),
        "used_by_chat": "99", "expires_at": _future(),
    })])
    ident3, _c3 = asyncio.run(link_tokens.resolve_link_token(
        conn3, tenant_id=TEN, ref_code="SH-1A2B3C4D", chat_id="55",
    ))
    assert ident3 is None

    # منقضی و استفاده‌نشده → رد
    conn4 = _Conn(rows=[_rec({
        "id": 7, "crm_identity_id": "pid-9", "used_at": None,
        "used_by_chat": None, "expires_at": _past(),
    })])
    ident4, _c4 = asyncio.run(link_tokens.resolve_link_token(
        conn4, tenant_id=TEN, ref_code="SH-1A2B3C4D", chat_id="55",
    ))
    assert ident4 is None

    # نبود توکن → None
    conn5 = _Conn(rows=[])
    ident5, _ = asyncio.run(link_tokens.resolve_link_token(
        conn5, tenant_id=TEN, ref_code="SH-1A2B3C4D", chat_id="55",
    ))
    assert ident5 is None
    # ref_code خالی → False سریع
    ident6, _ = asyncio.run(link_tokens.resolve_link_token(
        _Conn(), tenant_id=TEN, ref_code="", chat_id="55",
    ))
    assert ident6 is None


def _future() -> _Ts:
    return _Ts("2099-01-01T00:00:00+00:00")


def _past() -> _Ts:
    return _Ts("2020-01-01T00:00:00+00:00")


# ------------------------------------------------------------ ۲) purpose


def test_conversation_reply_guards() -> None:
    """enqueue_conversation_reply: مخاطب موجود+هویت → enqueue (بدون GRANTED)."""
    from sales_hub_messaging.domain.enums import Channel
    from sales_hub_messaging.sending.conversation_reply import enqueue_conversation_reply

    created: list[dict] = []

    async def _create_send_request(pool, **kw):
        created.append(kw)
        return "req-1", True

    import sales_hub_messaging.sending.conversation_reply as ob

    orig = ob.create_send_request
    ob.create_send_request = _create_send_request  # type: ignore[assignment]
    try:
        conn = _Conn(rows=[_rec({
            "status": "PENDING",          # نه VERIFIED! مکالمه رد نمی‌شود
            "crm_identity_id": "pid-1",
            "consent_status": "STARTED",  # نه GRANTED! مکالمه رد نمی‌شود
        })])
        req, ok = asyncio.run(enqueue_conversation_reply(
            _Pool(conn),
            tenant_id=TEN, contact_id="c-1", platform=Channel.BALE,
            message_text="سلام پاسخ", idempotency_key="bot:1",
        ))
        assert (req, ok) == ("req-1", True)
        assert created[0]["purpose"] == "CONVERSATION_REPLY"
        assert created[0]["crm_identity_id"] == "pid-1"

        # بلاک → رد مطلق
        conn2 = _Conn(rows=[_rec({
            "status": "BLOCKED", "crm_identity_id": "pid-1",
            "consent_status": "GRANTED",
        })])
        r2, ok2 = asyncio.run(enqueue_conversation_reply(
            _Pool(conn2), tenant_id=TEN, contact_id="c-1",
            platform=Channel.BALE, message_text="x",
            idempotency_key="bot:2",
        ))
        assert r2 is None and ok2 is False

        # هویت خالی → رد (سند: ارسالِ بدون-سابقه ممنوع)
        conn3 = _Conn(rows=[_rec({
            "status": "VERIFIED", "crm_identity_id": "",
            "consent_status": "GRANTED",
        })])
        r3, ok3 = asyncio.run(enqueue_conversation_reply(
            _Pool(conn3), tenant_id=TEN, contact_id="c-1",
            platform=Channel.BALE, message_text="x",
            idempotency_key="bot:3",
        ))
        assert r3 is None and ok3 is False
    finally:
        ob.create_send_request = orig  # type: ignore[assignment]


# ------------------------------------------------------------ ۳) مسیر صف


def test_reply_bot_text_uses_durable_queue(monkeypatch) -> None:
    """مخاطب شناسایی‌شده → enqueue_conversation_reply؛ adapter هرگز صدا زده نشود."""
    from sales_hub_messaging.api import webhooks as wh
    from sales_hub_messaging.config import Settings
    from sales_hub_messaging.domain.enums import Channel

    enqueued: list[dict] = []
    adapter_called = {"n": 0}

    async def _resolve(conn, tenant, platform, handle):
        return "c-77"

    monkeypatch.setattr(
        "sales_hub_messaging.conversations.store._resolve_inbound_contact_id",
        _resolve,
    )

    async def _enq(pool, **kw):
        enqueued.append(kw)
        return "req-8", True

    import sales_hub_messaging.sending.conversation_reply as ob

    monkeypatch.setattr(ob, "enqueue_conversation_reply", _enq)

    class _Adapter:
        async def send_text(self, *a, **kw):
            adapter_called["n"] += 1
            raise AssertionError("adapter مستقیم ممنوع (۱۱.۳)")

        async def close(self):
            pass

    import sales_hub_messaging.tenancy.adapters as tad

    monkeypatch.setattr(tad, "build_adapter", lambda ch, cfg, s: _Adapter())
    import sales_hub_messaging.tenancy.store as tstore

    async def _cfg(pool, tenant, ch):
        return {}

    monkeypatch.setattr(tstore, "get_connection_config", _cfg)

    asyncio.run(wh._reply_bot_text(
        _Pool(_Conn()), Settings(), TEN, Channel.BALE, "55",
        "سلام این پاسخ ربات است", "botcmd:menu:K",
    ))
    assert len(enqueued) == 1
    assert enqueued[0]["message_text"].startswith("سلام")
    assert enqueued[0]["purpose"] == "CONVERSATION_REPLY"
    assert adapter_called["n"] == 0  # مسیر صف، نه adapter مستقیم


# ------------------------------------------------------------ ۴) ترتیب


def test_claim_sql_ordered_by_identity_sequence() -> None:
    from sales_hub_messaging.crm_sync.worker import CLAIM_SQL

    assert "ORDER BY s.crm_identity_id NULLS LAST, s.sequence" in CLAIM_SQL
    assert "SKIP LOCKED" in CLAIM_SQL


# ------------------------------------------------------------ ۵) sequence


def test_inbound_sequence_from_update_key() -> None:
    from sales_hub_messaging.sending.outbox_queries import enqueue_inbound_activity

    captured: list[dict] = []

    async def _sync_row(conn, **kw):
        captured.append(kw)
        return True

    import sales_hub_messaging.sending.outbox_queries as oq

    orig = oq.enqueue_crm_sync_row
    oq.enqueue_crm_sync_row = _sync_row  # type: ignore[assignment]
    try:
        conn = _Conn(rows=[_rec({
            "id": "c1", "crm_identity_id": "pid-1",
        })])
        ok = asyncio.run(enqueue_inbound_activity(
            _Pool(conn), tenant_id=TEN, platform="bale", handle="55",
            update_key="u:421", text="پیام دوم", chat_id="55",
            occurred_at="2026-12-27T10:00:00+00:00",
        ))
        assert ok is True
        assert captured[0]["payload"]["sequence"] == 421
    finally:
        oq.enqueue_crm_sync_row = orig  # type: ignore[assignment]


# ------------------------------------------------------------ ۶) قرارداد


def test_part8_contract() -> None:
    from pathlib import Path

    assert Path("PRODUCT_ARCHITECTURE.md").exists()
    assert "customer_link_tokens" in Path(
        "migrations/018_roadmap_part8.sql"
    ).read_text(encoding="utf-8")
    assert "purpose" in Path(
        "migrations/018_roadmap_part8.sql"
    ).read_text(encoding="utf-8")
    cl = Path("CHANGELOG.md").read_text(encoding="utf-8")
    assert "## [1.15.0]" in cl
    assert "CONVERSATION_REPLY" in cl
