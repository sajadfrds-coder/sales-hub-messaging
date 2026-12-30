-- migration 017: بخش ۷ (بازیابی پس از بازیافت sandbox) — هیچ پیام مشتری گم نشود.
--
-- ⭐ انگیزهٔ سند (بند ۵.۳): «پیام از چتِ ناشناس (بدون bind) معلق می‌شود؛
-- بعد از bind → backfill به سابقه + ترد» — تا امروز پیامِ مشتریِ هنوز-
-- شناسایی‌نشده بی‌ هیچ ردی کنار گذاشته می‌شد؛ حالا معلق می‌ماند و بعد
-- از اتصال (استارت با توکن / شماره موبایل یکتا) بازیابی می‌شود.
--
-- retention = ۱۴ روز (سند): بعد از آنِ بدون bind، هرود دوره‌ای پاک می‌کند.

CREATE TABLE IF NOT EXISTS inbound_pending (
    id              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant_id       UUID        NOT NULL,
    platform        TEXT        NOT NULL,
    chat_id         TEXT        NOT NULL,
    update_key      TEXT        NOT NULL,          -- dedup تحویل تکراری
    text            TEXT        NOT NULL DEFAULT '',
    media_kind      TEXT,                           -- بخش ۳: رسانه همراه
    media_caption   TEXT,
    occurred_at     TIMESTAMPTZ,                   -- زمان رخداد واقعی پیام
    received_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    handled         BOOLEAN     NOT NULL DEFAULT FALSE,
    handled_at      TIMESTAMPTZ,
    UNIQUE (tenant_id, platform, chat_id, update_key)
);

-- برداشت سریعِ ردیف‌های یک چت برای backfill (فقط بازیابی‌نشده‌ها).
CREATE INDEX IF NOT EXISTS ix_inbound_pending_chat
    ON inbound_pending (tenant_id, platform, chat_id)
    WHERE NOT handled;

-- هرود retention (reaper): ردیف‌های بازیابی‌نشدهٔ ۱۴+ روز.
CREATE INDEX IF NOT EXISTS ix_inbound_pending_stale
    ON inbound_pending (received_at)
    WHERE NOT handled;
