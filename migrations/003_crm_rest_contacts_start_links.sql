-- Migration 003 — اتصال REST پیام‌گستر + سینک مخاطبان + لینک استارت ربات
-- ============================================================================
-- الف) tenant_crm_configs: علاوه بر SOAP (wsdl_url)، مسیر REST (base_url) هم
--     پشتیبانی می‌شود. REST API پیام‌گستر:
--       POST /api/v1/auth          (form: username, password, grant_type=password)
--         یا POST /api/v2/auth/login
--       →  {"access_token"|"AccessToken", "expires_in"}
--       POST /api/v2/crmobject/person/find   (صفحه‌بندی + فیلتر)
--       POST /api/v2/crmobject/person/get
--     wsdl_url دیگر اجباری نیست (استقرار REST-only).
-- ب) crm_contacts: مخاطبین سینک‌شده از پیام‌گستر (اشخاص + شماره موبایل).
-- ج) customer_messenger_contacts.started_at: ردپای «کاربر ربات را استارت کرده»؛
--     تا وقتی NULL است، لینک استارت ربات به پیام الصاق می‌شود (حل مشکل کلد-استارت).
-- د) messenger_connections.bot_username: نام کاربری رباتِ همان کانال برای ساخت
--     لینک استارت (https://ble.ir/<bot>?start=<ref> و…) — مقدار عمومی است،
--     رمزنگاری لازم ندارد.
-- ============================================================================

-- الف) -----------------------------------------------------------------------
ALTER TABLE tenant_crm_configs
    ALTER COLUMN wsdl_url DROP NOT NULL;
ALTER TABLE tenant_crm_configs
    ADD COLUMN IF NOT EXISTS base_url        TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS api_mode         TEXT NOT NULL DEFAULT 'auto'
        CHECK (api_mode IN ('auto', 'rest', 'soap')),
    ADD COLUMN IF NOT EXISTS verify_ssl       BOOLEAN NOT NULL DEFAULT true,
    ADD COLUMN IF NOT EXISTS note_endpoint    TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS person_type_key  TEXT NOT NULL DEFAULT 'person';

-- ب) مخاطبین سینک‌شده از پیام‌گستر -----------------------------------------
CREATE TABLE IF NOT EXISTS crm_contacts (
    id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id        UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    crm_person_id    TEXT NOT NULL,             -- CrmId شخص در پیام‌گستر (GUID)
    crm_identity_id  TEXT NOT NULL DEFAULT '',  -- شناسهٔ هویت (برای ثبت سابقه)
    display_name     TEXT NOT NULL DEFAULT '',
    first_name       TEXT NOT NULL DEFAULT '',
    last_name        TEXT NOT NULL DEFAULT '',
    nick_name        TEXT NOT NULL DEFAULT '',
    mobile_phone     TEXT NOT NULL DEFAULT '',  -- نرمال‌شده: 989XXXXXXXXX
    phones_json      TEXT NOT NULL DEFAULT '[]',-- همهٔ شماره‌ها + نوع + پیش‌فرض
    email            TEXT NOT NULL DEFAULT '',
    customer_number  TEXT NOT NULL DEFAULT '',
    crm_modify_date  TEXT NOT NULL DEFAULT '',
    last_synced_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, crm_person_id)
);
CREATE INDEX IF NOT EXISTS idx_crm_contacts_mobile
    ON crm_contacts (tenant_id, mobile_phone);
CREATE INDEX IF NOT EXISTS idx_crm_contacts_name
    ON crm_contacts (tenant_id, display_name);

-- لاگ اجرای سینک (مشاهدهٔ آخرین سینک + عیب‌یابی)
CREATE TABLE IF NOT EXISTS crm_contact_sync_runs (
    id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id        UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    started_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at      TIMESTAMPTZ,
    status           TEXT NOT NULL DEFAULT 'RUNNING'
                         CHECK (status IN ('RUNNING', 'DONE', 'FAILED')),
    pages_fetched    INT  NOT NULL DEFAULT 0,
    contacts_upserted INT NOT NULL DEFAULT 0,
    registered       INT  NOT NULL DEFAULT 0,
    error            TEXT
);
CREATE INDEX IF NOT EXISTS idx_crm_sync_runs_tenant
    ON crm_contact_sync_runs (tenant_id, started_at DESC);

-- ج) ردپای استارت ربات روی مخاطب -------------------------------------------
ALTER TABLE customer_messenger_contacts
    ADD COLUMN IF NOT EXISTS started_at TIMESTAMPTZ;

-- د) نام کاربری ربات هر کانال (برای لینک استارت) ----------------------------
ALTER TABLE messenger_connections
    ADD COLUMN IF NOT EXISTS bot_username TEXT NOT NULL DEFAULT '';
