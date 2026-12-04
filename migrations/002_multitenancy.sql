-- ============================================================================
-- Sales Hub Messaging — Migration 002: فاز R&D؛ چندمستأجری (Multi-tenancy)
--
-- هدف: هر کاربر/سازمان بتواند «اعتبارنامه‌های کانال خود» (توکن بله/ایتا/
-- روبیکا/تلگرام) و «سرور پیام‌گستر خود» را وارد کند و کاملاً متصل شود.
--
-- اصول:
--  * جداسازی کامل داده‌های مستأجران با ستون tenant_id (نه schema-per-tenant)
--    → نگهداری ساده، یک migration برای همه، جداسازی منطقی در همهٔ کوئری‌ها.
--  * یک مستأجر سیستمی (system) به‌عنوان default تضمین می‌کند استقرار
--    تک‌کاربرهٔ قبلی بدون تغییر کد کار می‌کند (سازگاری رو به عقب).
--  * اعتبارنامه‌ها همیشه Fernet-encrypted ذخیره می‌شوند (FR-017).
-- ============================================================================

-- ---------------------------------------------------------------------------
-- tenants: مستأجران پلتفرم (هر مستأجر = یک سازمان با کانال‌ها و CRM خودش)
-- ---------------------------------------------------------------------------
CREATE TABLE tenants (
    id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    slug         TEXT NOT NULL UNIQUE,          -- شناسهٔ خوانا در URL/لاگ
    display_name TEXT NOT NULL,
    status       TEXT NOT NULL DEFAULT 'ACTIVE'
                   CHECK (status IN ('ACTIVE','SUSPENDED','ARCHIVED')),
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- مستأجر سیستمی: استقرارهای تک‌کاربرهٔ قبلی به این tenant_id نگاشت می‌شوند.
-- مقدار ثابت است تا در همهٔ محیط‌ها یکسان بماند و در کد به‌صورت ثابت هم
-- قابل ارجاع باشد (tenancy.SYSTEM_TENANT_ID).
INSERT INTO tenants (id, slug, display_name)
VALUES ('00000000-0000-0000-0000-000000000001', 'system',
        'مستأجر سیستمی (استقرار تک‌کاربره)')
ON CONFLICT (id) DO NOTHING;

-- ---------------------------------------------------------------------------
-- tenant_api_keys: کلیدهای API هر مستأجر (احراز هویت self-service)
-- فقط sha256 کلید ذخیره می‌شود؛ plaintext فقط یک‌بار هنگام صدور نمایش داده
-- می‌شود (الگوی استاندارد GitHub PAT).
-- ---------------------------------------------------------------------------
CREATE TABLE tenant_api_keys (
    id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id    UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    label        TEXT NOT NULL DEFAULT 'default',
    key_hash     TEXT NOT NULL UNIQUE,          -- sha256(plaintext key)
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_used_at TIMESTAMPTZ,
    revoked_at   TIMESTAMPTZ
);
CREATE INDEX idx_api_keys_tenant ON tenant_api_keys (tenant_id)
    WHERE revoked_at IS NULL;

-- ---------------------------------------------------------------------------
-- tenant_crm_configs: سرور پیام‌گستر «خودِ» هر مستأجر (WSDL + حساب سرویس)
-- کاربر/اعتبار SOAP با Fernet رمزنگاری می‌شوند؛ plaintext هرگز.
-- ---------------------------------------------------------------------------
CREATE TABLE tenant_crm_configs (
    tenant_id             UUID PRIMARY KEY REFERENCES tenants(id) ON DELETE CASCADE,
    wsdl_url              TEXT NOT NULL,
    username_encrypted    TEXT NOT NULL,
    password_encrypted    TEXT NOT NULL,
    crm_object_type_code  TEXT NOT NULL DEFAULT '',
    status                TEXT NOT NULL DEFAULT 'UNVERIFIED'
                            CHECK (status IN ('UNVERIFIED','VERIFIED','FAILED')),
    last_error            TEXT,
    verified_at           TIMESTAMPTZ,
    created_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------------------
-- ستون tenant_id روی همهٔ جداول داده‌ای (نگاشت همهٔ ردیف‌های موجود به system)
-- FK به tenants جداسازی مرجعی را تضمین می‌کند (ردیف یتیم ممکن نیست).
-- ---------------------------------------------------------------------------
ALTER TABLE messenger_connections
    ADD COLUMN tenant_id UUID NOT NULL
        DEFAULT '00000000-0000-0000-0000-000000000001'
        REFERENCES tenants(id);
ALTER TABLE customer_messenger_contacts
    ADD COLUMN tenant_id UUID NOT NULL
        DEFAULT '00000000-0000-0000-0000-000000000001'
        REFERENCES tenants(id);
ALTER TABLE send_requests
    ADD COLUMN tenant_id UUID NOT NULL
        DEFAULT '00000000-0000-0000-0000-000000000001'
        REFERENCES tenants(id);
ALTER TABLE send_request_targets
    ADD COLUMN tenant_id UUID NOT NULL
        DEFAULT '00000000-0000-0000-0000-000000000001'
        REFERENCES tenants(id);
ALTER TABLE send_target_items
    ADD COLUMN tenant_id UUID NOT NULL
        DEFAULT '00000000-0000-0000-0000-000000000001'
        REFERENCES tenants(id);
ALTER TABLE crm_activity_sync
    ADD COLUMN tenant_id UUID NOT NULL
        DEFAULT '00000000-0000-0000-0000-000000000001'
        REFERENCES tenants(id);

-- یکتایی به تفکیک مستأجر:
--  * هر مستأجر حداکثر یک اتصال «فعال» در هر پلتفرم (بازنویسی self-service)
ALTER TABLE messenger_connections
    DROP CONSTRAINT IF EXISTS messenger_connections_platform_display_name_key;
CREATE UNIQUE INDEX uq_conn_tenant_platform_active
    ON messenger_connections (tenant_id, platform)
    WHERE status <> 'DISABLED';

--  * handle مشتری در هر مستأجر یکتاست (دو مستأجر می‌توانند مشترکاً یک
--    chat_id داشته باشند بدون تداخل — داده‌شان کاملاً جداست)
ALTER TABLE customer_messenger_contacts
    DROP CONSTRAINT IF EXISTS customer_messenger_contacts_platform_handle_hash_key;
ALTER TABLE customer_messenger_contacts
    ADD CONSTRAINT uq_contacts_tenant_platform_handle
    UNIQUE (tenant_id, platform, handle_hash);

-- ---------------------------------------------------------------------------
-- messenger_connections: ستون‌های فاز R&D
--  * config_encrypted: کل پیکربندی کانال به‌صورت JSON رمزنگاری‌شده با
--    Fernet (توکن + گزینه‌ها مثل business_mode / upload_chat_id / proxy …)
--  * verified_at / last_error: نتیجهٔ verify زنده هنگام onboarding
-- ---------------------------------------------------------------------------
ALTER TABLE messenger_connections
    ADD COLUMN config_encrypted TEXT,
    ADD COLUMN verified_at       TIMESTAMPTZ,
    ADD COLUMN last_error        TEXT;

CREATE INDEX idx_sti_tenant_due
    ON send_target_items (tenant_id, next_attempt_at)
    WHERE status = 'PENDING';
CREATE INDEX idx_cas_tenant_due
    ON crm_activity_sync (tenant_id, next_attempt_at)
    WHERE status = 'PENDING';
