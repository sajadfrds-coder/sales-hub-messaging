-- ============================================================================
-- Sales Hub Messaging — طرح اولیهٔ پیاده‌سازی (PostgreSQL 15+)
-- نام جداول مطابق جدول ۱۰.۱ سند SRS «Payamgostar Sales Hub» است.
-- قاعدهٔ طلایی: چرخهٔ عمر «ارسال پیام» و «ثبت سابقه در CRM» کاملاً مستقل‌اند.
-- ============================================================================

CREATE EXTENSION IF NOT EXISTS pgcrypto; -- gen_random_uuid

-- ---------------------------------------------------------------------------
-- messenger_connections: اتصال‌های ربات/سازمانی هر پلتفرم
-- در این نمونه توکن از Settings/Secret-Manager خوانده می‌شود؛ این جدول برای
-- استقرار واقعی (چند اتصال در هر پلتفرم + چرخش توکن) پیش‌بینی شده است.
-- ---------------------------------------------------------------------------
CREATE TABLE messenger_connections (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    platform        TEXT NOT NULL CHECK (platform IN
                        ('bale', 'bale_safir', 'eitaa', 'rubika', 'telegram_bot', 'telegram_user')),
    display_name    TEXT NOT NULL,
    mode            TEXT NOT NULL DEFAULT 'bot'
                        CHECK (mode IN ('bot', 'business', 'official_org')),
    token_encrypted TEXT,                    -- Fernet؛ plaintext هرگز
    token_hash      TEXT,                    -- sha256 برای lookup
    capabilities    JSONB NOT NULL DEFAULT '{}'::jsonb, -- {max_document_mb, methods:[..]}
    status          TEXT NOT NULL DEFAULT 'CONFIGURED'
                        CHECK (status IN ('INACTIVE','CONFIGURED','HEALTHY',
                                          'DEGRADED','REVOKED','DISABLED')),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (platform, display_name)
);

-- ---------------------------------------------------------------------------
-- customer_messenger_contacts: شناسهٔ ارتباطی مشتری در هر پیام‌رسان
-- crm_identity_id فقط کلید «منطقی» است (GUID پیام‌گستر)؛ FK واقعی نیست
-- چون داده در سامانهٔ بیرونی زندگی می‌کند (قاعدهٔ ۱۰.۲ سند).
-- handle به‌صورت رمزنگاری‌شده نگهداری و با hash جست‌وجو می‌شود (NFR-05/12).
-- ---------------------------------------------------------------------------
CREATE TABLE customer_messenger_contacts (
    id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    crm_identity_id  TEXT NOT NULL,
    platform         TEXT NOT NULL CHECK (platform IN
                         ('bale', 'bale_safir', 'eitaa', 'rubika', 'telegram_bot', 'telegram_user')),
    handle_type      TEXT NOT NULL DEFAULT 'chat_id',
                         -- chat_id (بله/ایتا/تلگرام‌بات) | user_guid (روبیکا) | phone (سفیر بله/MTProto)
    handle_encrypted TEXT NOT NULL,
    handle_hash      TEXT NOT NULL,          -- sha256(handle) برای جست‌وجو/یکتایی
    status           TEXT NOT NULL DEFAULT 'PENDING'
                         CHECK (status IN ('PENDING','VERIFIED','REVOKED','BLOCKED','UNKNOWN')),
    consent_status   TEXT NOT NULL DEFAULT 'PENDING'
                         CHECK (consent_status IN ('PENDING','GRANTED','REVOKED')),
    verified_at      TIMESTAMPTZ,
    source           TEXT,                   -- 'crm_import' | 'bot_start_event' | 'admin'
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (platform, handle_hash)
);
CREATE INDEX idx_contacts_identity ON customer_messenger_contacts (crm_identity_id);

-- ---------------------------------------------------------------------------
-- consent_events: تاریخچهٔ append-only رضایت/لغو (Start، اجازه، بلوک)
-- رکوردها هرگز حذف/ویرایش نمی‌شوند (FR-020).
-- ---------------------------------------------------------------------------
CREATE TABLE consent_events (
    id          BIGSERIAL PRIMARY KEY,
    contact_id  UUID NOT NULL REFERENCES customer_messenger_contacts(id),
    event_type  TEXT NOT NULL CHECK (event_type IN ('STARTED','GRANTED','REVOKED','BLOCKED')),
    source      TEXT,
    evidence    JSONB,
    occurred_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_consent_contact ON consent_events (contact_id, occurred_at DESC);

-- ---------------------------------------------------------------------------
-- send_requests: یک عملیات ارسال کارشناس (با کلید idempotency)
-- ---------------------------------------------------------------------------
CREATE TABLE send_requests (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    idempotency_key     TEXT NOT NULL UNIQUE,       -- کلیک تکراری = درخواست جدید نمی‌سازد (FR-028)
    crm_identity_id     TEXT NOT NULL,
    crm_opportunity_id  TEXT,
    message_text        TEXT NOT NULL DEFAULT '',
    created_by          TEXT NOT NULL,              -- user داخلی Sales Hub
    status              TEXT NOT NULL DEFAULT 'QUEUED'
                          CHECK (status IN ('DRAFT','QUEUED','PROCESSING','PARTIAL',
                                            'COMPLETED','FAILED','CANCELLED')),
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- نسخه‌های PDF انتخاب‌شده در درخواست
CREATE TABLE send_request_items (
    id                 UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    request_id         UUID NOT NULL REFERENCES send_requests(id) ON DELETE CASCADE,
    document_version_id TEXT NOT NULL,
    storage_key        TEXT NOT NULL,               -- کلید در Storage خصوصی (UUID-based)
    file_name          TEXT NOT NULL,
    size_bytes          BIGINT NOT NULL,
    seq                INT NOT NULL,
    UNIQUE (request_id, document_version_id)
);

-- مقصدها/کانال‌های درخواست
CREATE TABLE send_request_targets (
    id         UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    request_id UUID NOT NULL REFERENCES send_requests(id) ON DELETE CASCADE,
    contact_id UUID NOT NULL REFERENCES customer_messenger_contacts(id),
    platform   TEXT NOT NULL,
    status     TEXT NOT NULL DEFAULT 'PENDING'
                 CHECK (status IN ('PENDING','PROCESSING','COMPLETED','FAILED',
                                   'UNKNOWN','CANCELLED')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (request_id, contact_id)
);

-- ---------------------------------------------------------------------------
-- send_target_items: قلب صف ارسال (Outbox)
-- هر ردیف = ارسال «یک فایل» در «یک مقصد»؛ نتیجه جداگانه (FR-029).
-- ---------------------------------------------------------------------------
CREATE TABLE send_target_items (
    id                UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    request_id        UUID NOT NULL REFERENCES send_requests(id),
    target_id         UUID NOT NULL REFERENCES send_request_targets(id),
    request_item_id   UUID NOT NULL REFERENCES send_request_items(id),
    platform          TEXT NOT NULL,
    kind              TEXT NOT NULL DEFAULT 'document' CHECK (kind IN ('text','document')),
    caption           TEXT NOT NULL DEFAULT '',      -- متن نهایی ارسالی (شامل کد پیگیری)
    file_name         TEXT,
    storage_key       TEXT,
    size_bytes        BIGINT,
    ref_code          TEXT NOT NULL UNIQUE,          -- برای reconcile وضعیت UNKNOWN
    status            TEXT NOT NULL DEFAULT 'PENDING'
                        CHECK (status IN ('PENDING','SENDING','ACCEPTED',
                                          'FAILED','UNKNOWN','CANCELLED')),
    attempt_count     INT  NOT NULL DEFAULT 0,
    max_attempts      INT  NOT NULL DEFAULT 5,
    next_attempt_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    claimed_at        TIMESTAMPTZ,
    claimed_by        TEXT,
    external_message_id TEXT,                        -- شناسهٔ پیام بیرونی «در صورت ارائه»
    last_error_class  TEXT CHECK (last_error_class IN ('permanent','transient','unknown')),
    last_error_code   TEXT,
    last_retry_after_s INT,
    sent_at           TIMESTAMPTZ,
    finalized_at      TIMESTAMPTZ,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (target_id, request_item_id)              -- هر فایل در هر مقصد فقط یک‌بار
);
-- ایندکس‌های عملیاتی صف:
CREATE INDEX idx_sti_due    ON send_target_items (next_attempt_at)
    WHERE status = 'PENDING';
CREATE INDEX idx_sti_stuck ON send_target_items (claimed_at)
    WHERE status = 'SENDING';

-- ---------------------------------------------------------------------------
-- delivery_attempts: ثبت append-only هر فراخوانی API (FR-033)
-- ---------------------------------------------------------------------------
CREATE TABLE delivery_attempts (
    id             BIGSERIAL PRIMARY KEY,
    sti_id         UUID NOT NULL REFERENCES send_target_items(id),
    attempt_no     INT NOT NULL,
    channel        TEXT NOT NULL,
    outcome        TEXT NOT NULL CHECK (outcome IN ('ACCEPTED','RETRY','FAILED','UNKNOWN')),
    error_class    TEXT,
    error_code     TEXT,
    http_status    INT,
    retry_after_s  INT,
    latency_ms     INT,
    detail         JSONB,        -- پاسخ خام؛ توکن/PII قبل از ذخیره پاک‌سازی شود
    started_at     TIMESTAMPTZ NOT NULL,
    finished_at    TIMESTAMPTZ
);
CREATE INDEX idx_attempts_sti ON delivery_attempts (sti_id, attempt_no);

-- ---------------------------------------------------------------------------
-- crm_activity_sync: صف مستقل همگام‌سازی سابقه با پیام‌گستر
-- قاعدهٔ FR-036: اگر «ارسال» موفق اما «ثبت CRM» ناموفق باشد، فقط همین صف
-- retry می‌شود؛ پیام هرگز دوباره ارسال نمی‌شود.
-- ----------------------------------------------------------------------------
CREATE TABLE crm_activity_sync (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    target_id       UUID NOT NULL UNIQUE REFERENCES send_request_targets(id),
    idempotency_key TEXT NOT NULL UNIQUE,        -- 'target:{target_id}'
    crm_identity_id TEXT NOT NULL,
    status          TEXT NOT NULL DEFAULT 'PENDING'
                      CHECK (status IN ('PENDING','SYNCING','SYNCED','FAILED','NEEDS_REVIEW')),
    payload         JSONB NOT NULL,              -- محتوای کامل BusinessNote
    attempt_count   INT NOT NULL DEFAULT 0,
    max_attempts    INT NOT NULL DEFAULT 10,
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    claimed_at      TIMESTAMPTZ,
    claimed_by      TEXT,
    crm_note_id     TEXT,                        -- CrmId بازگشتی از SaveBusinessNote
    last_error      TEXT,
    done_at         TIMESTAMPTZ,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_cas_due ON crm_activity_sync (next_attempt_at) WHERE status = 'PENDING';

-- audit خلاصه (نسخهٔ کامل در ماژول Security سامانهٔ اصلی)
CREATE TABLE audit_logs (
    id          BIGSERIAL PRIMARY KEY,
    actor       TEXT,
    action      TEXT NOT NULL,
    entity_type TEXT,
    entity_id   TEXT,
    detail      JSONB,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
