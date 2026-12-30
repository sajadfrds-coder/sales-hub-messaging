-- migration 014: حلقهٔ دوطرفهٔ کامل (بخش ۲ اپدیت فوق‌سنگین)
-- «وب‌هوک رویدادی خروجی» + تنظیمات ماندگار مستأجر برای آن.
--
-- ⭐ انگیزه: مستأجر (مثلاً خود CRM) باید رویدادهای SHM را هم دریافت کند —
-- پیام ورودی مشتری در بله، پاسخ اپراتور، شروع/لغو رضایت — تا «سینک
-- دوطرفهٔ» واقعی شود: بله ↔ SHM ↔ CRM هر دو جهت. تا امروز فقط SHM به CRM
-- می‌نوشت؛ CRM هیچ اعلانی از SHM نمی‌گرفت و برای دیدن پیام جدید باید
-- polling می‌زد.
--
-- قرارداد تحویل at-least-once با الگوی همان crm_activity_sync:
--   * idempotency_key UNIQUE → تکرار رویداد هرگز ردیف دوباره نمی‌سازد؛
--   * گیرنده باید با event.id + event.idempotency_key خودش dedup کند؛
--   * retry با backoff تا max_attempts؛ NEEDS_REVIEW برای مقصد فرونشسته.
--
-- امضا: هر تحویل هدر X-SHM-Signature: sha256=<hex> — HMAC-SHA256 روی
-- timestamp + '.' + بدنهٔ خام JSON (مقایسهٔ constant-time سمت گیرنده).
-- secret رمزنگاری‌شده (security.encrypt) ذخیره می‌شود — encrypt/decryption
-- با MASTER_KEY، الگوی messenger_connections.config_encrypted.

-- ۱) صف تحویل
CREATE TABLE IF NOT EXISTS event_webhook_outbox (
    id              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant_id       UUID        NOT NULL,
    event_type      TEXT        NOT NULL CHECK (event_type IN
                      ('message.inbound', 'message.outbound_operator',
                       'consent.granted', 'consent.revoked')),
    -- idempotency_key رویداد (به گیرنده هم پاس می‌شود تا خودش dedup کند)
    idempotency_key TEXT        NOT NULL,
    -- مخاطبِ مرتبط (اگر رویداد به مشتری مربوط باشد؛ NULL برای رویدادهای
    -- عمومی مثل consent در سطح اتصال)
    contact_id      UUID        REFERENCES customer_messenger_contacts (id),
    payload         JSONB       NOT NULL,
    -- وضعیت تحویل — الگوی crm_activity_sync
    status          TEXT        NOT NULL DEFAULT 'PENDING'
                      CHECK (status IN ('PENDING', 'DELIVERED', 'FAILED',
                                        'NEEDS_REVIEW')),
    attempt_count   INT         NOT NULL DEFAULT 0,
    max_attempts    INT         NOT NULL DEFAULT 5,
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_response   TEXT,
    delivered_at    TIMESTAMPTZ,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, idempotency_key)
);

CREATE INDEX IF NOT EXISTS ix_event_webhook_outbox_status
    ON event_webhook_outbox (tenant_id, status, next_attempt_at);

-- ۲) تنظیمات ماندگار مستأجر: URL مقصد + راز امضا
-- (برای مستأجرِ «فعال‌شدهٔ وب‌هوک رویدادی»؛ بدون ردیف = خاموش)
CREATE TABLE IF NOT EXISTS tenant_event_webhooks (
    tenant_id      UUID   PRIMARY KEY,
    -- URL مقصد (https) که رویدادها POST می‌شوند
    url            TEXT   NOT NULL,
    -- راز امضا (HMAC-SHA256) — رمزنگاری‌شده با MASTER_KEY
    secret_encrypted TEXT NOT NULL,
    -- رویدادهای مشترک؛ خالی/NULL = همه
    event_types    TEXT[] NOT NULL DEFAULT '{}',
    enabled        BOOLEAN NOT NULL DEFAULT TRUE,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ۳) آدرس مخاطب برای پاسخ اپراتور: handle باید از ردیف contacts خوانده
-- شود؛ ستون موقت migration نمی‌خواهد — موجود است (handle_encrypted).
-- کلید یکتایی idempotency «پاسخ اپراتور» در conversation_messages با
-- external_message_id='operator:{uuid}' می‌نشیند؛ migration 013 از قبل
-- پوشش می‌دهد.
