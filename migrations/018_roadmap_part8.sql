-- migration 018: بخش ۸ — تبدیل سند نقشه‌راه به کد (v1.15.0).
--
-- ⭐ انگیزهٔ سند (بند ۵.۱): «شناسایی مشتری نباید به وجود کمپین یا ارسال
-- قبلی وابسته باشد؛ جدول customer_link_tokens باید مستقل از ارسال‌ها
-- ایجاد شود.» تا امروز ref_code = آیتمِ کمپین (send_target_items) بود؛
-- مشتریِ بدون کمپین هیچ لینک اختصاصی نداشت.
--
-- ⭐ انگیزهٔ سند (بند ۱۱.۲): «purpose باید نوع عملیات را مشخص کند؛
-- CONVERSATION_REPLY و MARKETING_CAMPAIGN» — تفکیک سیاست رضایت
-- پاسخِ مکالمه از کمپین بازاریابی.
--
-- ⭐ انگیزهٔ سند (بند ۱۰.۵): «Worker برای یک Conversation در هر لحظه فقط یک
-- پیام را ثبت کند؛ ترتیب مکالمه حفظ شود» — ستون sequence در صف سینک.

-- ------------------------------------------------ ۱) توکن لینک اختصاصی مشتری
-- مستقل از کمپین؛ ref_code هنوز در send_target_items برای سازگاری هست ولی
-- resolve استارت اول این جدول را می‌آزماید (سپس fallback قدیم).
CREATE TABLE IF NOT EXISTS customer_link_tokens (
    id              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant_id       UUID        NOT NULL,
    crm_identity_id TEXT        NOT NULL,          -- پروندهٔ مقصد در پیام‌گستر
    ref_code        TEXT        NOT NULL UNIQUE,   -- SH-XXXXXXXX (لینک استارت)
    -- توکن به‌صورت Hash ذخیره می‌شود (سند ۷.۲: «توکن اتصال مشتری به‌صورت
    -- Hash ذخیره و با زمان انقضا و زمان استفاده کنترل شود») — ref_code
    -- خودش عمومی است (در لینک می‌آید)؛ hash برای lookup سریع.
    ref_code_hash   TEXT        NOT NULL,
    expires_at      TIMESTAMPTZ NOT NULL DEFAULT now() + interval '30 days',
    used_at         TIMESTAMPTZ,                   -- یک‌بارمصرف (اولین استارت)
    used_by_chat    TEXT,                          -- chat_id مصرف‌کننده
    created_by      TEXT        NOT NULL DEFAULT 'api',
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS ix_clt_tenant_identity
    ON customer_link_tokens (tenant_id, crm_identity_id);
CREATE INDEX IF NOT EXISTS ix_clt_ref_hash
    ON customer_link_tokens (ref_code_hash);

-- ------------------------------------------------ ۲) purpose در درخواست ارسال
-- سند ۱۱.۲: پاسخ مکالمه باید بدون گاردهای کمپین (رضایت بازاریابی) ممکن
-- باشد؛ کمپین همان‌طوری سخت‌گیر می‌ماند.
ALTER TABLE send_requests
    ADD COLUMN IF NOT EXISTS purpose TEXT NOT NULL DEFAULT 'MARKETING_CAMPAIGN'
    CHECK (purpose IN ('MARKETING_CAMPAIGN', 'CONVERSATION_REPLY'));

-- ------------------------------------------------ ۳) ترتیب مکالمه در صف سینک
-- سند ۱۰.۵: هر مکالمه ترتیبی ثبت شود (مکالمه‌های متفاوت موازی).
-- sequence: ترتیب منطقی پیام در گفتگو (update_id / ردیف ترد)؛ claim
-- ORDER BY (crm_identity_id, sequence) → ردیف‌های یک مشتری به ترتیب
-- پردازش می‌شوند چون همهٔ ردیف‌های یک identity در یک batch با هم می‌آیند.
ALTER TABLE crm_activity_sync
    ADD COLUMN IF NOT EXISTS sequence BIGINT NOT NULL DEFAULT 0;

CREATE INDEX IF NOT EXISTS ix_cas_identity_sequence
    ON crm_activity_sync (crm_identity_id, sequence)
    WHERE status = 'PENDING';
