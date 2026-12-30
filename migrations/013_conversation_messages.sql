-- migration 013: «مرکز پیام‌ها» (Conversation Threads / Unified Inbox) — بخش ۱
-- اپدیت فوق‌سنگین.
--
-- ⭐ انگیزهٔ محصول: تا امروز پیام‌های مشتری (ورودی وب‌هوک) فقط سابقهٔ CRM
-- می‌شدند و پیام‌های خروجی فقط در send_target_items به‌عنوان «آیتم صف»
-- زنده بودند. هیچ «گفتگوی واحد» وجود نداشت: کارشناس برای دیدن مکالمهٔ یک
-- مشتری باید صف CRM + جدول ارسال + پروندهٔ پیام‌گستر را جداگانه می‌گشت.
-- این جدول خط زمانیِ یکپارچهٔ مکالمه است — پایهٔ بخش‌های بعدی (پاسخ
-- اپراتور از همان ترد، SLA، و…).
--
-- قرارداد یکتایی: (tenant_id, platform, external_message_id) UNIQUE —
-- کلید idempotency دائمی در سطح «پیام در پیام‌رسان». پیام‌های ورودی با
-- update_id پیام‌رسان و پیام‌های خروجی با external_message_id آداپتور
-- می‌نشینند؛ تحویل/ارسالِ تکراری هرگز ردیف دوباره نمی‌سازد (ON CONFLICT
-- DO NOTHING در store). ستون direction جهت (in/out/bot) را از هم جدا
-- می‌کند؛ bot = پیام‌های خودکار بات (خوش‌آمد/help) که نه ورودی مشتری‌اند
-- نه ارسال محصول.
--
-- دسترسی: tenant_id روی هر ردیف — کوئری‌های inbox/timeline همیشه
-- tenant-scoped اند (دفاع در عمق؛ الگوی همان send_requests).
--
-- ایندکس‌های پوششی برای پرس‌وجوهای بخش ۱:
--   * (tenant_id, contact_id, occurred_at DESC) — خط زمانیِ مخاطب؛
--   * (tenant_id, platform, contact_id, occurred_at DESC) — گفتگوی کانال؛
--   * (tenant_id, occurred_at DESC) — شمارش ۲۴h برای badge unread؛
--   * partial: needs_reply فقط dir=inbound و is_reply=FALSE — «بی‌پاسخ»
--     بدون full-scan در inbox.

CREATE TABLE IF NOT EXISTS conversation_messages (
    id                  BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant_id           UUID        NOT NULL,
    contact_id          UUID        NOT NULL
                        REFERENCES customer_messenger_contacts (id),
    platform            TEXT        NOT NULL,
    direction           TEXT        NOT NULL CHECK (direction IN ('in', 'out', 'bot')),
    -- شناسهٔ پیام در پیام‌رسان: update_id ورودی / external_message_id خروجی
    external_message_id TEXT        NOT NULL,
    text_content        TEXT        NOT NULL DEFAULT '',
    -- از چه مسیری آمده: webhook / send_worker / operator
    origin              TEXT        NOT NULL,
    occurred_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- حلقهٔ پاسخ: id پیام ورودی‌ای که این خروجی به آن پاسخ داده
    reply_to_id         BIGINT      REFERENCES conversation_messages (id),
    -- آیا به این پیام (ورودی) پاسخی داده شده؟ (INHERIT قید یکتایی بعد از درج)
    is_reply            BOOLEAN     NOT NULL DEFAULT FALSE,
    sent_by             TEXT        NOT NULL DEFAULT 'system',
    -- برای خروجی‌ها: کد پیگیری/آیتم ارسال مرتبط
    ref_code            TEXT,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- نگهبان یکتایی پیام در سطح (مستأجر، پلتفرم، شناسهٔ بیرونی)
CREATE UNIQUE INDEX IF NOT EXISTS uq_conversation_msg_external
    ON conversation_messages (tenant_id, platform, external_message_id);

CREATE INDEX IF NOT EXISTS ix_conversation_contact_time
    ON conversation_messages (tenant_id, contact_id, occurred_at DESC);

CREATE INDEX IF NOT EXISTS ix_conversation_platform_contact_time
    ON conversation_messages (tenant_id, platform, contact_id, occurred_at DESC);

CREATE INDEX IF NOT EXISTS ix_conversation_tenant_time
    ON conversation_messages (tenant_id, occurred_at DESC);

-- «پیام ورودی بی‌پاسخ» — ستون نیازهای inbox؛ فقط ردیف‌های مهم کوچک است
CREATE INDEX IF NOT EXISTS ix_conversation_needs_reply
    ON conversation_messages (tenant_id, contact_id, occurred_at DESC)
    WHERE direction = 'in' AND is_reply = FALSE;
