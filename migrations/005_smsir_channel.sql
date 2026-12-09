-- ============================================================================
-- Sales Hub Messaging — Migration 005: کانال پیامک واقعی SMS.ir (IPeCompany)
--
-- «سفیر بله» فقط به کاربرانِ دارای اکانت بله می‌رسد (خطای 17 NotBaleUser).
-- برای مشتریانی که بله ندارند، پیامک واقعی GSM از پنل SMS.ir شرکت IPeCompany
-- (github.com/IPeCompany — پکیج رسمی SmsPanelV2.Python) پشتیبانی می‌شود:
--   POST /v1/send/bulk/   هدر X-API-KEY   {lineNumber, MessageText, Mobiles}
-- پیامک واقعی پیوست فایل ندارد → کمپین با smsir فقط-متن است (متن شامل
-- لینک استارت ربات بله؛ فایل پس از استارت، در بله ارسال می‌شود).
--
-- CHECKهای platform باید مقدار جدید 'smsir' را بپذیرند.
-- ============================================================================

ALTER TABLE messenger_connections
    DROP CONSTRAINT IF EXISTS messenger_connections_platform_check;
ALTER TABLE messenger_connections
    ADD CONSTRAINT messenger_connections_platform_check
    CHECK (platform IN ('bale', 'bale_safir', 'smsir',
                        'eitaa', 'rubika', 'telegram_bot', 'telegram_user'));

ALTER TABLE customer_messenger_contacts
    DROP CONSTRAINT IF EXISTS customer_messenger_contacts_platform_check;
ALTER TABLE customer_messenger_contacts
    ADD CONSTRAINT customer_messenger_contacts_platform_check
    CHECK (platform IN ('bale', 'bale_safir', 'smsir',
                        'eitaa', 'rubika', 'telegram_bot', 'telegram_user'));
