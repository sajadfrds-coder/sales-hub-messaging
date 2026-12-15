/* ============================================================================
 * seed_demo_crm_console.js — ثبت ۵۰ بیمار + رکوردهای «فرم پذیرش پلی‌کلینیک»
 * در CRM پیام‌گستر (نسخهٔ مرورگری — بدون نیاز به پایتون)
 *
 * کارها (مطابق scripts/seed_demo_crm.py):
 *   ۱) کشف سرویس‌های SOAP و احراز هویت با admin
 *   ۲) دریافت فهرست انواع CRM و انتخاب خودکار نوع هویت (ترجیح: «بیمار»)
 *   ۳) ثبت ۵۰ بیمار به‌عنوان هویت از طریق IPerson.svc → SavePerson
 *      (با تشخیص تکراری از روی شماره موبایل — اجرای دوباره بی‌خطر است)
 *   ۴) ثبت رکورد «فرم پذیرش پلی‌کلینیک» برای هر بیمار از طریق IForm.svc →
 *      SaveForm (در بخش سوابق همان هویت دیده می‌شود)
 *
 * طرز اجرا:
 *   ۱) در مرورگر، سایت CRM (taravatebaran.demo.payamgostar.com) را باز کنید
 *      (لازم نیست حتماً لاگین باشید؛ کافی است صفحهٔ CRM روی همین دامنه باز باشد)
 *   ۲) کلید F12 → تب Console
 *   ۳) تمام این فایل را کپی و در کنسول paste کنید و Enter بزنید
 *   ۴) گزارش پیشرفت را بخوانید (~۱ دقیقه برای ۵۰ بیمار)
 *
 * نکته‌ها:
 *   - قبل از مرحلهٔ ۴، اگر «فرم پذیرش پلی‌کلینیک» هنوز در فرم‌ساز ساخته
 *     نشده باشد، اسکریپت فقط هویت‌ها را ثبت می‌کند و دستور ساخت فرم را
 *     چاپ می‌کند؛ بعد از ساخت فرم، دوباره paste کنید تا رکوردها ثبت شوند.
 *   - امنیت: اعتبارنامه فقط بین این مرورگر و خود سرور پیام‌گستر می‌رود
 *     (درخواست same-origin است؛ هیچ واسطه‌ای در کار نیست).
 *   - توقف اضطراری وسط کار: در کنسول بنویسید  __PG_SEED_STOP = true
 *   - نتیجهٔ نهایی در متغیر  __PG_SEED_RESULT  هم قرار می‌گیرد.
 * ==========================================================================*/
(async () => {
  'use strict';

  if (window.__PG_SEED_RUNNING) {
    console.warn('[پلی‌کلینیک] یک اجرای قبلی هنوز در جریان است؛ کمی صبر کنید یا __PG_SEED_STOP = true بگذارید.');
    return;
  }
  window.__PG_SEED_RUNNING = true;
  window.__PG_SEED_STOP = false;

  const CONFIG = {
    username: 'admin',      // نام کاربری CRM
    password: 'admin',      // رمز عبور CRM
    total: 50,              // تعداد بیماران
    formName: 'پلی‌کلینیک', // الگوی نام فرم برای جست‌وجو در انواع CRM
    personCode: '',          // اختیاری: کد نوع هویت (مثلاً 'person' یا 'patient')
    formCode: '',            // اختیاری: کد نوع فرم
    delayMs: 350,            // فاصلهٔ بین ثبت‌ها (میلی‌ثانیه)
    dryRun: false,           // true = فقط تمرین، بدون ثبت واقعی
    skipIdentities: false,   // true = ثبت هویت‌ها رد می‌شود
    skipForms: false,        // true = ثبت رکورد فرم رد می‌شود
  };
  // قابل تنظیم بدون ویرایش فایل: window.__PG_SEED_CONFIG_OVERRIDE = { skipForms: true }
  Object.assign(CONFIG, (window.__PG_SEED_CONFIG_OVERRIDE || {}));

  const BASE = location.origin;
  const SERVICES = {
    auth: '/Services/API/IAuthentication.svc',
    person: '/Services/API/IPerson.svc',
    identity: '/Services/API/IIdentity.svc',
    form: '/Services/API/IForm.svc',
    type: '/Services/API/ICrmObjectType.svc',
  };
  const NS_DC = 'http://schemas.datacontract.org/2004/07/Septa.PayamGostar.ServiceLayer.Contract.PGContracts.DataContracts';
  const NS_ARR = 'http://schemas.microsoft.com/2003/10/Serialization/Arrays';
  const ZERO_GUID = '00000000-0000-0000-0000-000000000000';
  const GUID_RE = /^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$/;

  let dcNs = true; // اگر سرور خطای deserialize داد، خودکار false می‌شود

  const log = (...a) => console.log('[پلی‌کلینیک]', ...a);
  const warn = (...a) => console.warn('[پلی‌کلینیک]', ...a);
  const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
  const esc = (s) => String(s).replace(/[&<>"]/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));

  // ------------------------------------------------------------ dataset (50 بیمار — همان دادهٔ scripts/seed_demo_crm.py)
  const PATIENTS = [
 {"first": "علی", "last": "حسینی", "gender": "مرد", "mobile": "09120001824", "national": "6001338906", "birth": "2006-04-23T00:00:00", "email": "patient01@example.com", "city": "شیراز", "address": "شیراز، خیابان شهید بهشتی، پلاک 108", "department": "داخلی", "doctor": "دکتر سمیرا رستمی", "service": "واکسیناسیون", "amount": 400000, "status": "در حال درمان", "visitDate": "2026-11-17"},
 {"first": "زهرا", "last": "شریفی", "gender": "زن", "mobile": "09130015574", "national": "4235116150", "birth": "1993-10-09T00:00:00", "email": "patient02@example.com", "city": "تبریز", "address": "تبریز، خیابان ولیعصر، پلاک 187", "department": "پوست و مو", "doctor": "دکتر حسن توکلی", "service": "سونوگرافی", "amount": 800000, "status": "پذیرش‌شده", "visitDate": "2026-11-11"},
 {"first": "محمد", "last": "کاظمی", "gender": "مرد", "mobile": "09190025925", "national": "9310341319", "birth": "1995-05-15T00:00:00", "email": "patient03@example.com", "city": "شیراز", "address": "شیراز، بلوار فردوس، پلاک 42", "department": "ارتوپدی", "doctor": "دکتر حسن توکلی", "service": "آزمایش خون", "amount": 650000, "status": "پذیرش‌شده", "visitDate": "2026-11-23"},
 {"first": "فاطمه", "last": "کریمی", "gender": "زن", "mobile": "09350038751", "national": "3276483505", "birth": "1985-01-26T00:00:00", "email": "patient04@example.com", "city": "تهران", "address": "تهران، خیابان دماوند، پلاک 69", "department": "مغز و اعصاب", "doctor": "دکتر رضا امیرزاده", "service": "رادیوگرافی", "amount": 250000, "status": "تکمیل‌شده", "visitDate": "2026-12-02"},
 {"first": "رضا", "last": "یوسفی", "gender": "مرد", "mobile": "09300048179", "national": "6724238846", "birth": "1998-10-13T00:00:00", "email": "patient05@example.com", "city": "تهران", "address": "تهران، بلوار کشاورز، پلاک 36", "department": "داخلی", "doctor": "دکتر حسن توکلی", "service": "آزمایش خون", "amount": 1200000, "status": "پذیرش‌شده", "visitDate": "2026-11-14"},
 {"first": "مریم", "last": "مرادی", "gender": "زن", "mobile": "09330052621", "national": "6916697849", "birth": "2006-01-22T00:00:00", "email": "patient06@example.com", "city": "قم", "address": "قم، خیابان انقلاب، پلاک 175", "department": "گوش و حلق و بینی", "doctor": "دکتر حسن توکلی", "service": "سونوگرافی", "amount": 1200000, "status": "تکمیل‌شده", "visitDate": "2026-11-28"},
 {"first": "حسین", "last": "موسوی", "gender": "مرد", "mobile": "09380067123", "national": "2704828148", "birth": "2003-10-07T00:00:00", "email": "patient07@example.com", "city": "تهران", "address": "تهران، بلوار فردوس، پلاک 196", "department": "قلب و عروق", "doctor": "دکتر مریم اسدی", "service": "فیزیوتراپی", "amount": 400000, "status": "تکمیل‌شده", "visitDate": "2026-11-11"},
 {"first": "سارا", "last": "عبدی", "gender": "زن", "mobile": "09010078005", "national": "1718227825", "birth": "1987-09-28T00:00:00", "email": "patient08@example.com", "city": "اصفهان", "address": "اصفهان، خیابان دماوند، پلاک 55", "department": "ارتوپدی", "doctor": "دکتر مهناز فرهادی", "service": "فیزیوتراپی", "amount": 1200000, "status": "پذیرش‌شده", "visitDate": "2026-11-01"},
 {"first": "امیر", "last": "سلطانی", "gender": "مرد", "mobile": "09020087177", "national": "8713315099", "birth": "2006-04-19T00:00:00", "email": "patient09@example.com", "city": "تهران", "address": "تهران، خیابان ولیعصر، پلاک 19", "department": "اطفال", "doctor": "دکتر مریم اسدی", "service": "فیزیوتراپی", "amount": 1800000, "status": "پذیرش‌شده", "visitDate": "2026-11-05"},
 {"first": "نرگس", "last": "قاسمی", "gender": "زن", "mobile": "09390091160", "national": "8347382999", "birth": "2001-04-26T00:00:00", "email": "patient10@example.com", "city": "کرج", "address": "کرج، خیابان دماوند، پلاک 49", "department": "گوش و حلق و بینی", "doctor": "دکتر مهناز فرهادی", "service": "واکسیناسیون", "amount": 250000, "status": "در حال درمان", "visitDate": "2026-12-09"},
 {"first": "مهدی", "last": "اکبری", "gender": "مرد", "mobile": "09120107651", "national": "8726247313", "birth": "1999-09-04T00:00:00", "email": "patient11@example.com", "city": "تهران", "address": "تهران، خیابان شهید بهشتی، پلاک 215", "department": "زنان و زایمان", "doctor": "دکتر سمیرا رستمی", "service": "واکسیناسیون", "amount": 250000, "status": "تکمیل‌شده", "visitDate": "2026-12-10"},
 {"first": "لیلا", "last": "احمدی", "gender": "زن", "mobile": "09130117956", "national": "7360260647", "birth": "2000-05-14T00:00:00", "email": "patient12@example.com", "city": "قم", "address": "قم، خیابان شهید بهشتی، پلاک 170", "department": "ارتوپدی", "doctor": "دکتر علی قدیری", "service": "ویزیت تخصصی", "amount": 1800000, "status": "پذیرش‌شده", "visitDate": "2026-11-14"},
 {"first": "سعید", "last": "جعفری", "gender": "مرد", "mobile": "09190129489", "national": "8050097889", "birth": "1981-01-17T00:00:00", "email": "patient13@example.com", "city": "تهران", "address": "تهران، خیابان آزادی، پلاک 18", "department": "زنان و زایمان", "doctor": "دکتر مهناز فرهادی", "service": "مشاوره", "amount": 1200000, "status": "در حال درمان", "visitDate": "2026-12-11"},
 {"first": "شیما", "last": "نجفی", "gender": "زن", "mobile": "09350139333", "national": "3990916998", "birth": "2004-06-09T00:00:00", "email": "patient14@example.com", "city": "تهران", "address": "تهران، بلوار فردوس، پلاک 62", "department": "آزمایشگاه", "doctor": "دکتر زهرا نیک‌نام", "service": "چکاپ کامل", "amount": 650000, "status": "پذیرش‌شده", "visitDate": "2026-11-20"},
 {"first": "حامد", "last": "محمدی", "gender": "مرد", "mobile": "09300145180", "national": "1079911839", "birth": "2003-05-05T00:00:00", "email": "patient15@example.com", "city": "تهران", "address": "تهران، خیابان انقلاب، پلاک 63", "department": "قلب و عروق", "doctor": "دکتر زهرا نیک‌نام", "service": "ویزیت تخصصی", "amount": 650000, "status": "پذیرش‌شده", "visitDate": "2026-11-27"},
 {"first": "الهام", "last": "صادقی", "gender": "زن", "mobile": "09330159086", "national": "4124118244", "birth": "1989-10-07T00:00:00", "email": "patient16@example.com", "city": "قم", "address": "قم، بلوار فردوس، پلاک 53", "department": "قلب و عروق", "doctor": "دکتر کاوه سلیمی", "service": "سونوگرافی", "amount": 1800000, "status": "تکمیل‌شده", "visitDate": "2026-11-05"},
 {"first": "بهنام", "last": "امینی", "gender": "مرد", "mobile": "09380160832", "national": "1640052429", "birth": "1999-09-23T00:00:00", "email": "patient17@example.com", "city": "تهران", "address": "تهران، خیابان شهید بهشتی، پلاک 3", "department": "رادیولوژی", "doctor": "دکتر سمیرا رستمی", "service": "ویزیت تخصصی", "amount": 250000, "status": "تکمیل‌شده", "visitDate": "2026-12-11"},
 {"first": "پریسا", "last": "رضایی", "gender": "زن", "mobile": "09010176049", "national": "9826204501", "birth": "1993-04-22T00:00:00", "email": "patient18@example.com", "city": "تهران", "address": "تهران، خیابان انقلاب، پلاک 91", "department": "پوست و مو", "doctor": "دکتر سمیرا رستمی", "service": "رادیوگرافی", "amount": 2500000, "status": "تکمیل‌شده", "visitDate": "2026-11-10"},
 {"first": "آرش", "last": "نوری", "gender": "مرد", "mobile": "09020182662", "national": "2602563420", "birth": "1977-07-28T00:00:00", "email": "patient19@example.com", "city": "تهران", "address": "تهران، خیابان میرداماد، پلاک 57", "department": "زنان و زایمان", "doctor": "دکتر علی قدیری", "service": "ویزیت تخصصی", "amount": 400000, "status": "پذیرش‌شده", "visitDate": "2026-11-16"},
 {"first": "نگار", "last": "رحیمی", "gender": "زن", "mobile": "09390193164", "national": "6541458685", "birth": "1992-01-04T00:00:00", "email": "patient20@example.com", "city": "تهران", "address": "تهران، خیابان آزادی، پلاک 149", "department": "پوست و مو", "doctor": "دکتر رضا امیرزاده", "service": "فیزیوتراپی", "amount": 650000, "status": "پذیرش‌شده", "visitDate": "2026-12-13"},
 {"first": "کیان", "last": "حسینی", "gender": "مرد", "mobile": "09120207149", "national": "9816934061", "birth": "1971-09-26T00:00:00", "email": "patient21@example.com", "city": "مشهد", "address": "مشهد، بلوار کشاورز، پلاک 94", "department": "گوش و حلق و بینی", "doctor": "دکتر رضا امیرزاده", "service": "مشاوره", "amount": 800000, "status": "تکمیل‌شده", "visitDate": "2026-12-11"},
 {"first": "مهسا", "last": "شریفی", "gender": "زن", "mobile": "09130214920", "national": "8465648239", "birth": "1997-11-13T00:00:00", "email": "patient22@example.com", "city": "شیراز", "address": "شیراز، خیابان آزادی، پلاک 158", "department": "داخلی", "doctor": "دکتر زهرا نیک‌نام", "service": "سونوگرافی", "amount": 1200000, "status": "پذیرش‌شده", "visitDate": "2026-11-26"},
 {"first": "فرهاد", "last": "کاظمی", "gender": "مرد", "mobile": "09190223443", "national": "6995777387", "birth": "2001-12-06T00:00:00", "email": "patient23@example.com", "city": "شیراز", "address": "شیراز، خیابان انقلاب، پلاک 73", "department": "گوش و حلق و بینی", "doctor": "دکتر حسن توکلی", "service": "رادیوگرافی", "amount": 1200000, "status": "در حال درمان", "visitDate": "2026-11-03"},
 {"first": "آیدا", "last": "کریمی", "gender": "زن", "mobile": "09350235085", "national": "3320037919", "birth": "2000-07-21T00:00:00", "email": "patient24@example.com", "city": "اصفهان", "address": "اصفهان، بلوار کشاورز، پلاک 184", "department": "زنان و زایمان", "doctor": "دکتر سمیرا رستمی", "service": "ویزیت تخصصی", "amount": 1800000, "status": "پذیرش‌شده", "visitDate": "2026-11-21"},
 {"first": "سامان", "last": "یوسفی", "gender": "مرد", "mobile": "09300241746", "national": "6328708319", "birth": "2000-03-26T00:00:00", "email": "patient25@example.com", "city": "کرج", "address": "کرج، خیابان شهید بهشتی، پلاک 144", "department": "دندانپزشکی", "doctor": "دکتر مهناز فرهادی", "service": "چکاپ کامل", "amount": 1200000, "status": "تکمیل‌شده", "visitDate": "2026-11-25"},
 {"first": "رویا", "last": "مرادی", "gender": "زن", "mobile": "09330252607", "national": "7743487342", "birth": "1999-02-23T00:00:00", "email": "patient26@example.com", "city": "تهران", "address": "تهران، بلوار کشاورز، پلاک 70", "department": "اطفال", "doctor": "دکتر سمیرا رستمی", "service": "آزمایش خون", "amount": 650000, "status": "تکمیل‌شده", "visitDate": "2026-11-25"},
 {"first": "پویا", "last": "موسوی", "gender": "مرد", "mobile": "09380263788", "national": "6231665879", "birth": "1997-01-07T00:00:00", "email": "patient27@example.com", "city": "تهران", "address": "تهران، خیابان دماوند، پلاک 198", "department": "مغز و اعصاب", "doctor": "دکتر مهناز فرهادی", "service": "چکاپ کامل", "amount": 1200000, "status": "پذیرش‌شده", "visitDate": "2026-11-01"},
 {"first": "شیرین", "last": "عبدی", "gender": "زن", "mobile": "09010270096", "national": "5466889377", "birth": "1985-05-14T00:00:00", "email": "patient28@example.com", "city": "کرج", "address": "کرج، خیابان ولیعصر، پلاک 100", "department": "پوست و مو", "doctor": "دکتر سمیرا رستمی", "service": "چکاپ کامل", "amount": 650000, "status": "در حال درمان", "visitDate": "2026-11-03"},
 {"first": "ناصر", "last": "سلطانی", "gender": "مرد", "mobile": "09020282091", "national": "9806990161", "birth": "1979-08-06T00:00:00", "email": "patient29@example.com", "city": "تهران", "address": "تهران، خیابان کارگر، پلاک 98", "department": "گوش و حلق و بینی", "doctor": "دکتر مهناز فرهادی", "service": "سونوگرافی", "amount": 650000, "status": "پذیرش‌شده", "visitDate": "2026-12-02"},
 {"first": "یلدا", "last": "قاسمی", "gender": "زن", "mobile": "09390296906", "national": "4170805313", "birth": "1973-01-08T00:00:00", "email": "patient30@example.com", "city": "تهران", "address": "تهران، خیابان ولیعصر، پلاک 160", "department": "آزمایشگاه", "doctor": "دکتر حسن توکلی", "service": "رادیوگرافی", "amount": 400000, "status": "پذیرش‌شده", "visitDate": "2026-11-30"},
 {"first": "یاسر", "last": "اکبری", "gender": "مرد", "mobile": "09120307619", "national": "4529912418", "birth": "1972-05-19T00:00:00", "email": "patient31@example.com", "city": "شیراز", "address": "شیراز، خیابان دماوند، پلاک 102", "department": "رادیولوژی", "doctor": "دکتر علی قدیری", "service": "مشاوره", "amount": 1800000, "status": "پذیرش‌شده", "visitDate": "2026-12-03"},
 {"first": "هانیه", "last": "احمدی", "gender": "زن", "mobile": "09130314941", "national": "9190586514", "birth": "2003-11-11T00:00:00", "email": "patient32@example.com", "city": "تهران", "address": "تهران، خیابان دماوند، پلاک 211", "department": "گوش و حلق و بینی", "doctor": "دکتر کاوه سلیمی", "service": "آزمایش خون", "amount": 800000, "status": "پذیرش‌شده", "visitDate": "2026-12-09"},
 {"first": "بهزاد", "last": "جعفری", "gender": "مرد", "mobile": "09190327135", "national": "2849877697", "birth": "1988-06-28T00:00:00", "email": "patient33@example.com", "city": "تهران", "address": "تهران، خیابان انقلاب، پلاک 72", "department": "مغز و اعصاب", "doctor": "دکتر مهناز فرهادی", "service": "فیزیوتراپی", "amount": 800000, "status": "تکمیل‌شده", "visitDate": "2026-11-30"},
 {"first": "ترانه", "last": "نجفی", "gender": "زن", "mobile": "09350330470", "national": "7527354542", "birth": "1988-09-01T00:00:00", "email": "patient34@example.com", "city": "مشهد", "address": "مشهد، بلوار کشاورز، پلاک 22", "department": "زنان و زایمان", "doctor": "دکتر کاوه سلیمی", "service": "چکاپ کامل", "amount": 400000, "status": "پذیرش‌شده", "visitDate": "2026-11-19"},
 {"first": "سینا", "last": "محمدی", "gender": "مرد", "mobile": "09300347342", "national": "7885685578", "birth": "1988-05-09T00:00:00", "email": "patient35@example.com", "city": "تهران", "address": "تهران، خیابان انقلاب، پلاک 185", "department": "قلب و عروق", "doctor": "دکتر سمیرا رستمی", "service": "رادیوگرافی", "amount": 400000, "status": "پذیرش‌شده", "visitDate": "2026-11-25"},
 {"first": "سپیده", "last": "صادقی", "gender": "زن", "mobile": "09330353545", "national": "7498941341", "birth": "1985-06-06T00:00:00", "email": "patient36@example.com", "city": "تهران", "address": "تهران، خیابان ولیعصر، پلاک 182", "department": "داخلی", "doctor": "دکتر زهرا نیک‌نام", "service": "آزمایش خون", "amount": 1200000, "status": "پذیرش‌شده", "visitDate": "2026-12-07"},
 {"first": "میلاد", "last": "امینی", "gender": "مرد", "mobile": "09380368042", "national": "1094777528", "birth": "1974-05-28T00:00:00", "email": "patient37@example.com", "city": "کرج", "address": "کرج، خیابان انقلاب، پلاک 211", "department": "مغز و اعصاب", "doctor": "دکتر مریم اسدی", "service": "آزمایش خون", "amount": 250000, "status": "پذیرش‌شده", "visitDate": "2026-11-20"},
 {"first": "فریبا", "last": "رضایی", "gender": "زن", "mobile": "09010372444", "national": "9413186995", "birth": "1985-09-13T00:00:00", "email": "patient38@example.com", "city": "کرج", "address": "کرج، خیابان میرداماد، پلاک 77", "department": "ارتوپدی", "doctor": "دکتر مریم اسدی", "service": "مشاوره", "amount": 2500000, "status": "تکمیل‌شده", "visitDate": "2026-11-08"},
 {"first": "احسان", "last": "نوری", "gender": "مرد", "mobile": "09020383404", "national": "3412328121", "birth": "1971-07-15T00:00:00", "email": "patient39@example.com", "city": "قم", "address": "قم، بلوار آفریقا، پلاک 121", "department": "رادیولوژی", "doctor": "دکتر زهرا نیک‌نام", "service": "چکاپ کامل", "amount": 650000, "status": "پذیرش‌شده", "visitDate": "2026-12-13"},
 {"first": "مرضیه", "last": "رحیمی", "gender": "زن", "mobile": "09390391166", "national": "3493618328", "birth": "1988-03-03T00:00:00", "email": "patient40@example.com", "city": "تهران", "address": "تهران، خیابان آزادی، پلاک 203", "department": "مغز و اعصاب", "doctor": "دکتر زهرا نیک‌نام", "service": "چکاپ کامل", "amount": 650000, "status": "تکمیل‌شده", "visitDate": "2026-11-07"},
 {"first": "علی", "last": "حسینی", "gender": "مرد", "mobile": "09120402037", "national": "7464887719", "birth": "1973-07-24T00:00:00", "email": "patient41@example.com", "city": "تهران", "address": "تهران، بلوار آفریقا، پلاک 65", "department": "آزمایشگاه", "doctor": "دکتر مریم اسدی", "service": "سونوگرافی", "amount": 250000, "status": "پذیرش‌شده", "visitDate": "2026-12-10"},
 {"first": "زهرا", "last": "شریفی", "gender": "زن", "mobile": "09130419441", "national": "7175655126", "birth": "1992-07-23T00:00:00", "email": "patient42@example.com", "city": "کرج", "address": "کرج، خیابان کارگر، پلاک 170", "department": "اطفال", "doctor": "دکتر رضا امیرزاده", "service": "سونوگرافی", "amount": 800000, "status": "پذیرش‌شده", "visitDate": "2026-11-10"},
 {"first": "محمد", "last": "کاظمی", "gender": "مرد", "mobile": "09190425296", "national": "1680876031", "birth": "2004-06-20T00:00:00", "email": "patient43@example.com", "city": "تبریز", "address": "تبریز، خیابان میرداماد، پلاک 161", "department": "قلب و عروق", "doctor": "دکتر سمیرا رستمی", "service": "سونوگرافی", "amount": 800000, "status": "پذیرش‌شده", "visitDate": "2026-12-12"},
 {"first": "فاطمه", "last": "کریمی", "gender": "زن", "mobile": "09350437178", "national": "7109324801", "birth": "2006-07-03T00:00:00", "email": "patient44@example.com", "city": "تهران", "address": "تهران، خیابان انقلاب، پلاک 119", "department": "دندانپزشکی", "doctor": "دکتر زهرا نیک‌نام", "service": "سونوگرافی", "amount": 250000, "status": "تکمیل‌شده", "visitDate": "2026-11-04"},
 {"first": "رضا", "last": "یوسفی", "gender": "مرد", "mobile": "09300446807", "national": "7737826394", "birth": "2003-12-05T00:00:00", "email": "patient45@example.com", "city": "تهران", "address": "تهران، خیابان کارگر، پلاک 198", "department": "قلب و عروق", "doctor": "دکتر زهرا نیک‌نام", "service": "ویزیت تخصصی", "amount": 2500000, "status": "پذیرش‌شده", "visitDate": "2026-11-19"},
 {"first": "مریم", "last": "مرادی", "gender": "زن", "mobile": "09330454634", "national": "4997278750", "birth": "1992-09-25T00:00:00", "email": "patient46@example.com", "city": "مشهد", "address": "مشهد، خیابان دماوند، پلاک 117", "department": "زنان و زایمان", "doctor": "دکتر مهناز فرهادی", "service": "رادیوگرافی", "amount": 650000, "status": "تکمیل‌شده", "visitDate": "2026-12-03"},
 {"first": "حسین", "last": "موسوی", "gender": "مرد", "mobile": "09380466730", "national": "8951718700", "birth": "1980-07-28T00:00:00", "email": "patient47@example.com", "city": "شیراز", "address": "شیراز، خیابان آزادی، پلاک 20", "department": "رادیولوژی", "doctor": "دکتر مهناز فرهادی", "service": "مشاوره", "amount": 800000, "status": "پذیرش‌شده", "visitDate": "2026-11-29"},
 {"first": "سارا", "last": "عبدی", "gender": "زن", "mobile": "09010475383", "national": "8657809133", "birth": "1989-04-24T00:00:00", "email": "patient48@example.com", "city": "تهران", "address": "تهران، خیابان دماوند، پلاک 26", "department": "اطفال", "doctor": "دکتر کاوه سلیمی", "service": "آزمایش خون", "amount": 2500000, "status": "تکمیل‌شده", "visitDate": "2026-11-05"},
 {"first": "امیر", "last": "سلطانی", "gender": "مرد", "mobile": "09020484906", "national": "3869222190", "birth": "1995-10-22T00:00:00", "email": "patient49@example.com", "city": "تهران", "address": "تهران، خیابان میرداماد، پلاک 150", "department": "ارتوپدی", "doctor": "دکتر کاوه سلیمی", "service": "سونوگرافی", "amount": 400000, "status": "پذیرش‌شده", "visitDate": "2026-12-01"},
 {"first": "نرگس", "last": "قاسمی", "gender": "زن", "mobile": "09390490153", "national": "7482175946", "birth": "1998-12-09T00:00:00", "email": "patient50@example.com", "city": "کرج", "address": "کرج، خیابان کارگر، پلاک 51", "department": "پوست و مو", "doctor": "دکتر رضا امیرزاده", "service": "سونوگرافی", "amount": 800000, "status": "پذیرش‌شده", "visitDate": "2026-11-15"}
];
  const patients = PATIENTS.slice(0, Math.max(1, Math.min(CONFIG.total || 50, PATIENTS.length)));

  // ------------------------------------------------------------ XML builders (DataContract پیام‌گستر)
  const BASE_ORDER = ['CreatDate', 'CrmId', 'CrmObjectTypeCode', 'CrmObjectTypeIndex', 'CrmObjectTypeName', 'ExtendedProperties', 'ModifyDate', 'ParentCrmObjectId', 'ProcessStage', 'RefId', 'Tags'];
  const IDENTITY_ORDER = ['AddressContacts', 'Balance', 'Categories', 'Classification', 'ColorName', 'CustomerDate', 'CustomerNumber', 'DontEmail', 'DontFax', 'DontPhoneCall', 'DontSms', 'DontSocialSms', 'Emails', 'IdentityType', 'NickName', 'OtherUsername', 'PhoneContacts', 'SaleUsername', 'SourceType', 'SupportUsername', 'Website'];
  const PERSON_ORDER = ['AreasOfInterest', 'BirthDate', 'Children', 'CreditType', 'Degree', 'Employees', 'FacebookUsername', 'FirstName', 'Gender', 'Hobbies', 'LastName', 'MannerType', 'NationalCode', 'PaymentStatusType', 'PersonPrefix', 'PrefferedContactType', 'Spouse'];
  const GENERAL_ORDER = ['Description', 'IdentityId', 'Subject'];

  const pre = () => (dcNs ? 'd1:' : '');
  const ipre = () => (dcNs ? 'd2:' : '');
  const tfield = (name, value) => `<tem:${name}>${esc(value)}</tem:${name}>`;
  const sfield = (name, value) => (value === null || value === undefined || String(value) === '') ? '' : `<${pre()}${name}>${esc(value)}</${pre()}${name}>`;
  const sbool = (name, value) => `<${pre()}${name}>${value ? 'true' : 'false'}</${pre()}${name}>`;
  const sstrings = (name, items) => (!items || !items.length) ? '' : `<${pre()}${name}>${items.map((x) => `<${ipre()}string>${esc(x)}</${ipre()}string>`).join('')}</${pre()}${name}>`;
  const sProps = (props) => (!props || !props.length) ? '' : `<${pre()}ExtendedProperties>${props.map((p) => `<${pre()}BaseCrmObjectExtendedPropertyInfo>${sfield('Name', p.Name)}${sfield('UserKey', p.UserKey || p.Name)}${sfield('Value', p.Value)}</${pre()}BaseCrmObjectExtendedPropertyInfo>`).join('')}</${pre()}ExtendedProperties>`;
  const sPhones = (phones) => (!phones || !phones.length) ? '' : `<${pre()}PhoneContacts>${phones.map((p) => `<${pre()}IdentityContactPhone>${sbool('IsDefault', p.IsDefault)}${sfield('PhoneNumber', p.PhoneNumber)}${sfield('PhoneType', p.PhoneType)}</${pre()}IdentityContactPhone>`).join('')}</${pre()}PhoneContacts>`;
  const sAddresses = (addrs) => (!addrs || !addrs.length) ? '' : `<${pre()}AddressContacts>${addrs.map((p) => `<${pre()}IdentityContactAddress>${sbool('IsDefault', p.IsDefault)}${sfield('Address', p.Address)}${sfield('AddressType', p.AddressType)}${sfield('City', p.City)}${sfield('Country', p.Country)}</${pre()}IdentityContactAddress>`).join('')}</${pre()}AddressContacts>`;

  const SPECIAL = {
    Tags: (v) => sstrings('Tags', v), Emails: (v) => sstrings('Emails', v),
    ExtendedProperties: sProps,
    PhoneContacts: sPhones, AddressContacts: sAddresses,
    DontEmail: (v) => sbool('DontEmail', v), DontFax: (v) => sbool('DontFax', v),
    DontPhoneCall: (v) => sbool('DontPhoneCall', v), DontSms: (v) => sbool('DontSms', v),
    DontSocialSms: (v) => sbool('DontSocialSms', v),
  };
  const serialize = (payload, order) => order.filter((n) => Object.prototype.hasOwnProperty.call(payload, n) && payload[n] !== null && payload[n] !== undefined)
    .map((n) => { const h = SPECIAL[n]; return h ? h(payload[n]) : sfield(n, payload[n]); }).join('');
  const personInner = (payload) => serialize(payload, [...BASE_ORDER, ...IDENTITY_ORDER, ...PERSON_ORDER]);
  const formInner = (payload) => serialize(payload, [...BASE_ORDER, ...GENERAL_ORDER]);

  const identityPayload = (p, personCode) => ({
    CrmObjectTypeCode: personCode,
    Tags: ['بیمار', 'پلی‌کلینیک'],
    AddressContacts: [{ IsDefault: true, Address: p.address, AddressType: 'منزل', City: p.city, Country: 'ایران' }],
    Emails: [p.email],
    IdentityType: 'حقیقی',
    PhoneContacts: [{ IsDefault: true, PhoneNumber: p.mobile, PhoneType: 'موبایل' }],
    FirstName: p.first, LastName: p.last, NationalCode: p.national, BirthDate: p.birth, Gender: p.gender,
  });
  const amountStr = (n) => n.toLocaleString('en-US');
  const formPayload = (p, formCode, crmId) => ({
    CrmObjectTypeCode: formCode,
    ExtendedProperties: [
      { Name: 'بخش', Value: p.department },
      { Name: 'پزشک', Value: p.doctor },
      { Name: 'نوع خدمت', Value: p.service },
      { Name: 'تاریخ پذیرش', Value: p.visitDate },
      { Name: 'مبلغ (تومان)', Value: amountStr(p.amount) },
      { Name: 'وضعیت', Value: p.status },
    ],
    Description: `پذیرش ${p.service} در بخش ${p.department} توسط ${p.doctor} — مبلغ ${amountStr(p.amount)} تومان — وضعیت: ${p.status}`,
    IdentityId: crmId,
    Subject: `پذیرش پلی‌کلینیک — ${p.first} ${p.last}`,
    Tags: ['پذیرش'],
  });

  // ------------------------------------------------------------ XML parse helpers
  const findAll = (root, name) => {
    const out = [];
    if (!root) return out;
    const walk = (el) => { if (el.localName === name) out.push(el); for (const c of Array.from(el.children)) walk(c); };
    walk(root.documentElement || root);
    return out;
  };
  const findFirst = (root, name) => findAll(root, name)[0] || null;
  const textOf = (el) => el ? (el.textContent || '').trim() : '';
  function bodyRoot(doc) {
    const body = findFirst(doc, 'Body');
    if (!body) return doc.documentElement;
    for (const c of Array.from(body.children)) if (c.localName !== 'Fault') return c;
    return doc.documentElement;
  }

  // ------------------------------------------------------------ SOAP plumbing
  async function fetchT(url, opts, ms) {
    const ctrl = new AbortController();
    const t = setTimeout(() => ctrl.abort(), ms || 45000);
    try { return await fetch(url, { ...opts, signal: ctrl.signal }); }
    finally { clearTimeout(t); }
  }

  async function soapCall(path, op, inner, iface) {
    const envelope = '<?xml version="1.0" encoding="utf-8"?>'
      + '<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/"'
      + ` xmlns:tem="http://tempuri.org/" xmlns:d1="${NS_DC}" xmlns:d2="${NS_ARR}">`
      + `<soap:Body><tem:${op}>${inner}</tem:${op}></soap:Body></soap:Envelope>`;
    const res = await fetchT(BASE + path, {
      method: 'POST',
      headers: { 'Content-Type': 'text/xml; charset=utf-8', 'SOAPAction': `http://tempuri.org/${iface}/${op}` },
      body: envelope,
    });
    const text = await res.text();
    const doc = new DOMParser().parseFromString(text, 'application/xml');
    if (findFirst(doc, 'parsererror')) {
      throw new Error('پاسخ XML معتبر نیست (احتمالاً صفحهٔ ورود/خطای سرور): ' + text.slice(0, 160));
    }
    const fault = findFirst(doc, 'Fault');
    if (fault) throw new Error('SOAP Fault: ' + (textOf(findFirst(fault, 'faultstring')) || text.slice(0, 160)));
    const rr = bodyRoot(doc);
    const status = textOf(findFirst(rr, 'Status'));
    const message = textOf(findFirst(rr, 'Message'));
    let crmId = textOf(findFirst(rr, 'CrmId'));
    if (crmId === ZERO_GUID) crmId = '';
    // SavePerson/SaveForm ممکن است فقط «خودِ Guid» را برگردانند (بدون پوشش Status/CrmId)؛
    // Authenticate هم ممکن است فقط «true» برگرداند.
    let raw = '';
    if (!crmId) {
      raw = (rr.textContent || '').trim();
      if (GUID_RE.test(raw)) crmId = raw;
    }
    const success = textOf(findFirst(rr, 'Success')).toLowerCase() === 'true'
      || status.toLowerCase() === 'success' || !!crmId || raw === 'true';
    return { success, message: message || status, crmId, status, root: rr };
  }

  const looksDeserialize = (m) => /deserializ/i.test(m || '');
  async function callWithFallback(path, op, iface, mkInner, userFields) {
    // هر دو نگاشت username/userName و هر دو سبک namespace امتحان می‌شود.
    let last = null;
    for (const uf of userFields) {
      const attempt = () => soapCall(path, op, mkInner(uf), iface);
      let r;
      try { r = await attempt(); }
      catch (e) { last = { success: false, message: String((e && e.message) || e), crmId: '' }; continue; }
      if (r.success) return r;
      last = r;
      if (looksDeserialize(r.message)) {
        const savedDc = dcNs; dcNs = false;
        try { r = await attempt(); } finally { dcNs = savedDc; }
        if (r.success) return r;
        last = r;
      }
    }
    return last || { success: false, message: 'فراخوانی انجام نشد', crmId: '' };
  }

  const auth = () => tfield('username', CONFIG.username) + tfield('password', CONFIG.password);
  const opAuthenticate = () => callWithFallback(SERVICES.auth, 'Authenticate', 'IAuthentication', (uf) => tfield(uf, CONFIG.username) + tfield('password', CONFIG.password), ['username', 'userName']);
  const opGetTypes = () => callWithFallback(SERVICES.type, 'GetCrmObjectTypeList', 'ICrmObjectType', (uf) => tfield(uf, CONFIG.username) + tfield('password', CONFIG.password), ['username', 'userName']);
  const opFindIdentityByPhone = (phone) => callWithFallback(SERVICES.identity, 'FindIdentityByPhoneNumber', 'IIdentity', (uf) => tfield(uf, CONFIG.username) + tfield('password', CONFIG.password) + tfield('phoneNumber', phone), ['username', 'userName']);
  const opSavePerson = (payload) => callWithFallback(SERVICES.person, 'SavePerson', 'IPerson', (uf) => tfield(uf, CONFIG.username) + tfield('password', CONFIG.password) + `<tem:person>${personInner(payload)}</tem:person>`, ['username', 'userName']);
  const opSaveForm = (payload) => callWithFallback(SERVICES.form, 'SaveForm', 'IForm', (uf) => tfield(uf, CONFIG.username) + tfield('password', CONFIG.password) + `<tem:formInfo>${formInner(payload)}</tem:formInfo>`, ['userName', 'username']);
  const opSearchFormCount = (typeKey) => callWithFallback(SERVICES.form, 'SearchForm', 'IForm', (uf) => tfield(uf, CONFIG.username) + tfield('password', CONFIG.password) + tfield('typeKey', typeKey) + tfield('query', ''), ['userName', 'username']);
  const opSearchPersonCount = () => callWithFallback(SERVICES.person, 'SearchPerson', 'IPerson', (uf) => tfield(uf, CONFIG.username) + tfield('password', CONFIG.password) + tfield('query', `Id != "${ZERO_GUID}"`), ['username', 'userName']);

  async function probeService(path) {
    for (const q of ['?singleWsdl', '?wsdl']) {
      try {
        const res = await fetchT(BASE + path + q, { method: 'GET' }, 30000);
        if (!res.ok) continue;
        const text = await res.text();
        const ops = [...new Set([...text.matchAll(/<(?:[A-Za-z0-9]+:)?operation[^>]*name="([^"]+)"/g)].map((m) => m[1]))];
        if (ops.length) return { ok: true, ops, via: q };
      } catch (e) { /* کاندیدای بعدی */ }
    }
    return { ok: false, ops: [], via: 'در دسترس نیست' };
  }

  function parseTypes(root) {
    return findAll(root, 'CrmObjectTypeBasicInfo').map((e) => ({
      CrmObjectType: textOf(findFirst(e, 'CrmObjectType')),
      UserKey: textOf(findFirst(e, 'UserKey')),
      Name: textOf(findFirst(e, 'Name')),
    }));
  }

  function countEls(root, listName, itemName) {
    let cnt = 0;
    for (const lst of findAll(root, listName)) for (const c of Array.from(lst.children)) if (c.localName === itemName) cnt++;
    return cnt;
  }

  // ------------------------------------------------------------ کد نوع‌ها
  const normFa = (s) => (s || '').replace(/ي/g, 'ی').replace(/ك/g, 'ک').toLowerCase().trim();
  function personCodeCandidates(types) {
    const score = (t) => {
      const nm = normFa(t.Name), uk = normFa(t.UserKey);
      if (nm.includes('بیمار') || uk.includes('patient')) return 3;
      return (nm.includes('حقیقی') || nm.includes('مشتری') || nm.includes('بیمار')) ? 1 : 0;
    };
    const cands = types.filter((t) => {
      const cat = normFa(t.CrmObjectType), uk = normFa(t.UserKey), nm = normFa(t.Name);
      return (cat.includes('person') || uk.includes('person') || cat.includes('identity') || uk.includes('identity'))
        && !nm.includes('حقوقی') && !cat.includes('organization') && !uk.includes('organization');
    }).sort((a, b) => score(b) - score(a));
    const codes = [];
    for (const t of cands) { const c = t.UserKey || t.CrmObjectType; if (c && !codes.includes(c)) codes.push(c); }
    return codes.length ? codes.slice(0, 5) : ['person'];
  }
  function formCandidates(types, formName) {
    let forms = types.filter((t) => normFa(t.CrmObjectType).includes('form') || normFa(t.Name).includes('فرم'));
    if (formName) {
      const needle = normFa(formName);
      const matched = forms.filter((t) => normFa(t.Name).includes(needle) || normFa(t.UserKey).includes(needle));
      if (matched.length) forms = matched;
    }
    return forms;
  }

  const FORM_INSTRUCTIONS = [
    'فرم پذیرش در این CRM پیدا نشد. «تعریف» فرم فقط از رابط کاربری پیام‌گستر ممکن است:',
    '  ۱) با مرورگر وارد CRM شوید (admin/admin)',
    '  ۲) به «مدیریت سیستم» ← «فرم‌ساز» بروید و فرم جدیدی بسازید',
    '  ۳) نام فرم را دقیقاً بگذارید: «فرم پذیرش پلی‌کلینیک پزشکی»',
    '  ۴) این ۶ فیلد را با همین نام‌ها اضافه کنید:',
    '       بخش | پزشک | نوع خدمت | تاریخ پذیرش | مبلغ (تومان) | وضعیت',
    '  ۵) فرم را ذخیره و فعال کنید و این اسکریپت را دوباره در کنسول paste کنید.',
    '  (اگر کد نوع فرم را می‌دانید، در CONFIG.formCode بگذارید تا مستقیم ثبت شود.)',
  ].join('\n');

  // ------------------------------------------------------------ main
  const created = [], skipped = [], failed = [];
  let fcCreated = 0, fcFailed = 0, formMissing = false;

  try {
    log('=== ثبت داده‌های دمو پلی‌کلینیک در پیام‌گستر ===');
    log('سرور:', BASE, '| کاربر:', CONFIG.username, '| تعداد:', patients.length, CONFIG.dryRun ? '| DRY-RUN' : '');
    if (!/payamgostar\.com$/i.test(location.hostname)) {
      warn('هشدار: این صفحه روی دامنهٔ پیام‌گستر باز نیست — مطمئن شوید سایت CRM باز است، وگرنه درخواست‌ها به سرور اشتباه می‌روند.');
    }

    log('');
    log('۱) کشف سرویس‌ها:');
    const probes = {};
    for (const [k, p] of Object.entries(SERVICES)) {
      probes[k] = await probeService(p);
      log('   ', p.padEnd(42), probes[k].ok ? `OK (${probes[k].ops.length} عملیات، ${probes[k].via})` : 'در دسترس نیست');
    }
    if (!probes.person.ok) {
      warn('خطای بنیادی: IPerson.svc در دسترس نیست؛ ثبت هویت ممکن نیست. صفحهٔ CRM باز است؟');
      return;
    }

    log('');
    log('۲) احراز هویت:');
    if (probes.auth.ok) {
      const r = await opAuthenticate();
      log('   ', r.success ? 'موفق' : `هشدار: پاسخ موفق نشد (${r.message}) — ادامه می‌دهیم؛ در اولین ثبت واقعی معلوم می‌شود`);
    } else {
      log('    سرویس IAuthentication در دسترس نیست؛ مستقیم عملیات‌ها را می‌آزماییم');
    }

    log('');
    log('۳) انواع CRM:');
    let types = [];
    if (probes.type.ok) {
      try {
        const r = await opGetTypes();
        types = parseTypes(r.root);
      } catch (e) { warn('   هشدار: دریافت فهرست انواع ناموفق:', e.message || e); }
    }
    log('    تعداد انواع دریافت‌شده:', types.length);
    types.slice(0, 60).forEach((t) => log('     ', t.UserKey || '-', '|', t.CrmObjectType || '-', '|', t.Name || '-'));

    const personCodes = CONFIG.personCode ? [CONFIG.personCode] : personCodeCandidates(types);
    const formMatches = CONFIG.formCode
      ? [{ UserKey: CONFIG.formCode, CrmObjectType: '', Name: CONFIG.formCode }]
      : formCandidates(types, CONFIG.formName);
    log('    کدهای کاندید هویت:', personCodes.join('، '));

    const stopped = () => window.__PG_SEED_STOP === true;

    // ------------------------------------------- ۴) ثبت هویت بیماران
    log('');
    log('۴) ثبت هویت بیماران (SavePerson):');
    let chosenPersonCode = CONFIG.personCode || null;
    if (CONFIG.skipIdentities) {
      log('    رد شد (skipIdentities)');
    } else {
      for (let i = 0; i < patients.length; i++) {
      if (stopped()) { warn('توقف به درخواست کاربر (__PG_SEED_STOP)'); break; }
      const p = patients[i];
      const tag = `[${i + 1}/${patients.length}]`;
      let crmId = '';
      if (probes.identity.ok && !CONFIG.dryRun) {
        try {
          const rr = await opFindIdentityByPhone(p.mobile);
          crmId = rr.crmId || '';
        } catch (e) { if (i === 0) warn('   هشدار dedup:', (e && e.message) || e); }
      }
      if (crmId) {
        skipped.push({ p, crmId });
        log(`    ${tag} ${p.first} ${p.last} از قبل موجود است (${crmId})`);
        continue;
      }
      let saved = null, lastMsg = '';
      for (const code of (chosenPersonCode ? [chosenPersonCode] : personCodes)) {
        const payload = identityPayload(p, code);
        if (CONFIG.dryRun) {
          if (i < 2) log(`    ${tag} [dry-run] کد=${code} XML=${personInner(payload).slice(0, 120)}...`);
          saved = { success: true, crmId: 'DRY-RUN' };
          chosenPersonCode = code;
          break;
        }
        const r = await opSavePerson(payload);
        if (r.success) { saved = r; chosenPersonCode = code; break; }
        lastMsg = r.message || lastMsg;
      }
      if (saved) {
          created.push({ p, crmId: saved.crmId });
          log(`    ${tag} ثبت شد: ${p.first} ${p.last} → ${saved.crmId}`);
        } else {
          failed.push({ p, msg: lastMsg });
          log(`    ${tag} ناموفق: ${p.first} ${p.last} — ${lastMsg}`);
        }
        await sleep(CONFIG.delayMs);
      }
    }

    // ------------------------------------------- ۵) ثبت رکوردهای فرم پذیرش
    log('');
    log('۵) ثبت رکوردهای فرم پذیرش (SaveForm):');
    let chosenFormCode = CONFIG.formCode || null;
    let idPool = [...created, ...skipped].filter((x) => x.crmId && x.crmId !== 'DRY-RUN').slice(0, patients.length);
    if (CONFIG.dryRun && !idPool.length) idPool = [{ p: patients[0], crmId: 'DRY-RUN' }];
    if (CONFIG.skipForms) {
      log('    رد شد (skipForms)');
    } else if (!probes.form.ok) {
      warn('   خطای بنیادی: IForm.svc در دسترس نیست؛ ثبت رکورد فرم ممکن نیست.');
    } else if (!formMatches.length) {
      warn(FORM_INSTRUCTIONS);
      formMissing = true;
    } else if (!idPool.length) {
      warn('   بیماری برای اتصال رکورد موجود نیست (ابتدا هویت‌ها را ثبت کنید)');
      formMissing = true;
    } else {
      const codes = formMatches.map((t) => t.UserKey || t.CrmObjectType);
      for (let i = 0; i < idPool.length; i++) {
        if (stopped()) { warn('توقف به درخواست کاربر (__PG_SEED_STOP)'); break; }
        const { p, crmId } = idPool[i];
        const tag = `[${i + 1}/${idPool.length}]`;
        let saved = null, lastMsg = '';
        for (const code of (chosenFormCode ? [chosenFormCode] : codes)) {
          const fp = formPayload(p, code, crmId);
          if (CONFIG.dryRun) {
            if (i < 2) log(`    ${tag} [dry-run] فرم=${code} XML=${formInner(fp).slice(0, 120)}...`);
            saved = { success: true };
            chosenFormCode = code;
            break;
          }
          const r = await opSaveForm(fp);
          if (r.success) { saved = r; chosenFormCode = code; break; }
          lastMsg = r.message || lastMsg;
        }
        if (saved) {
          fcCreated++;
          log(`    ${tag} رکورد فرم ثبت شد: ${p.first} ${p.last} (بیمار ${crmId})`);
        } else {
          fcFailed++;
          log(`    ${tag} ناموفق: ${p.first} ${p.last} — ${lastMsg}`);
        }
        await sleep(CONFIG.delayMs);
      }
    }

    // ------------------------------------------- ۶) تأیید نهایی
    log('');
    log('۶) تأیید نهایی:');
    if (!CONFIG.dryRun) {
      if (probes.form.ok && chosenFormCode) {
        try {
          const r = await opSearchFormCount(chosenFormCode);
          log(`    تعداد رکوردهای فرم (SearchForm برای ${chosenFormCode}):`, countEls(r.root, 'FormInfoList', 'FormInfo'));
        } catch (e) { warn('    (تأیید فرم ممکن نشد:', (e && e.message) || e, ')'); }
      }
      if (probes.person.ok) {
        try {
          const r = await opSearchPersonCount();
          log('    تعداد افراد (SearchPerson): حداقل', countEls(r.root, 'PersonInfoList', 'PersonInfo'));
        } catch (e) { warn('    (تأیید افراد ممکن نشد:', (e && e.message) || e, ')'); }
      }
    } else {
      log('    [dry-run] تأیید نهایی انجام نشد');
    }

    log('');
    log('=== خلاصه ===');
    log(`  هویت بیمار: ثبت ${created.length} | از قبل موجود ${skipped.length} | ناموفق ${failed.length}`);
    const formState = formMissing
      ? (formMatches.length ? 'هویتی برای اتصال رکورد موجود نبود' : 'فرم تعریف نشده (دستور ساخت پایین)')
      : `کد فرم: ${chosenFormCode || '-'}`;
    log(`  رکورد فرم پذیرش: ثبت ${fcCreated} | ناموفق ${fcFailed} | ${formState}`);
    failed.slice(0, 5).forEach((f) => log(`  خطای هویت ${f.p.first} ${f.p.last}: ${(f.msg || '').slice(0, 200)}`));
    if (formMissing && !formMatches.length) warn(FORM_INSTRUCTIONS);
    log('پایان. نتیجه در متغیر __PG_SEED_RESULT هم ذخیره شد.');
  } catch (e) {
    console.error('[پلی‌کلینیک] خطای قطعی:', e);
  } finally {
    window.__PG_SEED_RUNNING = false;
    window.__PG_SEED_RESULT = { created, skipped, failed, fcCreated, fcFailed };
  }
})();
