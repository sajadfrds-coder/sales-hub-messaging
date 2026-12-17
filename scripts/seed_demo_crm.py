#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""ثبت داده‌های نمونهٔ «پلی‌کلینیک پزشکی» در CRM پیام‌گستر (نسخهٔ دمو).

کارها:
  ۱) ورود ۵۰ بیمار به عنوان هویت (شخص حقیقی) از طریق سرویس رسمی IPerson.svc → SavePerson
  ۲) ثبت رکوردهای «فرم پذیرش پلی‌کلینیک» مرتبط با هر بیمار از طریق IForm.svc → SaveForm
     (رکورد فرم با IdentityId به هویت بیمار متصل می‌شود و در بخش سوابق همان هویت هم دیده می‌شود)

فقط کتابخانهٔ استاندارد پایتون — بدون وابستگی خارجی (python 3.8+).

نکتهٔ مهم: «تعریف» خودِ فرم (طراحی فیلدها) فقط از رابط کاربری پیام‌گستر (فرم‌ساز) امکان‌پذیر است؛
API فقط «رکورد» فرم را ثبت می‌کند. اگر فرم هنوز ساخته نشده باشد، این اسکریپت مراحل ساخت را چاپ می‌کند.

مصرف:
  python3 scripts/seed_demo_crm.py --base https://taravatebaran.demo.payamgostar.com --user admin --password admin

حالت‌های کمکی:
  --list-types   فقط جدول انواع CRM (کد نوع/دسته/نام) و خروج
  --probe        کشف سرویس‌ها و عملیات‌های WSDL و خروج
  --selftest     تست بدون شبکه (تولید داده و ساخت XML)
  --dry-run      همه‌چیز جز ثبت واقعی
  --limit N      تعداد بیماران (پیش‌فرض ۵۰)
  --skip-identities / --skip-forms
  --form-name STR       الگوی نام فرم برای جست‌وجو (پیش‌فرض: پلی‌کلینیک)
  --person-code CODE    تعیین دستی کد نوع هویت (پیش‌فرض: کشف خودکار از GetCrmObjectTypeList)
  --form-code CODE      تعیین دستی کد نوع فرم
  --verify-ssl          اعتبارسنجی گواهی SSL (پیش‌فرض: غیرفعال برای دمو)
  --timeout S / --delay S
متغیرهای محیطی: PG_BASE_URL، PG_USERNAME، PG_PASSWORD (جایگزین پیش‌فرض‌ها)
"""

from __future__ import annotations

import argparse
import os
import random
import re
import ssl
import sys
import time
import urllib.error
import urllib.request
import xml.etree.ElementTree as ET
from datetime import date, timedelta
from xml.sax.saxutils import escape

try:
    sys.stdout.reconfigure(encoding="utf-8")  # type: ignore[attr-defined]
except Exception:
    pass

NS_TEM = "http://tempuri.org/"
NS_DC = "http://schemas.datacontract.org/2004/07/Septa.PayamGostar.ServiceLayer.Contract.PGContracts.DataContracts"
NS_ARR = "http://schemas.microsoft.com/2003/10/Serialization/Arrays"
ZERO_GUID = "00000000-0000-0000-0000-000000000000"

DC_NS = True  # اگر سرور خطای deserialize بدهد خودکار False می‌شود (عضوها بدون namespace)

SERVICES = {
    "auth": "/Services/API/IAuthentication.svc",
    "person": "/Services/API/IPerson.svc",
    "identity": "/Services/API/IIdentity.svc",
    "form": "/Services/API/IForm.svc",
    "type": "/Services/API/ICrmObjectType.svc",
}

# ترتیب اجباری فیلدها مطابق DataContract پیام‌گستر (کلاس پایه → میانی → مشتق)
BASE_ORDER = (
    "CreatDate", "CrmId", "CrmObjectTypeCode", "CrmObjectTypeIndex", "CrmObjectTypeName",
    "ExtendedProperties", "ModifyDate", "ParentCrmObjectId", "ProcessStage", "RefId", "Tags",
)
IDENTITY_ORDER = (
    "AddressContacts", "Balance", "Categories", "Classification", "ColorName", "CustomerDate",
    "CustomerNumber", "DontEmail", "DontFax", "DontPhoneCall", "DontSms", "DontSocialSms",
    "Emails", "IdentityType", "NickName", "OtherUsername", "PhoneContacts", "SaleUsername",
    "SourceType", "SupportUsername", "Website",
)
PERSON_ORDER = (
    "AreasOfInterest", "BirthDate", "Children", "CreditType", "Degree", "Employees",
    "FacebookUsername", "FirstName", "Gender", "Hobbies", "LastName", "MannerType",
    "NationalCode", "PaymentStatusType", "PersonPrefix", "PrefferedContactType", "Spouse",
)
GENERAL_ORDER = ("Description", "IdentityId", "Subject")

MALE_NAMES = (
    "علی", "محمد", "رضا", "حسین", "امیر", "مهدی", "سعید", "حامد", "بهنام", "آرش",
    "کیان", "فرهاد", "سامان", "پویا", "ناصر", "یاسر", "بهزاد", "سینا", "میلاد", "احسان",
)
FEMALE_NAMES = (
    "زهرا", "فاطمه", "مریم", "سارا", "نرگس", "لیلا", "شیما", "الهام", "پریسا", "نگار",
    "مهسا", "آیدا", "رویا", "شیرین", "یلدا", "هانیه", "ترانه", "سپیده", "فریبا", "مرضیه",
)
LAST_NAMES = (
    "احمدی", "محمدی", "رضایی", "حسینی", "کریمی", "موسوی", "قاسمی", "جعفری", "صادقی", "نوری",
    "شریفی", "یوسفی", "عبدی", "اکبری", "نجفی", "امینی", "رحیمی", "کاظمی", "مرادی", "سلطانی",
)
DEPARTMENTS = (
    "داخلی", "اطفال", "چشم‌پزشکی", "زنان و زایمان", "ارتوپدی", "گوش و حلق و بینی",
    "پوست و مو", "دندانپزشکی", "قلب و عروق", "مغز و اعصاب", "آزمایشگاه", "رادیولوژی",
)
SERVICE_TYPES = (
    "ویزیت تخصصی", "مشاوره", "آزمایش خون", "رادیوگرافی", "سونوگرافی",
    "فیزیوتراپی", "واکسیناسیون", "چکاپ کامل",
)
DOCTORS = (
    "دکتر مریم اسدی", "دکتر حسن توکلی", "دکتر سمیرا رستمی", "دکتر علی قدیری",
    "دکتر زهرا نیک‌نام", "دکتر رضا امیرزاده", "دکتر مهناز فرهادی", "دکتر کاوه سلیمی",
)
STATUSES = ("پذیرش‌شده", "در حال درمان", "تکمیل‌شده")
STREETS = (
    "خیابان ولیعصر", "خیابان انقلاب", "خیابان آزادی", "بلوار کشاورز", "خیابان کارگر",
    "بلوار فردوس", "خیابان دماوند", "خیابان میرداماد", "خیابان شهید بهشتی", "بلوار آفریقا",
)
CITY_POOL = ["تهران"] * 7 + ["کرج", "مشهد", "اصفهان", "شیراز", "قم", "تبریز"]
PHONE_PREFIXES = ("0912", "0913", "0919", "0935", "0930", "0933", "0938", "0901", "0902", "0939")


class SeedError(Exception):
    """خطای قطعی (SOAP Fault / HTTP 4xx / پاسخ نامعتبر)."""


class TransientError(Exception):
    """خطای موقت شبکه/سرور (قابل retry)."""


# ---------------------------------------------------------------- XML builders
def _esc(v) -> str:
    return escape(str(v))


def tfield(name: str, value) -> str:
    """عضو سطح اول عملیات (namespace: tempuri)."""
    return f"<tem:{name}>{_esc(value)}</tem:{name}>"


def sfield(name: str, value) -> str:
    pre = "d1:" if DC_NS else ""
    if value is None or str(value) == "":
        return ""
    return f"<{pre}{name}>{_esc(value)}</{pre}{name}>"


def sbool(name: str, value) -> str:
    pre = "d1:" if DC_NS else ""
    return f"<{pre}{name}>{'true' if value else 'false'}</{pre}{name}>"


def sstrings(name: str, items) -> str:
    pre = "d1:" if DC_NS else ""
    ipre = "d2:" if DC_NS else ""
    if not items:
        return ""
    inner = "".join(f"<{ipre}string>{_esc(x)}</{ipre}string>" for x in items)
    return f"<{pre}{name}>{inner}</{pre}{name}>"


def s_props(props) -> str:
    pre = "d1:" if DC_NS else ""
    if not props:
        return ""
    rows = []
    for p in props:
        name = p.get("Name", "")
        uk = p.get("UserKey") or name
        val = p.get("Value", "")
        rows.append(
            f"<{pre}BaseCrmObjectExtendedPropertyInfo>"
            + sfield("Name", name)
            + sfield("UserKey", uk)
            + sfield("Value", val)
            + f"</{pre}BaseCrmObjectExtendedPropertyInfo>"
        )
    return f"<{pre}ExtendedProperties>{''.join(rows)}</{pre}ExtendedProperties>"


def s_phones(phones) -> str:
    pre = "d1:" if DC_NS else ""
    if not phones:
        return ""
    rows = []
    for p in phones:
        r = f"<{pre}IdentityContactPhone>"
        r += sbool("IsDefault", bool(p.get("IsDefault")))
        r += sfield("PhoneNumber", p.get("PhoneNumber"))
        r += sfield("PhoneType", p.get("PhoneType"))
        r += f"</{pre}IdentityContactPhone>"
        rows.append(r)
    return f"<{pre}PhoneContacts>{''.join(rows)}</{pre}PhoneContacts>"


def s_addresses(addrs) -> str:
    pre = "d1:" if DC_NS else ""
    if not addrs:
        return ""
    rows = []
    for p in addrs:
        r = f"<{pre}IdentityContactAddress>"
        r += sbool("IsDefault", bool(p.get("IsDefault")))
        r += sfield("Address", p.get("Address"))
        r += sfield("AddressType", p.get("AddressType"))
        r += sfield("City", p.get("City"))
        r += sfield("Country", p.get("Country"))
        r += f"</{pre}IdentityContactAddress>"
        rows.append(r)
    return f"<{pre}AddressContacts>{''.join(rows)}</{pre}AddressContacts>"


SPECIAL_HANDLERS = {
    "Tags": lambda v: sstrings("Tags", v),
    "Emails": lambda v: sstrings("Emails", v),
    "ExtendedProperties": lambda v: s_props(v),
    "PhoneContacts": lambda v: s_phones(v),
    "AddressContacts": lambda v: s_addresses(v),
    "DontEmail": lambda v: sbool("DontEmail", bool(v)),
    "DontFax": lambda v: sbool("DontFax", bool(v)),
    "DontPhoneCall": lambda v: sbool("DontPhoneCall", bool(v)),
    "DontSms": lambda v: sbool("DontSms", bool(v)),
    "DontSocialSms": lambda v: sbool("DontSocialSms", bool(v)),
}


def serialize_dc(payload: dict, order) -> str:
    parts = []
    for name in order:
        if name not in payload:
            continue
        v = payload[name]
        if v is None:
            continue
        h = SPECIAL_HANDLERS.get(name)
        parts.append(h(v) if h else sfield(name, v))
    return "".join(parts)


def person_inner(person: dict) -> str:
    return serialize_dc(person, BASE_ORDER + IDENTITY_ORDER + PERSON_ORDER)


def form_inner(form: dict) -> str:
    return serialize_dc(form, BASE_ORDER + GENERAL_ORDER)


# ---------------------------------------------------------------- SOAP plumbing
def _local(tag) -> str:
    return tag.rsplit("}", 1)[-1] if isinstance(tag, str) else ""


def _iter_local(root, name):
    for e in root.iter():
        if _local(e.tag) == name:
            yield e


def _first_text(root, name) -> str:
    for e in _iter_local(root, name):
        return (e.text or "").strip()
    return ""


def _body_result_root(root):
    for e in _iter_local(root, "Body"):
        for c in list(e):
            if _local(c.tag) == "Fault":
                continue
            return c
        return None
    return None


def _ssl_ctx(verify: bool):
    if verify:
        return ssl.create_default_context()
    return ssl._create_unverified_context()


def _parse_fault(body: bytes):
    if not body:
        return None
    try:
        root = ET.fromstring(body)
    except Exception:
        return None
    for f in _iter_local(root, "Fault"):
        msg = _first_text(f, "faultstring")
        if not msg:
            for t in _iter_local(f, "Text"):
                msg = (t.text or "").strip()
                break
        return msg or "SOAP Fault"
    return None


def http_post_soap(url: str, envelope: str, action: str, timeout: float, verify: bool) -> bytes:
    data = envelope.encode("utf-8")
    req = urllib.request.Request(
        url,
        data=data,
        headers={
            "Content-Type": "text/xml; charset=utf-8",
            "SOAPAction": f'"{action}"',
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout, context=_ssl_ctx(verify)) as resp:
            return resp.read()
    except urllib.error.HTTPError as e:
        body = b""
        try:
            body = e.read()
        except Exception:
            pass
        parsed = _parse_fault(body)
        if parsed:
            raise SeedError(f"SOAP Fault (HTTP {e.code}): {parsed}")
        if e.code >= 500:
            raise TransientError(f"HTTP {e.code}")
        raise SeedError(f"HTTP {e.code}: {body[:200]!r}")
    except (urllib.error.URLError, TimeoutError, OSError) as e:
        raise TransientError(f"network: {e}")


def soap_call(base: str, path: str, op: str, inner: str, iface: str,
              timeout: float, verify: bool) -> dict:
    url = base.rstrip("/") + path
    action = f"http://tempuri.org/{iface}/{op}"
    envelope = (
        '<?xml version="1.0" encoding="utf-8"?>'
        '<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/" '
        f'xmlns:tem="{NS_TEM}" xmlns:d1="{NS_DC}" xmlns:d2="{NS_ARR}">'
        f"<soap:Body><tem:{op}>{inner}</tem:{op}></soap:Body>"
        "</soap:Envelope>"
    )
    body = http_post_soap(url, envelope, action, timeout, verify)
    try:
        root = ET.fromstring(body)
    except Exception:
        raise SeedError(f"پاسخ XML نیست: {body[:200]!r}")
    fault = _parse_fault(body)
    if fault:
        raise SeedError(f"SOAP Fault: {fault}")
    rr = _body_result_root(root)
    if rr is None:
        rr = root
    status = _first_text(rr, "Status")
    message = _first_text(rr, "Message")
    crm_id = _first_text(rr, "CrmId")
    if crm_id == ZERO_GUID:
        crm_id = ""
    # برخی عملیات‌ها (SavePerson/SaveForm) به‌جای ساختار Status فقط «خودِ Guid»
    # را برمی‌گردانند؛ در آن حالت متن مستقیم عنصر نتیجه همان CrmId است.
    if not crm_id:
        direct = (rr.text or "").strip()
        if _looks_guid(direct):
            crm_id = direct
    success = (
        _first_text(rr, "Success").lower() == "true"
        or status.lower() == "success"
        or bool(crm_id)
    )
    return {"success": success, "message": message or status, "crm_id": crm_id,
            "status": status, "root": rr}


def with_retry(fn, attempts: int = 3, delay: float = 2.0):
    last = None
    for i in range(attempts):
        try:
            return fn()
        except TransientError as e:
            last = e
            if i < attempts - 1:
                time.sleep(delay * (2 ** i))
    raise SeedError(f"شبکه/سرور ناپایدار بعد از {attempts} تلاش: {last}")


# ---------------------------------------------------------------- WSDL probes
WSDL_OPS_RE = re.compile(r'<(?:[A-Za-z0-9]+:)?operation[^>]*name="([^"]+)"')
_GUID_RE = re.compile(
    r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
)


def _looks_guid(s) -> bool:
    """SavePerson/SaveForm در پیام‌گستر «خودِ Guid» را برمی‌گردانند (متن خالص)."""
    return bool(_GUID_RE.fullmatch((s or "").strip()))


def http_get(url: str, timeout: float, verify: bool) -> str:
    req = urllib.request.Request(url, headers={"User-Agent": "seed-demo-crm/1.0"})
    with urllib.request.urlopen(req, timeout=timeout, context=_ssl_ctx(verify)) as resp:
        return resp.read().decode("utf-8", "replace")


def probe_service(base: str, path: str, timeout: float, verify: bool) -> dict:
    url0 = base.rstrip("/") + path
    last_err = ""
    for q in ("?singleWsdl", "?wsdl"):
        try:
            text = http_get(url0 + q, timeout, verify)
            ops = sorted(set(WSDL_OPS_RE.findall(text)))
            if ops:
                return {"ok": True, "ops": ops, "via": q}
            last_err = "WSDL بدون عملیات"
        except Exception as exc:
            last_err = str(exc)[:120]
    return {"ok": False, "ops": [], "via": last_err}


# ---------------------------------------------------------------- typed operations
def op_authenticate(base: str, args):
    last = ""
    for casing in ("username", "userName"):
        try:
            r = with_retry(lambda: soap_call(
                base, SERVICES["auth"], "Authenticate",
                tfield(casing, args.user) + tfield("password", args.password),
                "IAuthentication", args.timeout, args.verify_ssl))
        except SeedError as e:
            last = str(e)
            continue
        if r["success"] or r["status"].lower() in ("success", "successful", "true"):
            return True, casing
        last = r["message"] or r["status"] or "بدون Status در پاسخ"
    return False, last


def fetch_types(base: str, args):
    err = ""
    for casing in ("username", "userName"):
        try:
            r = with_retry(lambda: soap_call(
                base, SERVICES["type"], "GetCrmObjectTypeList",
                tfield(casing, args.user) + tfield("password", args.password),
                "ICrmObjectType", args.timeout, args.verify_ssl))
        except SeedError as e:
            err = str(e)
            continue
        items = []
        for e in _iter_local(r["root"], "CrmObjectTypeBasicInfo"):
            items.append({
                "CrmObjectType": _first_text(e, "CrmObjectType"),
                "UserKey": _first_text(e, "UserKey"),
                "Name": _first_text(e, "Name"),
            })
        if items:
            return items, ""
        err = "پاسخ لیست نوع‌ها خالی بود"
    return [], err or "لیست نوع‌ها دریافت نشد"


def op_find_identity_by_phone(base: str, args, phone: str) -> dict:
    return with_retry(lambda: soap_call(
        base, SERVICES["identity"], "FindIdentityByPhoneNumber",
        tfield("username", args.user) + tfield("password", args.password)
        + tfield("phoneNumber", phone),
        "IIdentity", args.timeout, args.verify_ssl))


def _looks_deserialize(msg: str) -> bool:
    m = (msg or "").lower()
    return "deserial" in m or "deserialize" in m


def op_save_person(base: str, args, payload: dict) -> dict:
    """SavePerson — هر دو نگاشت پارامتر (username/userName) و هر دو سبک namespace."""
    global DC_NS
    last = {"success": False, "message": "فراخوانی انجام نشد", "crm_id": ""}
    for user_field in ("username", "userName"):
        def once(user_field=user_field):
            return soap_call(
                base, SERVICES["person"], "SavePerson",
                tfield(user_field, args.user) + tfield("password", args.password)
                + f"<tem:person>{person_inner(payload)}</tem:person>",
                "IPerson", args.timeout, args.verify_ssl)
        try:
            r = with_retry(once)
        except SeedError as e:
            last = {"success": False, "message": str(e), "crm_id": ""}
            continue
        if r["success"]:
            return r
        last = r
        if _looks_deserialize(r["message"]):
            DC_NS = False
            try:
                r = with_retry(once)
            finally:
                DC_NS = True
            if r["success"]:
                return r
            last = r
    return last


def op_save_form(base: str, args, payload: dict) -> dict:
    """SaveForm — هر دو نگاشت پارامتر (userName/username) و هر دو سبک namespace."""
    global DC_NS
    last = {"success": False, "message": "فراخوانی انجام نشد", "crm_id": ""}
    for user_field in ("userName", "username"):
        def once(user_field=user_field):
            return soap_call(
                base, SERVICES["form"], "SaveForm",
                tfield(user_field, args.user) + tfield("password", args.password)
                + f"<tem:formInfo>{form_inner(payload)}</tem:formInfo>",
                "IForm", args.timeout, args.verify_ssl)
        try:
            r = with_retry(once)
        except SeedError as e:
            last = {"success": False, "message": str(e), "crm_id": ""}
            continue
        if r["success"]:
            return r
        last = r
        if _looks_deserialize(r["message"]):
            DC_NS = False
            try:
                r = with_retry(once)
            finally:
                DC_NS = True
            if r["success"]:
                return r
            last = r
    return last


def op_search_form_count(base: str, args, type_key: str) -> int:
    r = with_retry(lambda: soap_call(
        base, SERVICES["form"], "SearchForm",
        tfield("userName", args.user) + tfield("password", args.password)
        + tfield("typeKey", type_key) + tfield("query", ""),
        "IForm", args.timeout, args.verify_ssl))
    cnt = 0
    for lst in _iter_local(r["root"], "FormInfoList"):
        cnt += sum(1 for c in list(lst) if _local(c.tag) == "FormInfo")
    return cnt


def op_search_person_count(base: str, args) -> int:
    query = 'Id != "00000000-0000-0000-0000-000000000000"'
    r = with_retry(lambda: soap_call(
        base, SERVICES["person"], "SearchPerson",
        tfield("userName", args.user) + tfield("password", args.password)
        + tfield("query", query),
        "IPerson", args.timeout, args.verify_ssl))
    cnt = 0
    for lst in _iter_local(r["root"], "PersonInfoList"):
        cnt += sum(1 for c in list(lst) if _local(c.tag) == "PersonInfo")
    return cnt


# ---------------------------------------------------------------- dataset
def _make_national(rng) -> str:
    """کد ملی ایرانی معتبر ۱۰ رقمی (با رقم کنترل صحیح) — تا اگر CRM اعتبارسنجی
    کردم رد نشود؛ نسخه‌های قبلی ۹ رقم می‌ساختند."""
    while True:
        digits = [rng.randint(0, 9) for _ in range(9)]
        if digits[0] == 0:
            continue  # کد ملی عملاً با صفر شروع نمی‌شود
        s = sum(d * w for d, w in zip(digits, range(10, 1, -1)))
        r = s % 11
        check = r if r < 2 else 11 - r
        return "".join(map(str, digits)) + str(check)


def build_dataset(n: int, seed: int = 42):
    rng = random.Random(seed)
    people = []
    for i in range(n):
        gender = "مرد" if i % 2 == 0 else "زن"
        pool = MALE_NAMES if gender == "مرد" else FEMALE_NAMES
        first = pool[(i // 2) % len(pool)]
        last = LAST_NAMES[(i * 7 + 3) % len(LAST_NAMES)]
        prefix = PHONE_PREFIXES[i % len(PHONE_PREFIXES)]
        mobile = prefix + f"{i:03d}{rng.randint(0, 9999):04d}"
        national = _make_national(rng)
        by = 1971 + rng.randint(0, 35)
        bm = rng.randint(1, 12)
        bd = rng.randint(1, 28)
        birth = f"{by:04d}-{bm:02d}-{bd:02d}T00:00:00"
        city = rng.choice(CITY_POOL)
        address = f"{city}، {rng.choice(STREETS)}، پلاک {rng.randint(1, 220)}"
        amount = rng.choice((250000, 400000, 650000, 800000, 1200000, 1800000, 2500000))
        visit = date.today() - timedelta(days=rng.randint(0, 45))
        status = rng.choices(STATUSES, weights=(50, 20, 30))[0]
        people.append({
            "first": first, "last": last, "gender": gender, "mobile": mobile,
            "national": national, "birth": birth, "email": f"patient{i + 1:02d}@example.com",
            "city": city, "address": address, "department": rng.choice(DEPARTMENTS),
            "doctor": rng.choice(DOCTORS), "service": rng.choice(SERVICE_TYPES),
            "amount": amount, "status": status, "visit_date": visit,
        })
    assert len({p["mobile"] for p in people}) == n, "شماره موبایل تکراری تولید شد"
    return people


def identity_payload(p: dict, person_code: str) -> dict:
    return {
        "CrmObjectTypeCode": person_code,
        "Tags": ["بیمار", "پلی‌کلینیک"],
        "AddressContacts": [{
            "IsDefault": True, "Address": p["address"],
            "AddressType": "منزل", "City": p["city"], "Country": "ایران",
        }],
        "Emails": [p["email"]],
        "IdentityType": "حقیقی",
        "PhoneContacts": [{
            "IsDefault": True, "PhoneNumber": p["mobile"], "PhoneType": "موبایل",
        }],
        "FirstName": p["first"], "LastName": p["last"],
        "NationalCode": p["national"], "BirthDate": p["birth"], "Gender": p["gender"],
    }


def form_payload(p: dict, form_code: str, crm_id: str) -> dict:
    props = [
        ("بخش", p["department"]),
        ("پزشک", p["doctor"]),
        ("نوع خدمت", p["service"]),
        ("تاریخ پذیرش", p["visit_date"].isoformat()),
        ("مبلغ (تومان)", f"{p['amount']:,}"),
        ("وضعیت", p["status"]),
    ]
    return {
        "CrmObjectTypeCode": form_code,
        "ExtendedProperties": [{"Name": n, "Value": v} for (n, v) in props],
        "Description": (
            f"پذیرش {p['service']} در بخش {p['department']} توسط {p['doctor']}"
            f" — مبلغ {p['amount']:,} تومان — وضعیت: {p['status']}"
        ),
        "IdentityId": crm_id,
        "Subject": f"پذیرش پلی‌کلینیک — {p['first']} {p['last']}",
        "Tags": ["پذیرش"],
    }


# ---------------------------------------------------------------- helpers
def normalize_base(b: str) -> str:
    b = (b or "").strip().rstrip("/")
    idx = b.lower().rfind("/services")
    if idx != -1:
        b = b[:idx]
    if b and not b.startswith("http"):
        b = "https://" + b
    return b


def norm_fa(s: str) -> str:
    return (s or "").replace("ي", "ی").replace("ك", "ک").lower().strip()


def person_code_candidates(types):
    def score(t):
        nm = norm_fa(t["Name"])
        uk = norm_fa(t["UserKey"])
        if "بیمار" in nm or "patient" in uk:
            return 3
        return 1 if ("حقیقی" in nm or "مشتری" in nm or "بیمار" in nm) else 0

    cands = []
    for t in types:
        cat = norm_fa(t["CrmObjectType"])
        uk = norm_fa(t["UserKey"])
        nm = norm_fa(t["Name"])
        if (("person" in cat or "person" in uk or "identity" in cat or "identity" in uk)
                and "حقوقی" not in nm and "organization" not in cat and "organization" not in uk):
            cands.append(t)
    cands.sort(key=score, reverse=True)
    codes = []
    for t in cands:
        code = t["UserKey"] or t["CrmObjectType"]
        if code and code not in codes:
            codes.append(code)
    if not codes:
        codes = ["person"]
    return codes[:5]


def form_candidates(types, form_name: str):
    forms = [t for t in types
             if "form" in norm_fa(t["CrmObjectType"]) or "فرم" in norm_fa(t["Name"])]
    if form_name:
        needle = norm_fa(form_name)
        matched = [t for t in forms
                   if needle in norm_fa(t["Name"]) or needle in norm_fa(t["UserKey"])]
        if matched:
            return matched
    return forms


FORM_INSTRUCTIONS = """
  فرم پذیرش در این CRM پیدا نشد. «تعریف» فرم فقط از رابط کاربری پیام‌گستر ممکن است:
    ۱) با مرورگر وارد CRM شوید (نام کاربری/رمز عبور ادمین)
    ۲) به «تنظیمات» ← «فرم‌ساز» بروید و یک فرم جدید بسازید
    ۳) نام پیشنهادی: «فرم پذیرش پلی‌کلینیک پزشکی»
    ۴) این فیلدها را دقیقاً با همین نام‌ها اضافه کنید:
         بخش | پزشک | نوع خدمت | تاریخ پذیرش | مبلغ (تومان) | وضعیت
    ۵) فرم را ذخیره و فعال کنید و سپس اسکریپت را دوباره اجرا کنید.
  اگر کد نوع فرم را می‌دانید، با --form-code CODE مستقیم ثبت را انجام دهید.
"""


def run_selftest() -> None:
    global DC_NS
    DC_NS = True
    people = build_dataset(50)
    assert len(people) == 50
    p = people[0]
    payload = identity_payload(p, "person")
    xml_p = f"<tem:person>{person_inner(payload)}</tem:person>"
    i1 = xml_p.find("CrmObjectTypeCode")
    i2 = xml_p.find("PhoneContacts")
    i3 = xml_p.find("FirstName")
    i4 = xml_p.find("LastName")
    i5 = xml_p.find("NationalCode")
    assert 0 <= i1 < i2 < i3 < i4 < i5, "ترتیب فیلدهای هویت نادرست است"
    assert ("مرد" in xml_p) or ("زن" in xml_p)
    f = form_payload(p, "formcode", "22222222-2222-2222-2222-222222222222")
    xml_f = form_inner(f)
    j1 = xml_f.find("CrmObjectTypeCode")
    j2 = xml_f.find("ExtendedProperties")
    j3 = xml_f.find("Description")
    j4 = xml_f.find("IdentityId")
    j5 = xml_f.find("Subject")
    assert 0 <= j1 < j2 < j3 < j4 < j5, "ترتیب فیلدهای فرم نادرست است"
    print("نمونه XML هویت:")
    print(xml_p)
    print()
    print("نمونه XML فرم:")
    print(xml_f)
    print()
    print("SELFTEST PASSED")


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(
        description="ثبت ۵۰ بیمار و رکوردهای فرم پلی‌کلینیک در CRM دمو پیام‌گستر",
        formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--base", default=os.environ.get("PG_BASE_URL",
                    "https://taravatebaran.demo.payamgostar.com"),
                    help="نشانی پایه CRM")
    ap.add_argument("--user", default=os.environ.get("PG_USERNAME", "admin"))
    ap.add_argument("--password", default=os.environ.get("PG_PASSWORD", "admin"))
    ap.add_argument("--limit", type=int, default=50, help="تعداد بیماران (پیش‌فرض ۵۰)")
    ap.add_argument("--form-name", default="پلی‌کلینیک", help="الگوی نام فرم")
    ap.add_argument("--person-code", default="", help="کد نوع هویت (دستی)")
    ap.add_argument("--form-code", default="", help="کد نوع فرم (دستی)")
    ap.add_argument("--timeout", type=float, default=45.0)
    ap.add_argument("--delay", type=float, default=0.35, help="فاصله بین ثبت‌ها (ثانیه)")
    ap.add_argument("--verify-ssl", action="store_true", help="اعتبارسنجی گواهی SSL")
    ap.add_argument("--skip-identities", action="store_true")
    ap.add_argument("--skip-forms", action="store_true")
    ap.add_argument("--dry-run", action="store_true", help="بدون ثبت واقعی")
    ap.add_argument("--list-types", action="store_true", help="فقط نمایش انواع CRM")
    ap.add_argument("--probe", action="store_true", help="فقط کشف سرویس‌ها و عملیات‌ها")
    ap.add_argument("--selftest", action="store_true", help="تست بدون شبکه")
    args = ap.parse_args(argv)

    base = normalize_base(args.base)
    print("=== ثبت داده‌های دمو پلی‌کلینیک در پیام‌گستر ===")
    print(f"سرور: {base} | کاربر: {args.user} | تعداد: {args.limit}"
          + (" | DRY-RUN" if args.dry_run else ""))
    if args.selftest:
        run_selftest()
        return 0

    print()
    print("۱) کشف سرویس‌ها:")
    probes = {}
    for key, path in SERVICES.items():
        probes[key] = probe_service(base, path, args.timeout, args.verify_ssl)
        pr = probes[key]
        state = f"OK ({len(pr['ops'])} عملیات، {pr['via']})" if pr["ok"] else f"در دسترس نیست ({pr['via']})"
        print(f"   {path:<42} {state}")
    if args.probe:
        for key, path in SERVICES.items():
            if probes[key]["ok"]:
                print(f"   عملیات‌های {path}: {', '.join(probes[key]['ops'])}")
        return 0

    fatal = False

    print()
    print("۲) احراز هویت:")
    if probes["auth"]["ok"]:
        ok, note = op_authenticate(base, args)
        if ok:
            print("   احراز هویت: موفق")
        else:
            print(f"   هشدار: پاسخ موفق نشد ({note}) — ادامه می‌دهیم؛ در اولین ثبت واقعی معلوم می‌شود")
    else:
        print("   سرویس IAuthentication در دسترس نیست؛ مستقیم عملیات‌ها را می‌آزماییم")

    print()
    print("۳) انواع CRM:")
    types = []
    if probes["type"]["ok"]:
        types, terr = fetch_types(base, args)
        if terr:
            print(f"   هشدار: {terr}")
    print(f"   تعداد انواع دریافت‌شده: {len(types)}")
    for t in types[:60]:
        print(f"     {t['UserKey'] or '-'} | {t['CrmObjectType'] or '-'} | {t['Name'] or '-'}")
    if args.list_types:
        return 0

    person_codes = [args.person_code] if args.person_code else person_code_candidates(types)
    form_matches = []
    if args.form_code:
        form_matches = [{"UserKey": args.form_code, "CrmObjectType": "", "Name": args.form_code}]
    else:
        form_matches = form_candidates(types, args.form_name)

    patients = build_dataset(args.limit)

    # ------------------------------------------------ ۴) ثبت هویت بیماران
    print()
    print("۴) ثبت هویت بیماران (SavePerson):")
    created_ids, skipped_ids, failed_ids = [], [], []
    chosen_person_code = args.person_code or None
    if args.skip_identities:
        print("   رد شد (--skip-identities)")
    elif not probes["person"]["ok"]:
        print("   خطای بنیادی: IPerson.svc در دسترس نیست؛ ثبت هویت ممکن نیست.")
        fatal = True
    else:
        for i, p in enumerate(patients):
            tag = f"[{i + 1}/{len(patients)}]"
            crm_id = ""
            if probes["identity"]["ok"] and not args.dry_run:
                try:
                    rr = op_find_identity_by_phone(base, args, p["mobile"])
                    crm_id = rr.get("crm_id", "")
                except SeedError as e:
                    if i == 0:
                        print(f"   هشدار dedup: {e}")
            if crm_id:
                skipped_ids.append((p, crm_id))
                print(f"   {tag} {p['first']} {p['last']} از قبل موجود است ({crm_id})")
                continue
            codes = [chosen_person_code] if chosen_person_code else person_codes
            saved = None
            last_msg = ""
            for code in codes:
                payload = identity_payload(p, code)
                if args.dry_run:
                    if i < 2:
                        print(f"   {tag} [dry-run] کد={code} XML={person_inner(payload)[:180]}...")
                    saved = {"success": True, "crm_id": "DRY-RUN", "message": "dry-run"}
                    chosen_person_code = code
                    break
                try:
                    r = op_save_person(base, args, payload)
                except SeedError as e:
                    last_msg = str(e)
                    r = {"success": False, "message": last_msg, "crm_id": ""}
                if r["success"]:
                    saved = r
                    chosen_person_code = code
                    break
                last_msg = r.get("message") or last_msg
            if saved:
                created_ids.append((p, saved["crm_id"]))
                print(f"   {tag} ثبت شد: {p['first']} {p['last']} → {saved['crm_id']}")
            else:
                failed_ids.append((p, last_msg))
                print(f"   {tag} ناموفق: {p['first']} {p['last']} — {last_msg}")
            time.sleep(args.delay)

    # ------------------------------------------------ ۵) ثبت رکوردهای فرم پذیرش
    print()
    print("۵) ثبت رکوردهای فرم پذیرش (SaveForm):")
    fc_created, fc_failed = 0, 0
    chosen_form_code = args.form_code or None
    id_pool = [(p, cid) for (p, cid) in (created_ids + skipped_ids)
               if cid and cid != "DRY-RUN"]
    form_missing = False
    if args.skip_forms:
        print("   رد شد (--skip-forms)")
    elif not probes["form"]["ok"]:
        print("   خطای بنیادی: IForm.svc در دسترس نیست؛ ثبت رکورد فرم ممکن نیست.")
        fatal = True
    elif not form_matches:
        print(FORM_INSTRUCTIONS)
        form_missing = True
    else:
        codes = [t["UserKey"] or t["CrmObjectType"] for t in form_matches]
        pool = id_pool[:args.limit] if id_pool else []
        if not pool and args.dry_run:
            pool = [(patients[0], "DRY-RUN")]
        if not pool:
            print("   بیماری برای اتصال رکورد موجود نیست (ابتدا هویت‌ها را ثبت کنید)")
            form_missing = True
        for i, (p, cid) in enumerate(pool):
            tag = f"[{i + 1}/{len(pool)}]"
            codes_iter = [chosen_form_code] if chosen_form_code else codes
            saved = None
            last_msg = ""
            for code in codes_iter:
                fp = form_payload(p, code, cid)
                if args.dry_run:
                    if i < 2:
                        print(f"   {tag} [dry-run] فرم={code} XML={form_inner(fp)[:180]}...")
                    saved = {"success": True}
                    chosen_form_code = code
                    break
                try:
                    r = op_save_form(base, args, fp)
                except SeedError as e:
                    last_msg = str(e)
                    r = {"success": False, "message": last_msg}
                if r["success"]:
                    saved = r
                    chosen_form_code = code
                    break
                last_msg = r.get("message") or last_msg
            if saved:
                fc_created += 1
                print(f"   {tag} رکورد فرم ثبت شد: {p['first']} {p['last']} (بیمار {cid})")
            else:
                fc_failed += 1
                print(f"   {tag} ناموفق: {p['first']} {p['last']} — {last_msg}")
            time.sleep(args.delay)
        if fc_failed and chosen_form_code:
            print(f"   کد فرم انتخاب‌شده: {chosen_form_code}")

    # ------------------------------------------------ ۶) تأیید نهایی
    print()
    print("۶) تأیید نهایی:")
    if not args.dry_run:
        if probes["form"]["ok"] and chosen_form_code:
            try:
                cnt = op_search_form_count(base, args, chosen_form_code)
                print(f"   تعداد رکوردهای فرم (SearchForm برای {chosen_form_code}): {cnt}")
            except Exception as e:
                print(f"   (تأیید فرم ممکن نشد: {e})")
        if probes["person"]["ok"]:
            try:
                cnt2 = op_search_person_count(base, args)
                print(f"   تعداد افراد (SearchPerson): حداقل {cnt2}")
            except Exception as e:
                print(f"   (تأیید افراد ممکن نشد: {e})")
    else:
        print("   [dry-run] تأیید نهایی انجام نشد")

    # ------------------------------------------------ خلاصه
    print()
    print("=== خلاصه ===")
    print(f"  هویت بیمار: ثبت {len(created_ids)} | از قبل موجود {len(skipped_ids)} | ناموفق {len(failed_ids)}")
    if form_missing and form_matches:
        form_state = "هویتی برای اتصال رکورد موجود نبود"
    elif form_missing:
        form_state = "فرم تعریف نشده (راهنمای ساخت بالا)"
    else:
        form_state = f"کد فرم: {chosen_form_code or '-'}"
    print(f"  رکورد فرم پذیرش: ثبت {fc_created} | ناموفق {fc_failed} | {form_state}")
    for p, msg in failed_ids[:5]:
        print(f"  خطای هویت {p['first']} {p['last']}: {msg[:200]}")
    if fatal:
        return 1
    if failed_ids or fc_failed or form_missing:
        return 2
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        print("\nلغو توسط کاربر")
        sys.exit(130)
