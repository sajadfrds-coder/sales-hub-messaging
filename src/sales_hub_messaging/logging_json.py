"""لاگ JSON ساخت‌یافته + correlation ID — دور ۱۲ (فوق‌سنگین، observability).

* ``SHM_LOG_JSON=1``: همهٔ لاگ‌ها تک‌خط JSON می‌شوند (Loki/ELK/Docker-friendly) —
  فیلد استاندارد: ts, level, logger, msg, request_id?, exc_info?, extra.
* correlation ID: ``request_id`` از ``ContextVar`` خوانده می‌شود؛ middleware API
  آن را per-request ست می‌کند، پس لاگ‌های درون همان درخواست همه هم‌ارزیابی‌اند.
* بدون SHM_LOG_JSON رفتار قبلی (متن ساده) حفظ می‌شود — صفر ریسک برای عملیات فعلی.
"""

from __future__ import annotations

import contextvars
import json
import logging
import sys
from datetime import UTC, datetime

# شناسهٔ همبستگی درخواست — middleware در app.py ست می‌کند؛ workerها خالی می‌گذارند.
request_id_var: contextvars.ContextVar[str] = contextvars.ContextVar(
    "shm_request_id", default=""
)

_RESERVED = {
    "name", "msg", "args", "levelname", "levelno", "pathname", "filename",
    "module", "exc_info", "exc_text", "stack_info", "lineno", "funcName",
    "created", "msecs", "relativeCreated", "thread", "threadName",
    "processName", "process", "taskName", "message", "asctime",
}


class JsonFormatter(logging.Formatter):
    """Formatter تک‌خط JSON با UTC ISO-8601 و ادغام exc_info."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, object] = {
            "ts": datetime.fromtimestamp(record.created, tz=UTC).isoformat(
                timespec="milliseconds"
            ),
            "level": record.levelname,
            "logger": record.name,
            "msg": record.getMessage(),
        }
        rid = request_id_var.get("")
        if rid:
            payload["request_id"] = rid
        # فیلدهای اضافی logger.info("...", extra={"tenant": ...}) → flat merge
        for key, value in record.__dict__.items():
            if key not in _RESERVED and not key.startswith("_"):
                try:
                    json.dumps(value)
                    payload[key] = value
                except (TypeError, ValueError):
                    payload[key] = repr(value)
        if record.exc_info:
            # نرمال‌سازی هر دو شکل (tuple استاندارد یا instance استثنا) سپس
            # formatException خودِ کلاس پایه — stack کامل و قابل اتکا.
            ei = record.exc_info
            if isinstance(ei, BaseException):
                ei = (type(ei), ei, ei.__traceback__)
            payload["exc_info"] = self.formatException(ei)
        return json.dumps(payload, ensure_ascii=False, default=str)


def setup_logging(verbose: bool, *, json_enabled: bool | None = None) -> None:
    """پیکربندی لاگ root — جایگزین basicConfig متنی دورهای قبل.

    * ``json_enabled=None`` → از ``SHM_LOG_JSON`` خوانده می‌شود («1/true/yes»).
    * سطح از ``SHM_LOG_LEVEL`` (پیش‌فرض: DEBUG با --verbose وگرنه INFO).
    """
    import os

    if json_enabled is None:
        json_enabled = os.environ.get("SHM_LOG_JSON", "").strip().lower() in {
            "1", "true", "yes", "on"
        }
    level_name = os.environ.get("SHM_LOG_LEVEL", "").strip().upper()
    level = (
        getattr(logging, level_name)
        if level_name in {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}
        else (logging.DEBUG if verbose else logging.INFO)
    )
    handler = logging.StreamHandler(sys.stderr)
    if json_enabled:
        handler.setFormatter(JsonFormatter())
    else:
        handler.setFormatter(
            logging.Formatter("%(asctime)s %(levelname)s %(name)s :: %(message)s")
        )
    root = logging.getLogger()
    root.handlers.clear()
    root.addHandler(handler)
    root.setLevel(level)
