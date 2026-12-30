"""Lifespan helpers «وب‌هوک رویدادی» — بخش ۲ (سقف ۷۰۰ خط app.py).

dispatcher پس‌زمینه در API: تخلیهٔ ``event_webhook_outbox``. تسک با مرجع
قوی روی ``app.state`` نگه داشته می‌شود (رفع باگ RUF006/GC — الگوی همان
``webhooks._background_tasks``) تا CPython آن را در میانهٔ اجرا جمع نکند.
"""

from __future__ import annotations

import asyncio
import logging

from fastapi import FastAPI

from sales_hub_messaging.config import Settings

logger = logging.getLogger(__name__)


async def start_event_dispatcher(app: FastAPI, settings: Settings) -> None:
    """اجرای dispatcher در پس‌زمینه — 0/منفی = خاموش (تخلیه با daemon جدا)."""
    if settings.api.event_webhook_dispatcher_s <= 0:
        return
    from sales_hub_messaging.events import EventWebhookDispatcher

    dispatcher = EventWebhookDispatcher(
        app.state.pool,
        tick_interval_s=settings.api.event_webhook_dispatcher_s,
        timeout_s=settings.api.event_webhook_timeout_s,
        max_attempts=settings.api.event_webhook_max_attempts,
    )
    app.state.event_dispatcher_task = asyncio.create_task(
        dispatcher.run_forever(), name="event-webhook-dispatcher"
    )
    app.state.event_dispatcher = dispatcher


async def stop_event_dispatcher(app: FastAPI) -> None:
    """توقف تمیز: cancel تسک + بستن httpx client (بدون raise در shutdown)."""
    task = getattr(app.state, "event_dispatcher_task", None)
    if task is not None:
        task.cancel()
        try:
            await asyncio.gather(task, return_exceptions=True)
        except Exception:
            logger.warning("event-webhook: توقف dispatcher استثنا داد", exc_info=True)
    dispatcher = getattr(app.state, "event_dispatcher", None)
    if dispatcher is not None:
        await dispatcher.close()
