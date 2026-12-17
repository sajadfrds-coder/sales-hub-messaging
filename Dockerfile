# Sales Hub Messaging — production image
#
# ⭐ حرفه‌ای‌سازی (دور ۴): multi-stage + non-root + extras کامل؛
# کانال‌ها و CRM فقط با lazy import بارگذاری می‌شوند، پس extras در build
# امن‌ترین راه است (runtime هرگز importهای اختیاری گم‌شده نمی‌بیند).
# HEALTHCHECK روی /healthz است که ping دیتابیس می‌زند و در خرابی 503 می‌دهد —
# یعنی کانتینرِ «زنده ولی بی‌DB» ناسالم گزارش می‌شود، نه سالمِ کاذب.

FROM python:3.15-slim AS build

ENV PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

# لایهٔ deps جدا تا rebuild فقط با تغییر کد (نه هر pip install) باشد.
COPY pyproject.toml README.md ./
COPY src ./src
RUN python -m pip install --no-cache-dir ".[api,crm,redis]"

# --------------------------------------------------------------- runtime
FROM python:3.15-slim

LABEL org.opencontainers.image.title="sales-hub-messaging" \
      org.opencontainers.image.description="Multi-channel messaging gateway (Bale/Eitaa/Rubika/Telegram) + Payamgostar CRM sync" \
      org.opencontainers.image.licenses="MIT"

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    SHM_STORAGE__ROOT=/data/storage

WORKDIR /app

# non-root: کانتینر فقط پوشه‌های مخصوص خودش را می‌نویسد (storage volume).
RUN useradd --system --create-home --uid 10001 shm \
    && mkdir -p /data/storage \
    && chown -R shm:shm /data/storage
COPY --from=build /usr/local/lib/python3.12/site-packages /usr/local/lib/python3.12/site-packages
COPY --from=build /usr/local/bin /usr/local/bin
COPY --from=build --chown=shm:shm /app /app
COPY --chown=shm:shm migrations ./migrations

USER shm

EXPOSE 8080

# زنده‌بودن = فرایند بالا + دیتابیس پاسخ‌گو (هر ۳۰s؛ شروع پس از ۱۰s).
# پورت از SHM_API__PORT خوانده می‌شود (پیش‌فرض 8080 مطابق ApiSettings).
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD python -c "import os,urllib.request; urllib.request.urlopen(f'http://127.0.0.1:{os.getenv(\"SHM_API__PORT\", \"8080\")}/healthz', timeout=4)" || exit 1

# پیش‌فرض: API — سرویس‌های دیگر با override دستور compose اجرا می‌شوند.
CMD ["python", "-m", "sales_hub_messaging", "api"]
