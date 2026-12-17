# Sales Hub Messaging — ابزارهای عملیات (حرفه‌ای‌سازی، دور ۴)
#
# رایج‌ترین کارها با یک دستور؛ پارامترهای پیکربندی از .env خوانده می‌شوند.
# help: `make help`

.DEFAULT_GOAL := help
SHELL := /bin/bash
PY := python3

# --------------------------------------------------------------- کیفیت کد
.PHONY: lint compile test functional runner ci
lint:            ## ruff روی src/ (گیت پروژه)
	$(PY) -m ruff check src/
compile:         ## گیت bytecode — خطای Syntax پیش از اجرا
	$(PY) -m compileall -q src/ scripts/
test:            ## pytest (۷۱+ تست ساختاری/واحد)
	$(PY) -m pytest scripts/smoke_test.py -q
functional:      ## آزمون عملکردی
	$(PY) scripts/debug_contact_sync_test.py
runner:          ## runner سفارشی smoke_test
	$(PY) scripts/smoke_test.py
ci: lint compile test functional runner  ## همهٔ گیت‌ها پشت هم (مثل CI)

# --------------------------------------------------------------- اجرا
.PHONY: api send-worker crm-sync-worker reaper migrate
api:             ## API داخلی (uvicorn)
	$(PY) -m sales_hub_messaging api
send-worker:     ## worker ارسال (همهٔ کانال‌ها)
	$(PY) -m sales_hub_messaging send-worker
crm-sync-worker: ## worker سابقهٔ بله → پروندهٔ مشتری پیام‌گستر
	$(PY) -m sales_hub_messaging crm-sync-worker
reaper:          ## جاروی صف (worker_lost/consent/CRM)
	$(PY) -m sales_hub_messaging reaper
migrate:         ## مایگریشن‌ها با جدول tracking (idempotent)
	$(PY) -m sales_hub_messaging migrate

# --------------------------------------------------------------- پشتیبان‌گیری (دور ۱۲)
.PHONY: backup restore
backup:          ## پشتیبان کامل (pg_dump + storage) — مقصد پیش‌فرض ./backups
	./scripts/backup.sh
restore:         ## بازیابی: make restore FILE=backups/pg_....dump [STORAGE=backups/storage_....tar.gz]
	./scripts/restore.sh $(FILE) $(STORAGE)

# --------------------------------------------------------------- Docker
.PHONY: docker-up docker-down docker-logs docker-build
docker-up:       ## استقرار کامل (postgres + migrate + api + workers + reaper)
	docker compose up -d --build
docker-down:     ## توقف کامل (دیتابیس با volume حفظ می‌شود)
	docker compose down
docker-logs:     ## دنبال‌کردن لاگ همهٔ سرویس‌ها
	docker compose logs -f --tail=100
docker-build:    ## فقط build ایمیج
	docker compose build

.PHONY: help clean
clean:           ## پاک‌سازی __pycache__ و .pytest_cache
	find . -type d \( -name __pycache__ -o -name .pytest_cache \) -prune -exec rm -rf {} +

help:            ## همین راهنما
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}'
