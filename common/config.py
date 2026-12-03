"""
Konfigurasi terpusat untuk seluruh worker (Extract, Transform, Load).

Semua nilai dapat dioverride lewat environment variable (lihat .env.example),
supaya kode yang sama bisa dijalankan baik di docker-compose maupun langsung
di mesin lokal/Jupyter tanpa mengubah source code.
"""

import os

# --- RabbitMQ ---
RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
RABBITMQ_PORT = int(os.getenv("RABBITMQ_PORT", "5672"))
RABBITMQ_USER = os.getenv("RABBITMQ_USER", "guest")
RABBITMQ_PASSWORD = os.getenv("RABBITMQ_PASSWORD", "guest")

EXCHANGE_NAME = "etl.finance.topic"
EXCHANGE_TYPE = "topic"

QUEUE_EXTRACT = "q.extract"
QUEUE_TRANSFORM = "q.transform"
QUEUE_LOAD = "q.load"

BINDING_EXTRACT = "extract.#"
BINDING_TRANSFORM = "transform.#"
BINDING_LOAD = "load.#"

# --- PostgreSQL ---
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
POSTGRES_DB = os.getenv("POSTGRES_DB", "wbg_finance")
POSTGRES_USER = os.getenv("POSTGRES_USER", "etl_user")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "etl_password")

# --- World Bank Finances One API ---
# Historical IBRD Balance Sheets Data
WORLDBANK_API_BASE = "https://datacatalogapi.worldbank.org/dexapps/fone/api/apiservice"
IBRD_DATASET_ID = "DS01007"
IBRD_RESOURCE_ID = "RS00937"
# Historical IDA Balance Sheets Data
IDA_DATASET_ID = "DS01003"
IDA_RESOURCE_ID = "RS00933"

API_PAGE_SIZE = int(os.getenv("API_PAGE_SIZE", "500"))

# --- Mode operasi ---
# LOCAL_MODE=1  -> worker tidak memanggil RabbitMQ/PostgreSQL sungguhan, tetapi
#                  mensimulasikan alur pesan secara in-process (in-memory queue).
#                  Berguna untuk demo/uji logika tanpa perlu menyalakan docker-compose.
# LOCAL_MODE=0  -> jalur produksi: pakai RabbitMQ (pika) dan PostgreSQL (psycopg2) sungguhan.
LOCAL_MODE = os.getenv("LOCAL_MODE", "1") == "1"

# Path data lokal (fallback / mode offline), hasil unduhan dari World Bank Finances One
IBRD_LOCAL_CSV = os.getenv("IBRD_LOCAL_CSV", "../data/historical_ibrd_balance_sheets_data.csv")
IDA_LOCAL_JSON = os.getenv("IDA_LOCAL_JSON", "../data/historical_ida_balance_sheets_data.json")
