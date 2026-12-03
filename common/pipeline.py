"""
Orkestrasi tiga tahap pipeline (Extract, Transform, Load).

Modul ini adalah "bagian inti program" dari sistem agregator -- dipanggil baik
oleh notebook demonstrasi (mode LOCAL_MODE, lewat InMemoryBroker) maupun, pada
jalur produksi, oleh proses worker sesungguhnya yang terhubung ke RabbitMQ dan
PostgreSQL (lihat common/mq.py dan common/db.py untuk kedua jalur tersebut).

Alur routing key mengikuti arsitektur pada proposal (Gambar 2):
    extract.ibrd.balance / extract.ida.balance  -> q.extract
    transform.standard                           -> q.transform
    load.ok                                      -> q.load
"""

from __future__ import annotations

import csv
import datetime as _dt
import json
from collections import defaultdict
from typing import Iterable

import requests

from . import config
from . import schema
from .entity_matching import canonicalize_category


# ---------------------------------------------------------------------------
# EXTRACT
# ---------------------------------------------------------------------------

def fetch_ibrd_rows_from_api(max_rows: int | None = None) -> Iterable[dict]:
    """
    Ambil data IBRD langsung dari API publik World Bank Finances One
    (dataset DS01007), dengan paginasi `skip`/`top`.

    Dipakai pada jalur produksi (LOCAL_MODE=0). Memerlukan akses internet ke
    datacatalogapi.worldbank.org.
    """
    fetched = 0
    skip = 0
    while True:
        page_size = config.API_PAGE_SIZE if max_rows is None else min(config.API_PAGE_SIZE, max_rows - fetched)
        if page_size <= 0:
            break
        resp = requests.get(
            config.WORLDBANK_API_BASE,
            params={
                "datasetId": config.IBRD_DATASET_ID,
                "resourceId": config.IBRD_RESOURCE_ID,
                "top": page_size,
                "skip": skip,
                "type": "json",
            },
            timeout=30,
        )
        resp.raise_for_status()
        batch = resp.json().get("value") or resp.json().get("data") or []
        if not batch:
            break
        for row in batch:
            yield row
        fetched += len(batch)
        skip += len(batch)
        if max_rows is not None and fetched >= max_rows:
            break
        if len(batch) < page_size:
            break


def fetch_ida_rows_from_api(max_rows: int | None = None) -> Iterable[dict]:
    """Ambil data IDA langsung dari API publik World Bank Finances One (dataset DS01003)."""
    fetched = 0
    skip = 0
    while True:
        page_size = config.API_PAGE_SIZE if max_rows is None else min(config.API_PAGE_SIZE, max_rows - fetched)
        if page_size <= 0:
            break
        resp = requests.get(
            config.WORLDBANK_API_BASE,
            params={
                "datasetId": config.IDA_DATASET_ID,
                "resourceId": config.IDA_RESOURCE_ID,
                "top": page_size,
                "skip": skip,
                "type": "json",
            },
            timeout=30,
        )
        resp.raise_for_status()
        batch = resp.json().get("value") or resp.json().get("data") or []
        if not batch:
            break
        for row in batch:
            yield row
        fetched += len(batch)
        skip += len(batch)
        if max_rows is not None and fetched >= max_rows:
            break
        if len(batch) < page_size:
            break


def fetch_ibrd_rows_from_local_csv(path: str | None = None) -> Iterable[dict]:
    """Fallback mode offline: baca dataset IBRD dari berkas CSV hasil unduhan Finances One."""
    path = path or config.IBRD_LOCAL_CSV
    with open(path, newline="", encoding="utf-8") as f:
        yield from csv.DictReader(f)


def fetch_ida_rows_from_local_json(path: str | None = None) -> Iterable[dict]:
    """Fallback mode offline: baca dataset IDA dari berkas JSON hasil unduhan Finances One."""
    path = path or config.IDA_LOCAL_JSON
    with open(path, encoding="utf-8") as f:
        yield from json.load(f)


def run_extractor(provider: str, broker, fiscal_years: set[str] | None = None, max_rows: int | None = None) -> int:
    """
    Jalankan satu siklus Extract untuk sebuah provider ("IBRD" atau "IDA").

    Ini adalah fungsi yang dipanggil secara periodik oleh job scheduler
    (lihat notebook 01/02, bagian APScheduler). Setiap baris yang diambil
    distandarkan ke skema kanonik (common/schema.py) lalu dipublikasikan ke
    broker (RabbitMQ sungguhan atau InMemoryBroker untuk demo) dengan routing
    key `extract.<provider>.balance`.

    Parameter `fiscal_years` opsional untuk membatasi hanya tahun fiskal
    tertentu (berguna untuk mensimulasikan "mode polling" -- hanya menarik
    tahun fiskal terbaru pada tiap siklus penjadwalan).
    """
    provider = provider.upper()
    extracted_at = _dt.datetime.utcnow().isoformat()
    count = 0

    if provider == "IBRD":
        rows = fetch_ibrd_rows_from_local_csv() if config.LOCAL_MODE else fetch_ibrd_rows_from_api(max_rows)
        standardize = schema.standardize_ibrd_row
        routing_key = "extract.ibrd.balance"
    elif provider == "IDA":
        rows = fetch_ida_rows_from_local_json() if config.LOCAL_MODE else fetch_ida_rows_from_api(max_rows)
        standardize = schema.standardize_ida_row
        routing_key = "extract.ida.balance"
    else:
        raise ValueError(f"Provider tidak dikenal: {provider}")

    for row in rows:
        record = standardize(row, extracted_at=extracted_at)
        if fiscal_years is not None and record.fiscal_year not in fiscal_years:
            continue
        broker.publish(routing_key, record.to_dict())
        count += 1
        if max_rows is not None and count >= max_rows:
            break

    return count


# ---------------------------------------------------------------------------
# TRANSFORM
# ---------------------------------------------------------------------------

def run_transform(broker) -> list[dict]:
    """
    Jalankan satu siklus Transform: konsumsi seluruh pesan yang menunggu di
    `q.extract`, lakukan standarisasi skema + entity matching (NLP ringan),
    hitung metrik turunan (Total Aset Gabungan WBG_COMBINED + pertumbuhan
    YoY), lalu publikasikan hasilnya ke `transform.standard`.

    Mengembalikan daftar seluruh pesan transform yang dihasilkan (untuk
    diinspeksi di notebook demo).
    """
    raw_messages = broker.drain(config.QUEUE_EXTRACT)
    transformed: list[dict] = []

    # Akumulator Total Aset per (fiscal_year, provider), untuk membentuk
    # metrik gabungan WBG_COMBINED begitu kedua provider tersedia.
    totals_by_year: dict[str, dict[str, float]] = defaultdict(dict)

    for msg in raw_messages:
        match = canonicalize_category(msg["line_item"])
        transformed_msg = {
            **msg,
            "canonical_category": match.canonical_category,
            "original_category": msg["category"],
            "match_method": match.match_method,
            "match_score": match.score,
        }
        broker.publish("transform.standard", transformed_msg)
        transformed.append(transformed_msg)

        if match.canonical_category == "Total Assets":
            totals_by_year[msg["fiscal_year"]][msg["source_provider"]] = msg["amount_usd_million"]

    # Begitu IBRD dan IDA untuk tahun fiskal yang sama sudah tersedia, hitung
    # metrik gabungan (lihat proposal, skenario "WBG_COMBINED").
    sorted_years = sorted(totals_by_year.keys())
    prev_combined = None
    for year in sorted_years:
        amounts = totals_by_year[year]
        if "IBRD" in amounts and "IDA" in amounts:
            combined_total = amounts["IBRD"] + amounts["IDA"]
            yoy_growth = None
            if prev_combined is not None:
                yoy_growth = round((combined_total - prev_combined) / prev_combined * 100, 2)
            combined_msg = {
                "source_provider": "WBG_COMBINED",
                "fiscal_year": year,
                "classification": "Total Assets",
                "canonical_category": "Total Assets",
                "original_category": "Total Assets",
                "line_item": "Total Assets (IBRD + IDA)",
                "amount_usd_million": combined_total,
                "yoy_growth_percent": yoy_growth,
                "match_method": "aggregation",
                "match_score": 100.0,
                "extracted_at": _dt.datetime.utcnow().isoformat(),
                "idempotency_key": f"COMBINED-{year}",
            }
            broker.publish("transform.standard", combined_msg)
            transformed.append(combined_msg)
            prev_combined = combined_total

    return transformed


# ---------------------------------------------------------------------------
# LOAD
# ---------------------------------------------------------------------------

def run_loader(broker, warehouse) -> int:
    """
    Jalankan satu siklus Load: konsumsi seluruh pesan yang menunggu di
    `q.transform`, simpan ke RDBMS (atau InMemoryWarehouse untuk demo) dengan
    kunci idempotensi, lalu umumkan sinyal `load.ok` untuk keperluan
    monitoring/benchmark.
    """
    messages = broker.drain(config.QUEUE_TRANSFORM)
    count = 0
    for msg in messages:
        # Pesan gabungan (WBG_COMBINED) tidak punya idempotency_key bawaan
        # (bukan hasil standardize_*_row), jadi dibuatkan di sini.
        if "idempotency_key" not in msg:
            msg = {**msg, "idempotency_key": f"COMBINED-{msg['fiscal_year']}"}
        warehouse.upsert_fact(msg)
        broker.publish("load.ok", {"idempotency_key": msg["idempotency_key"], "loaded_at": _dt.datetime.utcnow().isoformat()})
        count += 1
    return count
