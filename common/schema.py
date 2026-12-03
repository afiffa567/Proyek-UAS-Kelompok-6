"""
Skema pesan kanonik yang dipakai di seluruh tahap pipeline (Extract -> Transform -> Load).

Kedua dataset sumber punya nama kolom yang berbeda:
  - IBRD (CSV)  : Classification, Grouping, Final Category, Category,
                  Line Item Description, Year, "Amount (US$, Millions)"
  - IDA  (JSON) : classification, grouping, final_category, category,
                  line_item_description, year, amount_us__millions

Fungsi di modul ini menstandarkan keduanya ke satu skema kanonik tunggal,
sesuai yang dijelaskan pada proposal (bagian "Rencana Implementasi Teknis").
"""

from __future__ import annotations

import datetime as _dt
import hashlib
from dataclasses import dataclass, asdict
from typing import Any, Mapping


@dataclass
class CanonicalRecord:
    """Representasi satu baris neraca keuangan dalam skema kanonik."""

    source_provider: str        # "IBRD" atau "IDA"
    fiscal_year: str             # "2026" (tahun fiskal, berakhir 30 Juni)
    classification: str          # Assets / Liabilities / Equity / Total Assets / ...
    grouping: str
    final_category: str
    category: str
    line_item: str
    amount_usd_million: float
    extracted_at: str            # ISO timestamp saat worker Extract menarik data
    idempotency_key: str          # kunci unik utk mencegah duplikasi saat Load

    def to_dict(self) -> dict:
        return asdict(self)


def _make_idempotency_key(source_provider: str, fiscal_year: str, category: str, line_item: str) -> str:
    """
    Kunci unik (provider + fiscal_year + line_item) sebagaimana dijelaskan pada
    proposal bagian 2.6 poin 3 ("Idempotensi & deduplication"), supaya pemrosesan
    ulang oleh scheduler tidak menduplikasi baris di RDBMS.
    """
    raw = f"{source_provider}|{fiscal_year}|{category}|{line_item}".lower()
    return hashlib.sha1(raw.encode("utf-8")).hexdigest()[:16]


def _parse_fiscal_year(raw_year: str) -> str:
    """Dataset mencatat tanggal akhir tahun fiskal, mis. '06/30/2026' -> '2026'."""
    raw_year = str(raw_year).strip()
    if "/" in raw_year:
        return raw_year.split("/")[-1]
    return raw_year


def standardize_ibrd_row(row: Mapping[str, Any], extracted_at: str | None = None) -> CanonicalRecord:
    """Standarkan satu baris dari dataset IBRD (DS01007, kolom bergaya CSV)."""
    amount_key = next(k for k in row.keys() if "Amount" in k)
    fiscal_year = _parse_fiscal_year(row["Year"])
    category = row["Category"]
    line_item = row["Line Item Description"]
    return CanonicalRecord(
        source_provider="IBRD",
        fiscal_year=fiscal_year,
        classification=row["Classification"],
        grouping=row["Grouping"],
        final_category=row["Final Category"],
        category=category,
        line_item=line_item,
        amount_usd_million=float(row[amount_key]),
        extracted_at=extracted_at or _dt.datetime.utcnow().isoformat(),
        idempotency_key=_make_idempotency_key("IBRD", fiscal_year, category, line_item),
    )


def standardize_ida_row(row: Mapping[str, Any], extracted_at: str | None = None) -> CanonicalRecord:
    """Standarkan satu baris dari dataset IDA (DS01003, kolom bergaya JSON)."""
    fiscal_year = _parse_fiscal_year(row["year"])
    category = row["category"]
    line_item = row["line_item_description"]
    return CanonicalRecord(
        source_provider="IDA",
        fiscal_year=fiscal_year,
        classification=row["classification"],
        grouping=row["grouping"],
        final_category=row["final_category"],
        category=category,
        line_item=line_item,
        amount_usd_million=float(row["amount_us__millions"]),
        extracted_at=extracted_at or _dt.datetime.utcnow().isoformat(),
        idempotency_key=_make_idempotency_key("IDA", fiscal_year, category, line_item),
    )
