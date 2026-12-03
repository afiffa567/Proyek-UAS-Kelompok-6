"""
Wrapper akses RDBMS (PostgreSQL) untuk Load Worker.

Skema mengikuti rancangan pada proposal (bagian "Rencana Implementasi Teknis"
poin 4): tabel fakta `fact_balance_sheet` + dimensi `dim_institution`,
`dim_category`, `dim_fiscal_year`. Lihat db/init.sql untuk DDL lengkap.

Sama seperti common/mq.py, modul ini punya dua jalur:
  - LOCAL_MODE=1 -> `InMemoryWarehouse`, penyimpanan in-memory (list of dict)
    supaya Load Worker bisa didemonstrasikan/diuji tanpa PostgreSQL sungguhan.
  - LOCAL_MODE=0 -> koneksi PostgreSQL sungguhan lewat psycopg2.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from . import config


def get_connection():
    """Buka koneksi ke PostgreSQL sesuai konfigurasi di common/config.py."""
    import psycopg2

    return psycopg2.connect(
        host=config.POSTGRES_HOST,
        port=config.POSTGRES_PORT,
        dbname=config.POSTGRES_DB,
        user=config.POSTGRES_USER,
        password=config.POSTGRES_PASSWORD,
    )


def upsert_fact(conn, record: dict) -> None:
    """
    Simpan satu baris hasil Transform ke `fact_balance_sheet`.

    Memakai `ON CONFLICT (idempotency_key) DO UPDATE` sehingga pemrosesan ulang
    oleh scheduler (mis. saat API dipanggil lagi) tidak menduplikasi baris --
    inilah mekanisme idempotensi yang dijelaskan pada proposal bagian 2.6.
    """
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO fact_balance_sheet
                (idempotency_key, source_provider, fiscal_year, classification,
                 canonical_category, original_category, line_item,
                 amount_usd_million, match_method, match_score, extracted_at, loaded_at)
            VALUES (%(idempotency_key)s, %(source_provider)s, %(fiscal_year)s, %(classification)s,
                    %(canonical_category)s, %(original_category)s, %(line_item)s,
                    %(amount_usd_million)s, %(match_method)s, %(match_score)s, %(extracted_at)s, now())
            ON CONFLICT (idempotency_key) DO UPDATE SET
                amount_usd_million = EXCLUDED.amount_usd_million,
                loaded_at = now()
            """,
            record,
        )
    conn.commit()


@dataclass
class InMemoryWarehouse:
    """Simulasi RDBMS di dalam memori untuk mode LOCAL_MODE=1 (demo/pengujian)."""

    rows: dict[str, dict] = field(default_factory=dict)  # keyed by idempotency_key

    def upsert_fact(self, record: dict) -> None:
        self.rows[record["idempotency_key"]] = record

    def query_total_assets(self, fiscal_year: str | None = None) -> list[dict]:
        results = [
            r for r in self.rows.values()
            if r["canonical_category"] == "Total Assets"
            and (fiscal_year is None or r["fiscal_year"] == fiscal_year)
        ]
        return sorted(results, key=lambda r: (r["fiscal_year"], r["source_provider"]))

    def to_dataframe(self):
        import pandas as pd

        return pd.DataFrame(list(self.rows.values()))
