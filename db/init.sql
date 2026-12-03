-- Skema basis data untuk Load Worker.
-- Dijalankan otomatis oleh image resmi `postgres` saat kontainer pertama kali
-- dibuat (lihat docker-compose.yml, volume ./db:/docker-entrypoint-initdb.d).

CREATE TABLE IF NOT EXISTS dim_institution (
    institution_code VARCHAR(10) PRIMARY KEY,   -- 'IBRD' / 'IDA'
    institution_name VARCHAR(100) NOT NULL,
    mandate          VARCHAR(255)
);

INSERT INTO dim_institution (institution_code, institution_name, mandate) VALUES
    ('IBRD', 'International Bank for Reconstruction and Development',
     'Pinjaman suku bunga pasar untuk negara berpenghasilan menengah'),
    ('IDA',  'International Development Association',
     'Kredit dan hibah konsesional untuk negara berpenghasilan rendah'),
    ('WBG_COMBINED', 'World Bank Group (Gabungan IBRD + IDA)',
     'Baris hasil agregasi lintas-entitas yang dihasilkan oleh Transform Worker')
ON CONFLICT (institution_code) DO NOTHING;

CREATE TABLE IF NOT EXISTS dim_category (
    category_id        SERIAL PRIMARY KEY,
    canonical_category  VARCHAR(255) NOT NULL UNIQUE,
    is_provider_specific BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE TABLE IF NOT EXISTS dim_fiscal_year (
    fiscal_year VARCHAR(4) PRIMARY KEY,
    period_end  DATE
);

-- Tabel fakta: satu baris per (provider, tahun fiskal, kategori kanonik).
CREATE TABLE IF NOT EXISTS fact_balance_sheet (
    id                  BIGSERIAL PRIMARY KEY,
    idempotency_key     VARCHAR(16) NOT NULL UNIQUE,
    source_provider     VARCHAR(10) NOT NULL REFERENCES dim_institution(institution_code),
    fiscal_year         VARCHAR(4) NOT NULL,
    classification      VARCHAR(100) NOT NULL,
    canonical_category  VARCHAR(255) NOT NULL,
    original_category   VARCHAR(255) NOT NULL,
    line_item           VARCHAR(500) NOT NULL,
    amount_usd_million  NUMERIC(18, 2) NOT NULL,
    match_method        VARCHAR(20) NOT NULL,   -- dictionary | provider_specific | fuzzy | unmatched
    match_score         NUMERIC(5, 2) NOT NULL,
    extracted_at        TIMESTAMPTZ NOT NULL,
    loaded_at           TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_fact_provider_year
    ON fact_balance_sheet (source_provider, fiscal_year);

CREATE INDEX IF NOT EXISTS idx_fact_category
    ON fact_balance_sheet (canonical_category);

-- View bantu: Total Aset gabungan WBG (IBRD + IDA) per tahun fiskal,
-- sebagaimana dicontohkan pada proposal bagian "Contoh Skenario dan
-- Perhitungan Konkret" (skenario WBG_COMBINED).
CREATE OR REPLACE VIEW v_total_assets_combined AS
SELECT
    fiscal_year,
    SUM(amount_usd_million) FILTER (WHERE source_provider = 'IBRD') AS ibrd_total_assets,
    SUM(amount_usd_million) FILTER (WHERE source_provider = 'IDA')  AS ida_total_assets,
    SUM(amount_usd_million) AS combined_total_assets
FROM fact_balance_sheet
WHERE canonical_category = 'Total Assets'
GROUP BY fiscal_year
ORDER BY fiscal_year;
