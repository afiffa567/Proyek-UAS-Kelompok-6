# Sistem Agregator dan Sinkronisasi Data Neraca Keuangan Multilateral IBRD--IDA

Implementasi UAS mata kuliah **Komputasi Berbasis Jaringan** (S2 Informatika) --
pipeline ETL (Extract-Transform-Load) berbasis *job scheduling* Python dan
*message queuing* RabbitMQ (topic exchange), untuk mengagregasi dan
menyinkronkan data neraca keuangan historis **IBRD** dan **IDA** (dua entitas
di bawah World Bank Group) dari dataset publik *World Bank Finances One*.

Dokumen proposal lengkap (latar belakang, proses bisnis, arsitektur, rencana
evaluasi) ada pada `proposal.pdf` yang menyertai pengumpulan tugas ini.

## Struktur Proyek

```
uas-project/
├── common/                  # Modul inti ETL (dipakai bersama oleh semua notebook)
│   ├── config.py            # Konfigurasi terpusat (env vars, nama exchange/queue, dsb.)
│   ├── schema.py             # Skema kanonik + standarisasi baris IBRD/IDA
│   ├── entity_matching.py   # Pencocokan kategori antar-provider (kamus + fuzzy matching)
│   ├── mq.py                 # Helper RabbitMQ (produksi) + InMemoryBroker (demo)
│   ├── db.py                  # Helper PostgreSQL (produksi) + InMemoryWarehouse (demo)
│   └── pipeline.py           # Orkestrasi Extract / Transform / Load
├── notebooks/                # Notebook Jupyter yang membungkus common/ dengan narasi
│   ├── 00_setup_infrastructure.ipynb
│   ├── 01_extractor_ibrd.ipynb
│   ├── 02_extractor_ida.ipynb
│   ├── 03_transform_worker.ipynb
│   ├── 04_load_worker.ipynb
│   ├── 05_end_to_end_demo.ipynb
│   └── 06_benchmark.ipynb
├── data/                      # Dataset nyata (CSV IBRD, JSON IDA) dari World Bank Finances One
├── db/init.sql                # DDL skema star-schema PostgreSQL (dijalankan otomatis oleh Docker)
├── docker/Dockerfile           # Image JupyterLab untuk menjalankan notebook di dalam Docker
├── docker-compose.yml          # Orkestrasi RabbitMQ + PostgreSQL + JupyterLab
├── requirements.txt
└── .env.example                 # Daftar environment variable yang dipakai
```

## Dua Mode Eksekusi

Seluruh kode di `common/pipeline.py` (bagian inti program) berjalan identik di
kedua mode berikut -- yang berubah hanyalah implementasi broker dan
*warehouse* yang disuntikkan:

| | **LOCAL_MODE=1 (default)** | **LOCAL_MODE=0 (produksi)** |
|---|---|---|
| Message broker | `InMemoryBroker` (simulasi di dalam proses Python) | RabbitMQ sungguhan (topic exchange `etl.finance.topic`) |
| Penyimpanan | `InMemoryWarehouse` (dict di memori) | PostgreSQL (`fact_balance_sheet` + dimensi) |
| Kebutuhan infrastruktur | Tidak ada -- cukup `pip install -r requirements.txt` | `docker compose up -d` |
| Tujuan | Demo cepat, pengembangan, dan notebook ini | Deployment sesungguhnya sesuai proposal |

### Menjalankan dalam mode demo (LOCAL_MODE=1, tanpa Docker)

```bash
cd uas-project
pip install -r requirements.txt
jupyter lab
```

Lalu buka dan jalankan notebook secara berurutan (00 -> 06). Setiap notebook
dapat dijalankan berdiri sendiri (`Run All`) karena masing-masing membuat
`InMemoryBroker`/`InMemoryWarehouse` sendiri untuk keperluan demonstrasi;
`05_end_to_end_demo.ipynb` adalah yang paling representatif karena
menyambungkan ketiga tahap (Extract -> Transform -> Load) dalam satu alur
memakai broker yang sama, dengan seluruh baris kedua dataset (bukan hanya
3 tahun fiskal terakhir).

### Menjalankan dalam mode produksi (LOCAL_MODE=0, dengan Docker)

```bash
cd uas-project
docker compose up -d
```

Ini akan menjalankan tiga container:

- **rabbitmq** -- broker RabbitMQ dengan plugin management aktif (dashboard di `http://localhost:15672`, user/pass default `guest`/`guest`)
- **postgres** -- PostgreSQL dengan skema (`db/init.sql`) otomatis dijalankan saat container pertama kali dibuat
- **jupyter** -- JupyterLab (`http://localhost:8888`, tanpa token) dengan `LOCAL_MODE=0` dan env koneksi sudah diarahkan ke kedua service di atas

Setelah ketiga container `healthy`, jalankan **`00_setup_infrastructure.ipynb`**
sekali untuk mendeklarasikan exchange dan antrean RabbitMQ (skema basis data
sudah otomatis dibuat oleh image `postgres`). Setelah itu, jalankan
`01_extractor_ibrd.ipynb` dan `02_extractor_ida.ipynb` (keduanya akan
terhubung ke RabbitMQ sungguhan dan mempublikasikan pesan ke `q.extract`),
kemudian jalankan Transform Worker dan Load Worker sebagai proses/consumer
terpisah sesuai pola *competing consumers* RabbitMQ (lihat narasi di
`03_transform_worker.ipynb` dan `04_load_worker.ipynb`).

## Validasi yang Sudah Dilakukan

Seluruh pipeline telah divalidasi end-to-end (mode demo) menggunakan kedua
dataset nyata:

- Difilter ke tahun fiskal 2024-2026: 117 baris IBRD + 105 baris IDA
  diekstrak, 225 pesan ditransformasi (termasuk 3 baris agregasi
  `WBG_COMBINED`), 225 baris dimuat -- hasil Total Aset **persis sama** dengan
  angka yang tertulis pada proposal.
- Tanpa filter tahun (seluruh data historis, 1946-2026 untuk IBRD dan
  1961-2026 untuk IDA): memvalidasi cakupan *entity matching* pada skala
  penuh (~5.000 baris gabungan) -- distribusi metode pencocokan dapat dilihat
  pada output `05_end_to_end_demo.ipynb`.

## Keterbatasan yang Diketahui (Jujur Dilaporkan, Bukan Disembunyikan)

1. **Kamus *entity matching* bersifat ilustratif, bukan ekshaustif.**
   `common/entity_matching.py` memuat kamus sinonim untuk kategori-kategori
   utama yang sudah teridentifikasi secara manual (Total Assets, Investments
   - Trading, Borrowings, Net Loans Outstanding, dll). Mayoritas baris masih
   berstatus `unmatched` dan tetap dimuat dengan label kategori aslinya
   (*graceful degradation*), bukan dibuang.
2. ***Fuzzy matching* dapat menghasilkan kecocokan yang salah secara semantik
   akuntansi.** Pengujian pada seluruh dataset menemukan `"Loans
   Outstanding"` cocok secara tekstual dengan `"Net Loans Outstanding"`
   (skor rapidfuzz 89.47, di atas ambang `FUZZY_MATCH_THRESHOLD=85`),
   padahal keduanya berbeda makna (*gross* vs *net* dari provisi kerugian
   pinjaman). Ambang ini perlu dikalibrasi lebih lanjut pada tahap
   implementasi, idealnya dengan validasi oleh pihak yang memahami domain
   akuntansi laporan keuangan.
3. **Benchmark performa (`06_benchmark.ipynb`) pada mode demo mengukur biaya
   komputasi murni tahap Transform**, bukan latensi jaringan/disk I/O
   RabbitMQ & PostgreSQL yang sesungguhnya (karena `InMemoryBroker` tidak
   melibatkan jaringan). Untuk Laporan Kemajuan/Hasil, benchmark perlu
   diulang dengan `LOCAL_MODE=0` (Docker aktif) menjalankan beberapa
   proses/container Transform Worker independen yang saling bersaing
   mengonsumsi `q.transform` (*competing consumers*), bukan
   `ThreadPoolExecutor` di dalam satu proses seperti pada demo.
4. **Identitas kelompok (nama & NIM anggota) masih placeholder** pada
   `proposal.pdf` -- perlu dilengkapi sebelum pengumpulan akhir.

## Sumber Data

- IBRD: *Historical IBRD Balance Sheets Data* (`DS01007` / `RS00937`),
  World Bank Finances One.
- IDA: *Historical IDA Balance Sheets Data* (`DS01003` / `RS00933`),
  World Bank Finances One.

API publik: `https://datacatalogapi.worldbank.org/dexapps/fone/api/apiservice`
(dipakai saat `LOCAL_MODE=0` dan file lokal tidak tersedia; lihat
`common/pipeline.py::fetch_ibrd_rows_from_api` / `fetch_ida_rows_from_api`).
