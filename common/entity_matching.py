"""
Entity matching / normalisasi teks antar-label IBRD dan IDA.

Pendekatan (sesuai proposal, bagian "Rencana Implementasi Teknis" poin 2):
  1. Normalisasi teks dasar (lower-case, hapus spasi ganda & tanda baca berlebih)
     supaya variasi penulisan seperti "arrangements" vs. "agreements" dan beda
     spasi di sekitar tanda hubung tidak dianggap kategori berbeda.
  2. Kamus sinonim eksplisit untuk kasus yang sudah teridentifikasi dari kedua
     dataset riil (lihat proposal 2.6):
        - "Investments-Trading (...security lending arrangements)" (IBRD)
          ~ "Investments - Trading (...security lending agreements)" (IDA)
     keduanya dipetakan ke kategori kanonik yang sama: "Investments - Trading".
  3. Untuk kategori yang TIDAK punya padanan satu-ke-satu (mis. IDA punya
     "Concessional partner loans, at amortized cost" yang tidak ada di IBRD),
     kategori tersebut TIDAK dipaksakan sama dengan kategori IBRD manapun,
     melainkan diberi kategori kanonik sendiri ("Borrowings - Concessional
     Partner Loans") dan ditandai is_provider_specific=True.
  4. Sebagai fallback terakhir untuk label yang belum ada di kamus, dipakai
     pencocokan string berbasis rapidfuzz (token_sort_ratio) dengan ambang
     batas tertentu -- inilah bentuk "pengolahan data teks (NLP ringan)" yang
     diminta pada soal UAS.
"""

from __future__ import annotations

import re
from dataclasses import dataclass

from rapidfuzz import fuzz, process

# Ambang kemiripan (0-100) untuk menerima hasil fuzzy matching sebagai padanan.
FUZZY_MATCH_THRESHOLD = 85


def normalize_text(text: str) -> str:
    """Normalisasi dasar: lower-case, seragamkan tanda hubung/spasi, hapus tanda baca minor."""
    text = text.lower()
    text = text.replace("agreements", "arrangements")  # sinonim IDA vs IBRD
    text = re.sub(r"\s*-\s*", "-", text)                # "a - b" dan "a-b" dianggap sama
    text = re.sub(r"\s+", " ", text).strip()
    return text


# Kamus kanonik: { label_ternormalisasi -> kategori_kanonik }
# Dibangun dari perbandingan langsung kedua dataset riil (lihat proposal bagian 2.6).
_CANONICAL_SYNONYMS: dict[str, str] = {
    normalize_text("Investments-Trading (including securities transferred under repurchase or security lending arrangements)"): "Investments - Trading",
    normalize_text("Investments - Trading (including securities transferred under repurchase or security lending agreements)"): "Investments - Trading",
    normalize_text("Investments - Trading"): "Investments - Trading",
    normalize_text("Trading (including securities transferred under repurchase or security lending agreements)"): "Investments - Trading",
    normalize_text("Borrowings, at amortized cost"): "Borrowings - Amortized Cost",
    normalize_text("Market borrowings, at amortized cost"): "Borrowings - Amortized Cost",
    normalize_text("Borrowings, at fair value"): "Borrowings - Fair Value",
    normalize_text("Market borrowings, at fair value"): "Borrowings - Fair Value",
    normalize_text("Net Loans Outstanding"): "Net Loans Outstanding",
    normalize_text("Total Loans"): "Total Loans",
    normalize_text("Total loans approved"): "Total Loans",
    normalize_text("Total Assets"): "Total Assets",
    normalize_text("Total Equity and Liabilities"): "Total Liabilities and Equity",
    normalize_text("Total Liabilities and Equity"): "Total Liabilities and Equity",
}

# Kategori yang SENGAJA tidak dipetakan ke kategori IBRD manapun karena memang
# tidak punya padanan konsep (mandat konsesional khusus IDA).
_PROVIDER_SPECIFIC: dict[str, str] = {
    normalize_text("Concessional Partner Loans (at amortized costs)"): "Borrowings - Concessional Partner Loans",
    normalize_text("Concessional partner loans, at amortized cost"): "Borrowings - Concessional Partner Loans",
    normalize_text("Borrowings from Swiss Confederation"): "Borrowings - Concessional Partner Loans",
    normalize_text("Loan from Swiss Confederation - Not yet due"): "Borrowings - Concessional Partner Loans",
}


@dataclass
class MatchResult:
    canonical_category: str
    match_method: str   # "dictionary" | "provider_specific" | "fuzzy" | "unmatched"
    score: float         # 0-100, 100 untuk kecocokan kamus persis
    is_provider_specific: bool = False


def canonicalize_category(line_item_description: str) -> MatchResult:
    """
    Memetakan deskripsi baris (line item) mentah ke kategori kanonik.

    Ini adalah fungsi inti yang dipanggil oleh Transform Worker untuk setiap
    pesan yang masuk dari antrean `q.extract`.
    """
    normalized = normalize_text(line_item_description)

    if normalized in _PROVIDER_SPECIFIC:
        return MatchResult(
            canonical_category=_PROVIDER_SPECIFIC[normalized],
            match_method="provider_specific",
            score=100.0,
            is_provider_specific=True,
        )

    if normalized in _CANONICAL_SYNONYMS:
        return MatchResult(
            canonical_category=_CANONICAL_SYNONYMS[normalized],
            match_method="dictionary",
            score=100.0,
        )

    # Fallback: fuzzy matching terhadap seluruh label yang sudah dikenal di kamus.
    choices = list(_CANONICAL_SYNONYMS.keys()) + list(_PROVIDER_SPECIFIC.keys())
    best = process.extractOne(normalized, choices, scorer=fuzz.token_sort_ratio)
    if best is not None and best[1] >= FUZZY_MATCH_THRESHOLD:
        matched_label, score, _ = best
        canonical = _CANONICAL_SYNONYMS.get(matched_label) or _PROVIDER_SPECIFIC.get(matched_label)
        return MatchResult(
            canonical_category=canonical,
            match_method="fuzzy",
            score=float(score),
            is_provider_specific=matched_label in _PROVIDER_SPECIFIC,
        )

    # Tidak ditemukan padanan -- kategori asli dipakai apa adanya, ditandai "unmatched"
    # supaya bisa direview manual / ditambahkan ke kamus sinonim di kemudian hari.
    return MatchResult(
        canonical_category=line_item_description,
        match_method="unmatched",
        score=0.0,
    )
