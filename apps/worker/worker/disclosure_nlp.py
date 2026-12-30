"""Indonesian & English IDX Corporate Disclosure NLP Urgency Classifier (Task 6.2).

Designed strictly for the 1 vCPU / 2 GB Coolify VPS guardrail (``arthala-worker`` hard cap
``mem_limit: 250m``):
- Pure Python 3.12 stdlib + Pydantic v2 (zero ``transformers``/``torch``/``spacy``/``sklearn``).
- Specialized for Bursa Efek Indonesia (BEI / IDX) *Keterbukaan Informasi* filings in both
  Bahasa Indonesia and English:
  - Financial-domain text normalization & lightweight Indonesian morphological stemming.
  - Phrase n-gram + stemmed token weighted scoring across 6 IDX categories:
    ``SPECIAL_MONITORING``, ``DIVIDEND``, ``EARNINGS``, ``CORPORATE_ACTION``,
    ``GOVERNANCE``, and ``GENERAL``.
  - Context-aware negation & relief de-escalation (e.g., *pencabutan suspensi* / *lifting
    of suspension* or *tidak terdapat fakta material* prevents false ``CRITICAL`` panic).
  - Calibrated urgency probability ``[0.05, 0.99]`` and bilingual EN/ID alert rationales.
"""

from __future__ import annotations

import math
import re
from dataclasses import dataclass
from typing import Literal

from prometheus_client import Counter
from pydantic import BaseModel, Field

AlertSeverity = Literal["CRITICAL", "HIGH", "MEDIUM"]
DisclosureCategory = Literal[
    "SPECIAL_MONITORING",
    "DIVIDEND",
    "EARNINGS",
    "CORPORATE_ACTION",
    "GOVERNANCE",
    "GENERAL",
]

_VALID_CATEGORIES: frozenset[str] = frozenset(
    {
        "SPECIAL_MONITORING",
        "DIVIDEND",
        "EARNINGS",
        "CORPORATE_ACTION",
        "GOVERNANCE",
        "GENERAL",
    }
)

WORKER_DISCLOSURES_CLASSIFIED_TOTAL = Counter(
    "worker_disclosures_classified_total",
    "Total IDX corporate disclosures classified by NLP category and urgency severity",
    labelnames=("category", "severity"),
)

_NON_ALNUM_RE = re.compile(r"[^a-z0-9\s\-]+")
_WHITESPACE_RE = re.compile(r"\s+")

# Lightweight Indonesian financial morphology normalization map (avoids external Sastrawi dep).
_ID_FINANCIAL_LEMMAS: dict[str, str] = {
    "kepailitan": "pailit",
    "dipailitkan": "pailit",
    "penghentian": "henti",
    "dihentikan": "henti",
    "penghapusan": "hapus",
    "penundaan": "tunda",
    "ditunda": "tunda",
    "pembatalan": "batal",
    "dibatalkan": "batal",
    "pemangkasan": "pangkas",
    "dipangkas": "pangkas",
    "penurunan": "turun",
    "menurun": "turun",
    "pembagian": "bagi",
    "membagikan": "bagi",
    "pembayaran": "bayar",
    "keterlambatan": "terlambat",
    "pengunduran": "undur",
    "mengundurkan": "undur",
    "pengambilalihan": "ambilalih",
    "penggabungan": "gabung",
    "pemecahan": "pecah",
    "pembelian": "beli",
    "penerbitan": "terbit",
    "pencabutan": "cabut",
    "pembukaan": "buka",
    "pemeriksaan": "periksa",
    "pembekuan": "beku",
    "kerugian": "rugi",
    "berkelanjutan": "lanjut",
    "keberlangsungan": "kelangsungan",
}


@dataclass(frozen=True, slots=True)
class _DisclosureSignalRule:
    """Weighted IDX phrase/keyword signal rule for category & urgency classification."""

    phrase: str
    category: DisclosureCategory
    weight: float
    severity_floor: AlertSeverity
    label_en: str
    label_id: str


# Ordered domain lexicon covering Indonesian BEI / OJK filings & English equivalents.
_SIGNAL_RULES: tuple[_DisclosureSignalRule, ...] = (
    # --- SPECIAL_MONITORING (credit distress, FCA, suspension, regulatory crisis) ---
    _DisclosureSignalRule(
        "pkpu",
        "SPECIAL_MONITORING",
        4.2,
        "CRITICAL",
        "Debt moratorium petition (PKPU)",
        "Permohonan PKPU / restrukturisasi utang",
    ),
    _DisclosureSignalRule(
        "tunda kewajiban bayar utang",
        "SPECIAL_MONITORING",
        4.2,
        "CRITICAL",
        "Debt moratorium petition (PKPU)",
        "Penundaan kewajiban pembayaran utang (PKPU)",
    ),
    _DisclosureSignalRule(
        "pailit",
        "SPECIAL_MONITORING",
        4.4,
        "CRITICAL",
        "Bankruptcy filing",
        "Permohonan / status pailit",
    ),
    _DisclosureSignalRule(
        "gugatan pailit",
        "SPECIAL_MONITORING",
        4.4,
        "CRITICAL",
        "Bankruptcy lawsuit",
        "Gugatan kepailitan",
    ),
    _DisclosureSignalRule(
        "delisting",
        "SPECIAL_MONITORING",
        4.3,
        "CRITICAL",
        "Delisting notice",
        "Potensi / pemberitahuan delisting",
    ),
    _DisclosureSignalRule(
        "hapus pencatatan",
        "SPECIAL_MONITORING",
        4.3,
        "CRITICAL",
        "Exchange delisting notice",
        "Penghapusan pencatatan saham BEI",
    ),
    _DisclosureSignalRule(
        "suspensi",
        "SPECIAL_MONITORING",
        3.9,
        "CRITICAL",
        "Trading suspension",
        "Suspensi perdagangan saham",
    ),
    _DisclosureSignalRule(
        "suspension",
        "SPECIAL_MONITORING",
        3.9,
        "CRITICAL",
        "Trading suspension",
        "Suspensi perdagangan saham",
    ),
    _DisclosureSignalRule(
        "henti sementara perdagangan",
        "SPECIAL_MONITORING",
        3.9,
        "CRITICAL",
        "Temporary trading halt",
        "Penghentian sementara perdagangan",
    ),
    _DisclosureSignalRule(
        "trading halt",
        "SPECIAL_MONITORING",
        3.8,
        "CRITICAL",
        "Trading halt",
        "Penghentian sementara perdagangan",
    ),
    _DisclosureSignalRule(
        "gagal bayar",
        "SPECIAL_MONITORING",
        4.3,
        "CRITICAL",
        "Payment default",
        "Gagal bayar kewajiban utang",
    ),
    _DisclosureSignalRule(
        "wanprestasi",
        "SPECIAL_MONITORING",
        4.0,
        "CRITICAL",
        "Event of default",
        "Wanprestasi / cedera janji",
    ),
    _DisclosureSignalRule(
        "default",
        "SPECIAL_MONITORING",
        3.6,
        "CRITICAL",
        "Credit default signal",
        "Indikasi gagal bayar (default)",
    ),
    _DisclosureSignalRule(
        "notasi khusus",
        "SPECIAL_MONITORING",
        3.7,
        "CRITICAL",
        "IDX Special Notation alert",
        "Penerapan Notasi Khusus BEI",
    ),
    _DisclosureSignalRule(
        "pemantauan khusus",
        "SPECIAL_MONITORING",
        3.7,
        "CRITICAL",
        "IDX Special Monitoring Board (FCA)",
        "Papan Pemantauan Khusus (FCA)",
    ),
    _DisclosureSignalRule(
        "full call auction",
        "SPECIAL_MONITORING",
        3.6,
        "CRITICAL",
        "Full Call Auction (FCA) board",
        "Skema Full Call Auction (FCA)",
    ),
    _DisclosureSignalRule(
        "fca",
        "SPECIAL_MONITORING",
        3.4,
        "CRITICAL",
        "Special Monitoring (FCA)",
        "Pemantauan Khusus (FCA)",
    ),
    _DisclosureSignalRule(
        "opini tidak wajar",
        "SPECIAL_MONITORING",
        4.0,
        "CRITICAL",
        "Adverse audit opinion",
        "Opini audit tidak wajar",
    ),
    _DisclosureSignalRule(
        "tidak menyatakan pendapat",
        "SPECIAL_MONITORING",
        3.9,
        "CRITICAL",
        "Disclaimer of audit opinion",
        "Opini audit disclaimer",
    ),
    _DisclosureSignalRule(
        "adverse",
        "SPECIAL_MONITORING",
        3.6,
        "CRITICAL",
        "Adverse audit/credit event",
        "Opini / kejadian merugikan (adverse)",
    ),
    _DisclosureSignalRule(
        "going concern",
        "SPECIAL_MONITORING",
        3.7,
        "CRITICAL",
        "Going-concern warning",
        "Keraguan kelangsungan usaha (going concern)",
    ),
    _DisclosureSignalRule(
        "kelangsungan usaha",
        "SPECIAL_MONITORING",
        3.6,
        "CRITICAL",
        "Going-concern risk",
        "Isu kelangsungan usaha",
    ),
    _DisclosureSignalRule(
        "ekuitas negatif",
        "SPECIAL_MONITORING",
        3.9,
        "CRITICAL",
        "Negative equity (Notation E)",
        "Ekuitas negatif (Notasi E)",
    ),
    _DisclosureSignalRule(
        "restrukturisasi utang",
        "SPECIAL_MONITORING",
        3.3,
        "HIGH",
        "Debt restructuring",
        "Restrukturisasi utang",
    ),
    _DisclosureSignalRule(
        "unusual market activity",
        "SPECIAL_MONITORING",
        3.2,
        "HIGH",
        "IDX Unusual Market Activity (UMA)",
        "Unusual Market Activity (UMA) BEI",
    ),
    _DisclosureSignalRule(
        "uma",
        "SPECIAL_MONITORING",
        2.9,
        "HIGH",
        "IDX UMA warning",
        "Peringatan UMA BEI",
    ),
    _DisclosureSignalRule(
        "beku kegiatan usaha",
        "SPECIAL_MONITORING",
        3.9,
        "CRITICAL",
        "Business operations frozen",
        "Pembekuan kegiatan usaha",
    ),
    _DisclosureSignalRule(
        "cabut izin usaha",
        "SPECIAL_MONITORING",
        4.1,
        "CRITICAL",
        "Business license revocation",
        "Pencabutan izin usaha",
    ),
    # --- DIVIDEND (payout schedules, interim/final, and cut/omission red flags) ---
    _DisclosureSignalRule(
        "tidak bagi dividen",
        "DIVIDEND",
        3.8,
        "CRITICAL",
        "Dividend omission announced",
        "Keputusan tidak membagikan dividen",
    ),
    _DisclosureSignalRule(
        "batal dividen",
        "DIVIDEND",
        3.9,
        "CRITICAL",
        "Dividend cancellation",
        "Pembatalan pembagian dividen",
    ),
    _DisclosureSignalRule(
        "tunda bayar dividen",
        "DIVIDEND",
        3.6,
        "CRITICAL",
        "Dividend payment delayed",
        "Penundaan pembayaran dividen",
    ),
    _DisclosureSignalRule(
        "pangkas dividen",
        "DIVIDEND",
        3.7,
        "CRITICAL",
        "Dividend cut signal",
        "Pemangkasan dividen",
    ),
    _DisclosureSignalRule(
        "dividend cut",
        "DIVIDEND",
        3.7,
        "CRITICAL",
        "Dividend cut signal",
        "Pemangkasan dividen",
    ),
    _DisclosureSignalRule(
        "dividend suspension",
        "DIVIDEND",
        3.8,
        "CRITICAL",
        "Dividend suspension",
        "Penghentian dividen",
    ),
    _DisclosureSignalRule(
        "dividen tunai",
        "DIVIDEND",
        2.8,
        "HIGH",
        "Cash dividend announcement",
        "Pengumuman dividen tunai",
    ),
    _DisclosureSignalRule(
        "dividen interim",
        "DIVIDEND",
        2.7,
        "HIGH",
        "Interim dividend announcement",
        "Pengumuman dividen interim",
    ),
    _DisclosureSignalRule(
        "dividen final",
        "DIVIDEND",
        2.7,
        "HIGH",
        "Final dividend announcement",
        "Pengumuman dividen final",
    ),
    _DisclosureSignalRule(
        "bagi dividen",
        "DIVIDEND",
        2.6,
        "HIGH",
        "Dividend distribution schedule",
        "Jadwal pembagian dividen",
    ),
    _DisclosureSignalRule(
        "cum-date",
        "DIVIDEND",
        2.4,
        "HIGH",
        "Dividend cum-date schedule",
        "Jadwal cum-date dividen",
    ),
    _DisclosureSignalRule(
        "cum date",
        "DIVIDEND",
        2.4,
        "HIGH",
        "Dividend cum-date schedule",
        "Jadwal cum-date dividen",
    ),
    _DisclosureSignalRule(
        "cash dividend",
        "DIVIDEND",
        2.7,
        "HIGH",
        "Cash dividend announcement",
        "Pengumuman dividen tunai",
    ),
    _DisclosureSignalRule(
        "dividen",
        "DIVIDEND",
        2.2,
        "HIGH",
        "Dividend corporate filing",
        "Keterbukaan informasi dividen",
    ),
    _DisclosureSignalRule(
        "dividend",
        "DIVIDEND",
        2.2,
        "HIGH",
        "Dividend corporate filing",
        "Keterbukaan informasi dividen",
    ),
    # --- EARNINGS (financial statements, late filing Notasi L, net losses) ---
    _DisclosureSignalRule(
        "terlambat penyampaian laporan keuangan",
        "EARNINGS",
        3.8,
        "CRITICAL",
        "Late financial filing (Notation L risk)",
        "Keterlambatan laporan keuangan (risiko Notasi L)",
    ),
    _DisclosureSignalRule(
        "belum menyampaikan laporan keuangan",
        "EARNINGS",
        3.8,
        "CRITICAL",
        "Unfiled financial statement (Notation L)",
        "Belum menyampaikan laporan keuangan (Notasi L)",
    ),
    _DisclosureSignalRule(
        "rugi bersih",
        "EARNINGS",
        3.1,
        "HIGH",
        "Net loss reported",
        "Laporan rugi bersih",
    ),
    _DisclosureSignalRule(
        "net loss",
        "EARNINGS",
        3.1,
        "HIGH",
        "Net loss reported",
        "Laporan rugi bersih",
    ),
    _DisclosureSignalRule(
        "turun laba",
        "EARNINGS",
        2.9,
        "HIGH",
        "Earnings contraction",
        "Penurunan laba bersih",
    ),
    _DisclosureSignalRule(
        "laporan keuangan",
        "EARNINGS",
        2.3,
        "HIGH",
        "Financial statements release",
        "Penyampaian laporan keuangan",
    ),
    _DisclosureSignalRule(
        "lapkeu",
        "EARNINGS",
        2.2,
        "HIGH",
        "Financial statements release",
        "Penyampaian laporan keuangan",
    ),
    _DisclosureSignalRule(
        "financial statement",
        "EARNINGS",
        2.3,
        "HIGH",
        "Financial statements release",
        "Penyampaian laporan keuangan",
    ),
    _DisclosureSignalRule(
        "kinerja keuangan",
        "EARNINGS",
        2.1,
        "HIGH",
        "Financial performance update",
        "Pembaruan kinerja keuangan",
    ),
    # --- CORPORATE_ACTION (HMETD dilution, M&A, buyback, stock split, RUPSLB) ---
    _DisclosureSignalRule(
        "hmetd",
        "CORPORATE_ACTION",
        3.0,
        "HIGH",
        "Rights issue (HMETD) dilution event",
        "Penambahan modal dengan HMETD (rights issue)",
    ),
    _DisclosureSignalRule(
        "rights issue",
        "CORPORATE_ACTION",
        3.0,
        "HIGH",
        "Rights issue dilution event",
        "Penambahan modal (rights issue)",
    ),
    _DisclosureSignalRule(
        "private placement",
        "CORPORATE_ACTION",
        2.9,
        "HIGH",
        "Private placement (PMTHMETD)",
        "Private placement (PMTHMETD)",
    ),
    _DisclosureSignalRule(
        "pmthmetd",
        "CORPORATE_ACTION",
        2.9,
        "HIGH",
        "Non-preemptive share issuance (PMTHMETD)",
        "Penambahan modal tanpa HMETD (PMTHMETD)",
    ),
    _DisclosureSignalRule(
        "reverse stock",
        "CORPORATE_ACTION",
        3.2,
        "HIGH",
        "Reverse stock split",
        "Penggabungan saham (reverse stock split)",
    ),
    _DisclosureSignalRule(
        "tender offer",
        "CORPORATE_ACTION",
        2.9,
        "HIGH",
        "Mandatory/voluntary tender offer",
        "Penawaran tender (tender offer)",
    ),
    _DisclosureSignalRule(
        "penawaran tender",
        "CORPORATE_ACTION",
        2.9,
        "HIGH",
        "Tender offer",
        "Penawaran tender saham",
    ),
    _DisclosureSignalRule(
        "akuisisi",
        "CORPORATE_ACTION",
        2.8,
        "HIGH",
        "Acquisition corporate action",
        "Aksi korporasi akuisisi",
    ),
    _DisclosureSignalRule(
        "ambilalih",
        "CORPORATE_ACTION",
        2.8,
        "HIGH",
        "Corporate takeover / acquisition",
        "Pengambilalihan perusahaan",
    ),
    _DisclosureSignalRule(
        "merger",
        "CORPORATE_ACTION",
        2.8,
        "HIGH",
        "Corporate merger",
        "Penggabungan usaha (merger)",
    ),
    _DisclosureSignalRule(
        "divestasi",
        "CORPORATE_ACTION",
        2.6,
        "HIGH",
        "Asset/subsidiary divestment",
        "Divestasi aset / entitas anak",
    ),
    _DisclosureSignalRule(
        "buyback",
        "CORPORATE_ACTION",
        2.5,
        "HIGH",
        "Share buyback program",
        "Pembelian kembali saham (buyback)",
    ),
    _DisclosureSignalRule(
        "beli kembali saham",
        "CORPORATE_ACTION",
        2.5,
        "HIGH",
        "Share buyback program",
        "Pembelian kembali saham (buyback)",
    ),
    _DisclosureSignalRule(
        "stock split",
        "CORPORATE_ACTION",
        2.4,
        "HIGH",
        "Stock split",
        "Pemecahan nilai nominal saham (stock split)",
    ),
    _DisclosureSignalRule(
        "pecah nilai nominal",
        "CORPORATE_ACTION",
        2.4,
        "HIGH",
        "Stock split",
        "Pemecahan nilai nominal saham",
    ),
    _DisclosureSignalRule(
        "transaksi material",
        "CORPORATE_ACTION",
        2.6,
        "HIGH",
        "Material corporate transaction",
        "Transaksi material",
    ),
    _DisclosureSignalRule(
        "transaksi afiliasi",
        "CORPORATE_ACTION",
        2.3,
        "HIGH",
        "Affiliated-party transaction",
        "Transaksi afiliasi",
    ),
    _DisclosureSignalRule(
        "rupslb",
        "CORPORATE_ACTION",
        2.2,
        "HIGH",
        "Extraordinary General Meeting (RUPSLB)",
        "Rapat Umum Pemegang Saham Luar Biasa (RUPSLB)",
    ),
    _DisclosureSignalRule(
        "rups",
        "CORPORATE_ACTION",
        1.5,
        "MEDIUM",
        "Annual General Meeting (RUPS) notice",
        "Pemanggilan / hasil RUPS",
    ),
    _DisclosureSignalRule(
        "obligasi",
        "CORPORATE_ACTION",
        2.0,
        "MEDIUM",
        "Bond issuance / obligation notice",
        "Penerbitan / informasi obligasi",
    ),
    # --- GOVERNANCE (OJK enforcement, fraud, executive resignations, insider trades) ---
    _DisclosureSignalRule(
        "periksa ojk",
        "GOVERNANCE",
        3.8,
        "CRITICAL",
        "OJK regulatory investigation",
        "Pemeriksaan regulator OJK",
    ),
    _DisclosureSignalRule(
        "sanksi administratif",
        "GOVERNANCE",
        3.5,
        "CRITICAL",
        "Regulatory administrative sanction",
        "Sanksi administratif OJK/BEI",
    ),
    _DisclosureSignalRule(
        "fraud",
        "GOVERNANCE",
        4.1,
        "CRITICAL",
        "Fraud allegation / incident",
        "Indikasi / temuan fraud",
    ),
    _DisclosureSignalRule(
        "penggelapan",
        "GOVERNANCE",
        4.1,
        "CRITICAL",
        "Embezzlement / fraud incident",
        "Dugaan penggelapan dana",
    ),
    _DisclosureSignalRule(
        "undur diri direktur utama",
        "GOVERNANCE",
        3.3,
        "HIGH",
        "CEO resignation",
        "Pengunduran diri Direktur Utama",
    ),
    _DisclosureSignalRule(
        "undur diri direksi",
        "GOVERNANCE",
        2.9,
        "HIGH",
        "Board of Directors resignation",
        "Pengunduran diri anggota Direksi",
    ),
    _DisclosureSignalRule(
        "undur diri komisaris",
        "GOVERNANCE",
        2.6,
        "HIGH",
        "Board of Commissioners resignation",
        "Pengunduran diri anggota Komisaris",
    ),
    _DisclosureSignalRule(
        "perubahan direksi",
        "GOVERNANCE",
        2.2,
        "MEDIUM",
        "Management board change",
        "Perubahan susunan Direksi",
    ),
    _DisclosureSignalRule(
        "kepemilikan saham",
        "GOVERNANCE",
        2.0,
        "MEDIUM",
        "Insider / major shareholder ownership change",
        "Laporan perubahan kepemilikan saham",
    ),
    _DisclosureSignalRule(
        "perkara hukum",
        "GOVERNANCE",
        2.9,
        "HIGH",
        "Material legal proceeding",
        "Informasi perkara hukum",
    ),
    # --- GENERAL (routine low-urgency filings) ---
    _DisclosureSignalRule(
        "laporan bulanan registrasi pemegang efek",
        "GENERAL",
        0.5,
        "MEDIUM",
        "Monthly shareholder registrar filing",
        "Laporan bulanan registrasi pemegang efek",
    ),
    _DisclosureSignalRule(
        "paparan publik",
        "GENERAL",
        0.8,
        "MEDIUM",
        "Public expose schedule",
        "Jadwal / materi paparan publik",
    ),
    _DisclosureSignalRule(
        "public expose",
        "GENERAL",
        0.8,
        "MEDIUM",
        "Public expose schedule",
        "Jadwal / materi paparan publik",
    ),
    _DisclosureSignalRule(
        "perubahan alamat",
        "GENERAL",
        0.4,
        "MEDIUM",
        "Corporate address update",
        "Perubahan alamat kantor emiten",
    ),
)

# Relief / negation patterns that prevent false CRITICAL panic alerts.
_RELIEF_PATTERNS: tuple[str, ...] = (
    "cabut suspensi",
    "cabut henti sementara",
    "buka kembali perdagangan",
    "lifting of suspension",
    "unsuspension",
    "keluar dari pemantauan khusus",
    "keluar dari papan pemantauan khusus",
    "cabut notasi khusus",
)

_MATERIALITY_NEGATION_PATTERNS: tuple[str, ...] = (
    "tidak terdapat kejadian",
    "tidak terdapat fakta material",
    "tidak terdapat informasi material",
    "tidak ada kejadian penting",
    "tidak ada fakta material",
    "tidak ada informasi material",
    "no material information",
    "no material event",
    "bukan transaksi material",
)

_SEVERITY_RANK: dict[AlertSeverity, int] = {
    "MEDIUM": 1,
    "HIGH": 2,
    "CRITICAL": 3,
}


def normalize_idx_text(text: str) -> str:
    """Normalize Indonesian & English IDX headline text and apply financial stemming."""
    lowered = text.lower().replace("/", " ").replace("_", " ")
    cleaned = _NON_ALNUM_RE.sub(" ", lowered)
    tokens = _WHITESPACE_RE.sub(" ", cleaned).strip().split()
    stemmed = [_ID_FINANCIAL_LEMMAS.get(tok, tok) for tok in tokens]
    return " ".join(stemmed)


def _phrase_in_text(normalized_text: str, phrase: str) -> bool:
    """Match whole word/phrase boundaries to prevent accidental substring collisions."""
    if not phrase:
        return False
    pattern = rf"(?<![a-z0-9]){re.escape(phrase)}(?![a-z0-9])"
    return re.search(pattern, normalized_text) is not None


class DisclosureClassification(BaseModel):
    """Structured output from the Indonesian & English IDX Disclosure NLP Classifier."""

    category: DisclosureCategory
    severity: AlertSeverity
    urgency_score: float = Field(ge=0.0, le=1.0)
    confidence: float = Field(ge=0.0, le=1.0)
    matched_signals: tuple[str, ...] = ()
    is_negated_or_relief: bool = False
    rationale_en: str
    rationale_id: str


class IndonesianDisclosureClassifier:
    """Domain-specialized IDX disclosure urgency & category NLP classifier (zero heavy deps)."""

    def classify(
        self,
        *,
        title: str,
        hint_category: str = "GENERAL",
    ) -> DisclosureClassification:
        """Classify an IDX disclosure headline into category, severity, and urgency score."""
        norm_text = normalize_idx_text(title)
        upper_hint = hint_category.strip().upper() or "GENERAL"

        is_relief = any(_phrase_in_text(norm_text, pat) for pat in _RELIEF_PATTERNS)
        is_negated = any(_phrase_in_text(norm_text, pat) for pat in _MATERIALITY_NEGATION_PATTERNS)

        category_rule_weights: dict[DisclosureCategory, list[float]] = {
            "SPECIAL_MONITORING": [],
            "DIVIDEND": [],
            "EARNINGS": [],
            "CORPORATE_ACTION": [],
            "GOVERNANCE": [],
            "GENERAL": [],
        }
        matched_rules: list[_DisclosureSignalRule] = []
        matched_phrases: list[str] = []

        for rule in _SIGNAL_RULES:
            if _phrase_in_text(norm_text, rule.phrase):
                category_rule_weights[rule.category].append(rule.weight)
                matched_rules.append(rule)
                matched_phrases.append(rule.phrase)

        # Combine primary signal with diminishing secondary evidence so overlapping synonyms
        # (e.g., "dividen" + "dividen tunai" + "bagi dividen") do not inflate urgency to CRITICAL.
        category_scores: dict[DisclosureCategory, float] = {
            cat: (
                max(weights) + min(1.2, 0.25 * (sum(weights) - max(weights)))
                if weights
                else (0.25 if cat == "GENERAL" else 0.0)
            )
            for cat, weights in category_rule_weights.items()
        }

        # Incorporate producer hint category lightly when valid (NLP text dominates).
        if upper_hint in _VALID_CATEGORIES and upper_hint != "GENERAL":
            hint_cat: DisclosureCategory = upper_hint  # type: ignore[assignment]
            hint_bonus = 1.6 if hint_cat == "SPECIAL_MONITORING" else 0.9
            category_scores[hint_cat] += hint_bonus

        # Pick winning category (prefer higher risk precedence on exact ties).
        precedence: tuple[DisclosureCategory, ...] = (
            "SPECIAL_MONITORING",
            "DIVIDEND",
            "GOVERNANCE",
            "EARNINGS",
            "CORPORATE_ACTION",
            "GENERAL",
        )
        best_category: DisclosureCategory = max(
            precedence,
            key=lambda cat: (category_scores[cat], -precedence.index(cat)),
        )
        best_score = category_scores[best_category]

        # Determine severity floor strictly from matched signals & upstream hint.
        severity: AlertSeverity = "MEDIUM"
        has_critical_signal = upper_hint == "SPECIAL_MONITORING"
        if upper_hint == "SPECIAL_MONITORING":
            severity = "CRITICAL"
        elif upper_hint in {"DIVIDEND", "EARNINGS", "CORPORATE_ACTION"}:
            severity = "HIGH"

        for rule in matched_rules:
            if rule.severity_floor == "CRITICAL":
                has_critical_signal = True
            if _SEVERITY_RANK[rule.severity_floor] > _SEVERITY_RANK[severity]:
                severity = rule.severity_floor

        # Compute calibrated logistic urgency score in [0.05, 0.99].
        raw_logit = best_score - 2.15

        is_negated_or_relief = False
        if is_relief and best_category == "SPECIAL_MONITORING":
            is_negated_or_relief = True
            severity = "HIGH"
            raw_logit = max(-0.2, min(raw_logit - 1.7, 0.85))
        elif is_negated and best_category not in {"SPECIAL_MONITORING", "DIVIDEND"}:
            is_negated_or_relief = True
            severity = "MEDIUM"
            best_category = "GENERAL"
            raw_logit = -1.35

        urgency_score = round(max(0.05, min(0.99, 1.0 / (1.0 + math.exp(-raw_logit)))), 4)

        # Harmonize severity with urgency score without auto-escalating non-critical filings.
        if not is_negated_or_relief:
            if (
                has_critical_signal
                and urgency_score >= 0.80
                and _SEVERITY_RANK[severity] < _SEVERITY_RANK["CRITICAL"]
            ):
                severity = "CRITICAL"
            elif urgency_score >= 0.55 and _SEVERITY_RANK[severity] < _SEVERITY_RANK["HIGH"]:
                severity = "HIGH"

        # Compute classification confidence from margin between top-1 and top-2 categories.
        sorted_scores = sorted(category_scores.values(), reverse=True)
        margin = sorted_scores[0] - (sorted_scores[1] if len(sorted_scores) > 1 else 0.0)
        confidence = round(max(0.35, min(0.99, 1.0 / (1.0 + math.exp(-(0.55 * margin))))), 4)

        top_rules = sorted(matched_rules, key=lambda r: r.weight, reverse=True)[:3]
        if is_relief and best_category == "SPECIAL_MONITORING":
            rationale_en = "Suspension/monitoring relief notice (de-escalated from crisis urgency)"
            rationale_id = "Pencabutan suspensi/pemantauan khusus (diturunkan dari urgensi kritis)"
        elif is_negated and is_negated_or_relief:
            rationale_en = "Routine clarification confirming no material event"
            rationale_id = "Klarifikasi rutin: tidak terdapat kejadian atau fakta material"
        elif top_rules:
            rationale_en = "; ".join(dict.fromkeys(r.label_en for r in top_rules))
            rationale_id = "; ".join(dict.fromkeys(r.label_id for r in top_rules))
        else:
            rationale_en = f"Standard IDX {best_category.lower().replace('_', ' ')} disclosure"
            rationale_id = f"Keterbukaan informasi BEI kategori {best_category.lower()}"

        dedup_signals = tuple(dict.fromkeys(matched_phrases))[:5]
        WORKER_DISCLOSURES_CLASSIFIED_TOTAL.labels(
            category=best_category,
            severity=severity,
        ).inc()

        return DisclosureClassification(
            category=best_category,
            severity=severity,
            urgency_score=urgency_score,
            confidence=confidence,
            matched_signals=dedup_signals,
            is_negated_or_relief=is_negated_or_relief,
            rationale_en=rationale_en,
            rationale_id=rationale_id,
        )
