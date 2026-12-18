"""Deterministic streaming anomaly/disclosure rules & Free vs. Pro dispatch policy (Task 3.4)."""

from __future__ import annotations

import time
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

AlertType = Literal["TICK_ANOMALY", "DISCLOSURE_ALERT"]
AlertSeverity = Literal["CRITICAL", "HIGH", "MEDIUM"]
DispatchAction = Literal["SEND_REALTIME", "DEFER_EOD_FREE", "SKIP_PREFERENCE", "SKIP_DUPLICATE"]

URGENT_DISCLOSURE_KEYWORDS: tuple[str, ...] = (
    "PKPU",
    "PAILIT",
    "DELISTING",
    "SUSPENSI",
    "GAGAL BAYAR",
    "DEFAULT",
    "NOTASI KHUSUS",
    "PEMANTAUAN KHUSUS",
    "FCA",
    "ADVERSE",
)

DIVIDEND_DISCLOSURE_KEYWORDS: tuple[str, ...] = (
    "DIVIDEN",
    "DIVIDEND",
    "CUM DATE",
    "CUM-DATE",
    "TUNAI",
)


class TickPayload(BaseModel):
    """Streaming OHLCV tick contract consumed from ``idx.ticks.raw``."""

    model_config = ConfigDict(extra="ignore")

    event_id: str = ""
    ticker: str
    trade_date: str
    open_price: float = 0.0
    high_price: float = 0.0
    low_price: float = 0.0
    close_price: float
    prev_close_price: float | None = None
    daily_change_pct: float = 0.0
    volume: int = 0
    avg_volume_20d: float | None = None
    volume_ratio: float | None = None
    is_anomaly_candidate: bool = False
    source: str = "replay"
    replayed_at_utc: str = ""


class DisclosurePayload(BaseModel):
    """Streaming IDX disclosure contract consumed from ``idx.disclosures.raw``."""

    model_config = ConfigDict(extra="ignore")

    event_id: str = ""
    disclosure_id: str = ""
    ticker: str
    published_at: str = ""
    title: str
    category: str = "GENERAL"
    attachment_url: str | None = None
    filing_hash: str = ""
    source: str = "replay"
    replayed_at_utc: str = ""


class SubscriptionUpdatedPayload(BaseModel):
    """Subscription tier update event consumed from ``user.subscription.updated``."""

    model_config = ConfigDict(extra="ignore")

    user_id: str
    plan_tier: Literal["FREE", "PRO"] = "PRO"
    pro_expires_at: datetime | None = None
    external_tx_id: str | None = None
    telegram_chat_id: int | None = None


class WatchlistSubscriber(BaseModel):
    """User watching a specific IDX ticker with Telegram chat ID and tier status."""

    user_id: str
    email: str = ""
    preferred_lang: Literal["en", "id"] = "en"
    telegram_chat_id: int
    plan_tier: Literal["FREE", "PRO"] = "FREE"
    pro_expires_at: datetime | None = None
    ticker: str
    alert_on_disclosure: bool = True
    alert_on_anomaly: bool = True
    alert_on_dividend: bool = True
    alert_on_risk_shift: bool = True

    def is_pro_active(self, *, now: datetime | None = None) -> bool:
        """Return ``True`` when the user holds an active, unexpired PRO subscription."""
        if self.plan_tier != "PRO":
            return False
        if self.pro_expires_at is None:
            return True
        ref_now = now or datetime.now(tz=UTC)
        exp = (
            self.pro_expires_at
            if self.pro_expires_at.tzinfo is not None
            else self.pro_expires_at.replace(tzinfo=UTC)
        )
        return exp > ref_now


class DetectedAlert(BaseModel):
    """Normalized anomaly or corporate disclosure alert produced by ``AlertRuleEngine``."""

    alert_type: AlertType
    severity: AlertSeverity
    ticker: str
    dedup_key: str
    category: str
    headline_en: str
    headline_id: str
    details_en: str
    details_id: str
    attachment_url: str | None = None
    event_timestamp: str = Field(default_factory=lambda: datetime.now(tz=UTC).isoformat())


class DispatchDecision(BaseModel):
    """Per-subscriber routing decision strictly separating PRO real-time vs. FREE EOD."""

    action: DispatchAction
    user_id: str
    telegram_chat_id: int
    plan_tier: Literal["FREE", "PRO"]
    lang: Literal["en", "id"]
    message_text: str = ""
    alert: DetectedAlert


def _severity_badge(severity: AlertSeverity) -> str:
    if severity == "CRITICAL":
        return "[CRITICAL]"
    if severity == "HIGH":
        return "[HIGH]"
    return "[INFO]"


def format_alert_message(alert: DetectedAlert, *, lang: Literal["en", "id"]) -> str:
    """Format a concise Telegram alert in English or Bahasa Indonesia."""
    badge = _severity_badge(alert.severity)
    if lang == "id":
        lines = [
            f"{badge} Arthala ID Pro — {alert.ticker}",
            alert.headline_id,
            alert.details_id,
        ]
        if alert.attachment_url:
            lines.append(f"Dokumen IDX: {alert.attachment_url}")
        lines.append("— @ArthalaIDBot | Arthala ID by Robit Al Hazmi")
        return "\n".join(lines)

    lines = [
        f"{badge} Arthala ID Pro — {alert.ticker}",
        alert.headline_en,
        alert.details_en,
    ]
    if alert.attachment_url:
        lines.append(f"IDX Filing: {alert.attachment_url}")
    lines.append("— @ArthalaIDBot | Arthala ID by Robit Al Hazmi")
    return "\n".join(lines)


def format_subscription_welcome(
    sub: SubscriptionUpdatedPayload,
    *,
    lang: Literal["en", "id"] = "en",
) -> str:
    """Format instant Telegram confirmation message upon Pro subscription activation."""
    exp_str = sub.pro_expires_at.date().isoformat() if sub.pro_expires_at else "+30 days"
    if lang == "id":
        return (
            "Arthala ID Pro Aktif!\n"
            f"Paket Anda sekarang PRO (berlaku hingga {exp_str}).\n"
            "Notifikasi real-time anomali harga/volume, keterbukaan informasi BEI, "
            "dan skor risiko SHAP lengkap kini aktif untuk seluruh watchlist Anda.\n"
            "Gunakan /watchlist atau /score BBCA untuk mengecek sekarang."
        )
    return (
        "Arthala ID Pro Activated!\n"
        f"Your subscription is now PRO (valid until {exp_str}).\n"
        "Real-time IDX price/volume anomaly alerts, disclosure notifications, and full "
        "SHAP risk explanations are now unlocked across unlimited watchlist tickers.\n"
        "Use /watchlist or /score BBCA to check right away."
    )


class AlertRuleEngine:
    """Evaluates streaming IDX ticks & disclosures and enforces FREE vs. PRO dispatch rules."""

    def __init__(
        self,
        *,
        price_spike_pct: float = 5.0,
        volume_spike_ratio: float = 2.5,
        dedup_ttl_seconds: int = 3600,
        max_dedup_entries: int = 4096,
    ) -> None:
        self._price_spike_pct = price_spike_pct
        self._volume_spike_ratio = volume_spike_ratio
        self._dedup_ttl = max(0, dedup_ttl_seconds)
        self._max_dedup = max(64, max_dedup_entries)
        self._seen: dict[tuple[int, str], float] = {}
        self._free_eod_buffer: dict[int, tuple[Literal["en", "id"], list[DetectedAlert]]] = {}

    def evaluate_tick(self, tick: TickPayload) -> DetectedAlert | None:
        """Detect abnormal price moves or volume spikes on an IDX OHLCV tick."""
        abs_chg = abs(tick.daily_change_pct)
        vol_ratio = tick.volume_ratio
        price_hit = abs_chg >= self._price_spike_pct
        volume_hit = vol_ratio is not None and vol_ratio >= self._volume_spike_ratio

        if not (price_hit or volume_hit or tick.is_anomaly_candidate):
            return None

        if abs_chg >= 10.0 or (vol_ratio is not None and vol_ratio >= 5.0):
            severity: AlertSeverity = "CRITICAL"
        elif price_hit or (vol_ratio is not None and vol_ratio >= 3.0):
            severity = "HIGH"
        else:
            severity = "MEDIUM"

        sign = "+" if tick.daily_change_pct >= 0.0 else ""
        vol_txt = f"{vol_ratio:.1f}x avg vol" if vol_ratio is not None else f"{tick.volume:,} sh"
        vol_txt_id = (
            f"{vol_ratio:.1f}x rata-rata" if vol_ratio is not None else f"{tick.volume:,} lbr"
        )
        direction_en = "surge" if tick.daily_change_pct >= 0.0 else "drop"
        direction_id = "lonjakan" if tick.daily_change_pct >= 0.0 else "penurunan tajam"

        return DetectedAlert(
            alert_type="TICK_ANOMALY",
            severity=severity,
            ticker=tick.ticker,
            dedup_key=f"tick:{tick.ticker}:{tick.trade_date}:{severity}",
            category="MARKET_ANOMALY",
            headline_en=(
                f"Unusual {direction_en}: Rp{tick.close_price:,.0f} "
                f"({sign}{tick.daily_change_pct:.2f}%, {vol_txt})"
            ),
            headline_id=(
                f"Anomali {direction_id}: Rp{tick.close_price:,.0f} "
                f"({sign}{tick.daily_change_pct:.2f}%, {vol_txt_id})"
            ),
            details_en=(
                f"Trade Date: {tick.trade_date} | Volume: {tick.volume:,} | "
                f"Range: Rp{tick.low_price:,.0f}-Rp{tick.high_price:,.0f}"
            ),
            details_id=(
                f"Tanggal: {tick.trade_date} | Volume: {tick.volume:,} | "
                f"Rentang: Rp{tick.low_price:,.0f}-Rp{tick.high_price:,.0f}"
            ),
            event_timestamp=tick.replayed_at_utc or datetime.now(tz=UTC).isoformat(),
        )

    def evaluate_disclosure(self, disc: DisclosurePayload) -> DetectedAlert:
        """Classify urgency and format bilingual alert payload for an IDX disclosure."""
        upper_title = disc.title.upper()
        upper_cat = disc.category.strip().upper() or "GENERAL"

        is_urgent = upper_cat == "SPECIAL_MONITORING" or any(
            kw in upper_title for kw in URGENT_DISCLOSURE_KEYWORDS
        )
        is_dividend = upper_cat == "DIVIDEND" or any(
            kw in upper_title for kw in DIVIDEND_DISCLOSURE_KEYWORDS
        )

        if is_urgent:
            severity: AlertSeverity = "CRITICAL"
            category = "SPECIAL_MONITORING"
        elif is_dividend:
            severity = "HIGH"
            category = "DIVIDEND"
        elif upper_cat in {"EARNINGS", "CORPORATE_ACTION"}:
            severity = "HIGH"
            category = upper_cat
        else:
            severity = "MEDIUM"
            category = upper_cat

        dedup_suffix = disc.filing_hash or disc.disclosure_id or disc.title[:48]
        return DetectedAlert(
            alert_type="DISCLOSURE_ALERT",
            severity=severity,
            ticker=disc.ticker,
            dedup_key=f"disc:{disc.ticker}:{dedup_suffix}",
            category=category,
            headline_en=f"IDX Disclosure ({category}): {disc.title}",
            headline_id=f"Keterbukaan Informasi BEI ({category}): {disc.title}",
            details_en=f"Published: {disc.published_at or 'Latest'} | Source: {disc.source}",
            details_id=f"Diterbitkan: {disc.published_at or 'Terbaru'} | Sumber: {disc.source}",
            attachment_url=disc.attachment_url,
            event_timestamp=disc.published_at or disc.replayed_at_utc,
        )

    def _matches_preferences(self, alert: DetectedAlert, sub: WatchlistSubscriber) -> bool:
        if alert.alert_type == "TICK_ANOMALY":
            return sub.alert_on_anomaly
        if alert.category == "DIVIDEND":
            return sub.alert_on_dividend or sub.alert_on_disclosure
        if alert.category == "SPECIAL_MONITORING":
            return sub.alert_on_risk_shift or sub.alert_on_disclosure
        return sub.alert_on_disclosure

    def _is_duplicate(self, chat_id: int, dedup_key: str) -> bool:
        if self._dedup_ttl <= 0:
            return False
        now_mono = time.monotonic()
        pair = (chat_id, dedup_key)
        seen_at = self._seen.get(pair)
        if seen_at is not None and (now_mono - seen_at) < self._dedup_ttl:
            return True
        if len(self._seen) >= self._max_dedup:
            # Prune oldest half to keep worker RAM strictly bounded inside 250m cap.
            oldest = sorted(self._seen.items(), key=lambda item: item[1])[: self._max_dedup // 2]
            for old_key, _ in oldest:
                self._seen.pop(old_key, None)
        self._seen[pair] = now_mono
        return False

    def plan_dispatches(
        self,
        alert: DetectedAlert,
        watchers: Sequence[WatchlistSubscriber],
        *,
        now: datetime | None = None,
    ) -> list[DispatchDecision]:
        """Route ``alert`` across watchers enforcing preference flags, dedup, and FREE vs PRO."""
        decisions: list[DispatchDecision] = []
        for sub in watchers:
            if not self._matches_preferences(alert, sub):
                decisions.append(
                    DispatchDecision(
                        action="SKIP_PREFERENCE",
                        user_id=sub.user_id,
                        telegram_chat_id=sub.telegram_chat_id,
                        plan_tier=sub.plan_tier,
                        lang=sub.preferred_lang,
                        alert=alert,
                    )
                )
                continue

            if self._is_duplicate(sub.telegram_chat_id, alert.dedup_key):
                decisions.append(
                    DispatchDecision(
                        action="SKIP_DUPLICATE",
                        user_id=sub.user_id,
                        telegram_chat_id=sub.telegram_chat_id,
                        plan_tier=sub.plan_tier,
                        lang=sub.preferred_lang,
                        alert=alert,
                    )
                )
                continue

            # AGENTS.md §5.4: strictly separate FREE (EOD summary) vs PRO (real-time push).
            if not sub.is_pro_active(now=now):
                self._queue_free_eod_alert(sub.telegram_chat_id, sub.preferred_lang, alert)
                decisions.append(
                    DispatchDecision(
                        action="DEFER_EOD_FREE",
                        user_id=sub.user_id,
                        telegram_chat_id=sub.telegram_chat_id,
                        plan_tier="FREE",
                        lang=sub.preferred_lang,
                        alert=alert,
                    )
                )
                continue

            decisions.append(
                DispatchDecision(
                    action="SEND_REALTIME",
                    user_id=sub.user_id,
                    telegram_chat_id=sub.telegram_chat_id,
                    plan_tier="PRO",
                    lang=sub.preferred_lang,
                    message_text=format_alert_message(alert, lang=sub.preferred_lang),
                    alert=alert,
                )
            )
        return decisions

    def _queue_free_eod_alert(
        self,
        chat_id: int,
        lang: Literal["en", "id"],
        alert: DetectedAlert,
    ) -> None:
        _, existing = self._free_eod_buffer.get(chat_id, (lang, []))
        if len(existing) < 25:
            existing.append(alert)
        self._free_eod_buffer[chat_id] = (lang, existing)

    def drain_free_eod_digests(self) -> list[tuple[int, str]]:
        """Drain buffered FREE-tier alerts into one formatted EOD summary per chat."""
        digests: list[tuple[int, str]] = []
        for chat_id, (lang, alerts) in list(self._free_eod_buffer.items()):
            if not alerts:
                continue
            if lang == "id":
                header = f"Ringkasan EOD Arthala ID ({len(alerts)} peristiwa watchlist):"
                bullets = [f"- {a.ticker}: {a.headline_id}" for a in alerts[:10]]
                footer = "Upgrade ke Arthala ID Pro (Rp39.000/bln) untuk notifikasi real-time."
            else:
                header = f"Arthala ID Daily EOD Summary ({len(alerts)} watchlist events):"
                bullets = [f"- {a.ticker}: {a.headline_en}" for a in alerts[:10]]
                footer = "Upgrade to Arthala ID Pro (Rp39.000/mo) for instant real-time alerts."
            digests.append((chat_id, "\n".join([header, *bullets, footer])))
        self._free_eod_buffer.clear()
        return digests
