"""``@ArthalaIDBot`` Telegram command handlers & async alert sender (Task 3.4)."""

from __future__ import annotations

import json
from collections.abc import Sequence
from datetime import UTC, date, datetime
from typing import Any, Literal, Protocol

import structlog
from prometheus_client import Counter
from telegram import Update
from telegram.ext import Application, ApplicationBuilder, CommandHandler, ContextTypes

from apps.worker.worker.config import WorkerSettings
from apps.worker.worker.db import WorkerRepositoryProtocol, normalize_ticker_symbol

logger: structlog.stdlib.BoundLogger = structlog.get_logger(__name__)

WORKER_TELEGRAM_COMMANDS_TOTAL = Counter(
    "worker_telegram_commands_total",
    "Total Telegram bot commands processed by @ArthalaIDBot",
    labelnames=("command",),
)


class AlertSenderProtocol(Protocol):
    """Async Telegram message sender interface (real Bot API or offline test fake)."""

    async def send_message(self, chat_id: int, text: str) -> None: ...


def _is_user_pro_active(user: dict[str, Any] | None) -> bool:
    if user is None:
        return False
    if str(user.get("plan_tier") or "FREE").upper() != "PRO":
        return False
    exp = user.get("pro_expires_at")
    if exp is None:
        return True
    if isinstance(exp, datetime):
        exp_utc = exp if exp.tzinfo is not None else exp.replace(tzinfo=UTC)
        return exp_utc > datetime.now(tz=UTC)
    return True


def _user_lang(user: dict[str, Any] | None) -> Literal["en", "id"]:
    if user is None:
        return "en"
    return "id" if str(user.get("preferred_lang") or "en").lower() == "id" else "en"


def _parse_shap_drivers(raw: Any) -> list[dict[str, Any]]:
    parsed: Any = raw
    if isinstance(raw, str):
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError:
            return []
    if not isinstance(parsed, list):
        return []
    return [d for d in parsed if isinstance(d, dict)]


class TelegramCommandService:
    """Pure async handler logic for ``/start``, ``/status``, ``/watchlist``, and ``/score``."""

    def __init__(
        self,
        *,
        settings: WorkerSettings,
        repo: WorkerRepositoryProtocol,
    ) -> None:
        self._settings = settings
        self._repo = repo

    async def handle_start(self, *, chat_id: int, args: Sequence[str]) -> str:
        """Handle ``/start`` or ``/start <single_use_link_token>`` (15-min TTL)."""
        WORKER_TELEGRAM_COMMANDS_TOTAL.labels(command="start").inc()
        token = args[0].strip() if args else ""

        if token:
            claimed = await self._repo.claim_telegram_link_token(
                token=token,
                telegram_chat_id=chat_id,
                ttl_seconds=self._settings.telegram_link_token_ttl_seconds,
            )
            if claimed is None:
                logger.info("worker.telegram_link_rejected", chat_id=chat_id)
                return (
                    "Invalid, expired, or already-used linking token.\n"
                    "Token tautan tidak valid, kedaluwarsa (>15 menit), atau sudah dipakai.\n"
                    "Please generate a new link from your Arthala ID /watchlist page."
                )

            lang = _user_lang(claimed)
            tier = "PRO" if _is_user_pro_active(claimed) else "FREE"
            email = str(claimed.get("email") or "")
            logger.info(
                "worker.telegram_account_linked",
                chat_id=chat_id,
                user_id=claimed.get("id"),
                plan_tier=tier,
            )
            if lang == "id":
                return (
                    f"Akun Arthala ID ({email}) berhasil ditautkan!\n"
                    f"Paket aktif: {tier}\n"
                    "Perintah tersedia: /status, /watchlist, /score <KODE_SAHAM>"
                )
            return (
                f"Arthala ID account ({email}) linked successfully!\n"
                f"Active plan: {tier}\n"
                "Available commands: /status, /watchlist, /score <TICKER>"
            )

        return (
            "Welcome to @ArthalaIDBot — Arthala ID by Robit Al Hazmi.\n"
            "IDX Fundamental, Dividend & Financial Distress Intelligence.\n\n"
            "Commands:\n"
            "- /start <link_token> — Link your Arthala ID account\n"
            "- /status — View your plan, ETL freshness & active ML model\n"
            "- /watchlist — List your watched IDX tickers\n"
            "- /score <TICKER> — Check distress risk tier & SHAP drivers (e.g. /score BBCA)"
        )

    async def handle_status(self, *, chat_id: int) -> str:
        """Handle ``/status`` showing user tier, watchlist count, and live platform health."""
        WORKER_TELEGRAM_COMMANDS_TOTAL.labels(command="status").inc()
        user = await self._repo.get_user_by_chat_id(chat_id)
        lang = _user_lang(user)
        sys_info = await self._repo.get_system_status_summary()

        tickers_tracked = int(sys_info.get("tickers_tracked") or 0)
        as_of = sys_info.get("latest_as_of_date")
        as_of_str = as_of.isoformat() if isinstance(as_of, date) else str(as_of or "N/A")
        model_ver = str(sys_info.get("active_model_version") or "rule-baseline-v0")
        drift_flag = bool(sys_info.get("drift_detected", False))

        if user is not None:
            wl = await self._repo.get_user_watchlist(str(user["id"]))
            pro_active = _is_user_pro_active(user)
            tier_label = "PRO (Real-time alerts)" if pro_active else "FREE (Daily EOD summary)"
            exp = user.get("pro_expires_at")
            exp_str = exp.date().isoformat() if isinstance(exp, datetime) else "-"
            acct_en = (
                f"Account: {user['email']} | Plan: {tier_label}\n"
                f"Pro Expiry: {exp_str} | Watchlist: {len(wl)} tickers"
            )
            acct_id = (
                f"Akun: {user['email']} | Paket: {tier_label}\n"
                f"Masa Pro: {exp_str} | Watchlist: {len(wl)} emiten"
            )
        else:
            acct_en = "Account: Not linked (open /watchlist on Arthala ID web to connect)"
            acct_id = "Akun: Belum tertaut (buka /watchlist di web Arthala ID untuk menautkan)"

        if lang == "id":
            drift_txt = "DRIFT TERDETEKSI" if drift_flag else "STABIL"
            return (
                "Status Arthala ID\n"
                f"{acct_id}\n\n"
                f"Data BEI: {tickers_tracked} emiten (per {as_of_str})\n"
                f"Model ML Aktif: {model_ver}\n"
                f"Status Drift Fitur: {drift_txt}"
            )

        drift_txt_en = "DRIFT DETECTED" if drift_flag else "HEALTHY"
        return (
            "Arthala ID Status\n"
            f"{acct_en}\n\n"
            f"IDX Coverage: {tickers_tracked} tickers (as of {as_of_str})\n"
            f"Active ML Model: {model_ver}\n"
            f"Feature Drift Status: {drift_txt_en}"
        )

    async def handle_watchlist(self, *, chat_id: int) -> str:
        """Handle ``/watchlist`` showing the linked user's watched IDX tickers."""
        WORKER_TELEGRAM_COMMANDS_TOTAL.labels(command="watchlist").inc()
        user = await self._repo.get_user_by_chat_id(chat_id)
        if user is None:
            return (
                "Your Telegram chat is not linked to an Arthala ID account yet.\n"
                "Open /watchlist on Arthala ID web and tap 'Connect Telegram' to get a link token."
            )

        lang = _user_lang(user)
        items = await self._repo.get_user_watchlist(str(user["id"]))
        if not items:
            if lang == "id":
                return "Watchlist Anda masih kosong. Tambahkan saham BEI melalui web Arthala ID."
            return "Your watchlist is currently empty. Add IDX tickers on the Arthala ID web app."

        pro_active = _is_user_pro_active(user)
        lines: list[str] = []
        if lang == "id":
            mode = "Notifikasi Real-Time PRO" if pro_active else "Ringkasan Harian FREE"
            lines.append(f"Watchlist Arthala ID ({len(items)} emiten — {mode}):")
        else:
            mode = "PRO Real-Time Alerts" if pro_active else "FREE Daily EOD Summary"
            lines.append(f"Arthala ID Watchlist ({len(items)} tickers — {mode}):")

        for item in items:
            tkr = str(item["ticker"])
            price = item.get("close_price")
            chg = item.get("daily_change_pct")
            div_y = item.get("dividend_yield_pct")
            tier = str(item.get("risk_tier") or "N/A")
            div_tier = str(item.get("dividend_safety_tier") or "").strip().upper()
            price_str = f"Rp{float(price):,.0f}" if price is not None else "N/A"
            chg_str = f"{float(chg):+.2f}%" if chg is not None else "0.00%"
            div_str = f"{float(div_y):.2f}%" if div_y is not None else "-"
            div_safety_suffix = f" | Div: [{div_tier}]" if div_tier else ""
            lines.append(
                f"- {tkr}: {price_str} ({chg_str}) | Yield {div_str} | [{tier}]{div_safety_suffix}"
            )

        return "\n".join(lines)

    async def handle_score(self, *, chat_id: int, args: Sequence[str]) -> str:
        """Handle ``/score <TICKER>`` returning risk tier (and exact SHAP for PRO)."""
        WORKER_TELEGRAM_COMMANDS_TOTAL.labels(command="score").inc()
        if not args or not args[0].strip():
            return "Usage: /score <TICKER> (example: /score BBCA or /score WSKT)"

        ticker = normalize_ticker_symbol(args[0])
        user = await self._repo.get_user_by_chat_id(chat_id)
        lang = _user_lang(user)
        pro_active = _is_user_pro_active(user)

        row = await self._repo.get_ticker_score(ticker)
        if row is None:
            if lang == "id":
                return f"Emiten '{ticker}' tidak ditemukan di basis data Arthala ID."
            return f"Ticker '{ticker}' was not found in the Arthala ID database."

        company = str(row.get("company_name") or ticker)
        risk_tier = str(row.get("risk_tier") or "N/A")
        close_p = row.get("close_price")
        price_str = f"Rp{float(close_p):,.0f}" if close_p is not None else "N/A"
        per = row.get("per_ttm")
        pbv = row.get("pbv")
        roe = row.get("roe_pct")
        div_y = row.get("dividend_yield_pct")
        val_line = (
            f"Price: {price_str} | "
            f"PER: {f'{float(per):.2f}x' if per is not None else 'N/A'} | "
            f"PBV: {f'{float(pbv):.2f}x' if pbv is not None else 'N/A'} | "
            f"ROE: {f'{float(roe):.1f}%' if roe is not None else 'N/A'} | "
            f"Yield: {f'{float(div_y):.2f}%' if div_y is not None else '0.00%'}"
        )

        notations = [str(n) for n in (row.get("special_notations") or [])]
        notations_txt = f" | Notasi Khusus: {', '.join(notations)}" if notations else ""
        div_safety_tier = str(row.get("dividend_safety_tier") or "").strip().upper()
        div_cut_prob = row.get("dividend_cut_prob")

        if not pro_active:
            div_line_id = f"\nKeamanan Dividen: [{div_safety_tier}]" if div_safety_tier else ""
            div_line_en = f"\nDividend Safety: [{div_safety_tier}]" if div_safety_tier else ""
            if lang == "id":
                return (
                    f"{ticker} — {company}\n"
                    f"Tingkat Risiko: [{risk_tier}]{notations_txt}{div_line_id}\n"
                    f"{val_line}\n\n"
                    "Upgrade ke Arthala ID Pro (Rp39.000/bln) untuk melihat probabilitas "
                    "distress pasti, probabilitas pangkas dividen >25% & "
                    "3 faktor utama SHAP (EN/ID)."
                )
            return (
                f"{ticker} — {company}\n"
                f"Risk Tier: [{risk_tier}]{notations_txt}{div_line_en}\n"
                f"{val_line}\n\n"
                "Upgrade to Arthala ID Pro (Rp39.000/mo) to unlock exact distress probability, "
                ">25% dividend cut probability & Top-3 SHAP risk explanations."
            )

        prob = row.get("distress_prob")
        prob_str = f"{float(prob) * 100.0:.1f}%" if prob is not None else "N/A"
        altman = row.get("altman_z_score")
        beneish = row.get("beneish_m_score")
        model_ver = str(row.get("model_version") or "rule-baseline-v0")
        raw_shap = row.get("shap_top3_id") if lang == "id" else row.get("shap_top3_en")
        drivers = _parse_shap_drivers(raw_shap)

        lines = [
            f"{ticker} — {company}",
            (
                f"Tingkat Risiko: [{risk_tier}] (Probabilitas: {prob_str}){notations_txt}"
                if lang == "id"
                else f"Risk Tier: [{risk_tier}] (Probability: {prob_str}){notations_txt}"
            ),
            val_line,
            (
                f"Altman Z: {f'{float(altman):.2f}' if altman is not None else 'N/A'} | "
                f"Beneish M: {f'{float(beneish):.2f}' if beneish is not None else 'N/A'} | "
                f"Model: {model_ver}"
            ),
        ]
        if div_safety_tier:
            cut_str = f" ({float(div_cut_prob) * 100.0:.1f}%)" if div_cut_prob is not None else ""
            lines.append(
                f"Keamanan Dividen (v1.5): [{div_safety_tier}] Prob. Pangkas >25%{cut_str}"
                if lang == "id"
                else f"Dividend Safety (v1.5): [{div_safety_tier}] Cut >25% Prob{cut_str}"
            )
        if drivers:
            lines.append("Top-3 Faktor SHAP:" if lang == "id" else "Top-3 SHAP Drivers:")
            for idx, drv in enumerate(drivers[:3], start=1):
                reason = str(drv.get("reason") or drv.get("label") or drv.get("feature", ""))
                lines.append(f"{idx}. {reason}")

        return "\n".join(lines)


class ArthalaTelegramBot:
    """Async ``python-telegram-bot`` v22 wrapper for ``@ArthalaIDBot``."""

    def __init__(
        self,
        *,
        settings: WorkerSettings,
        command_service: TelegramCommandService,
    ) -> None:
        self._settings = settings
        self._commands = command_service
        self._app: Application[Any, Any, Any, Any, Any, Any] | None = None

    def _build_application(self) -> Application[Any, Any, Any, Any, Any, Any]:
        token = self._settings.telegram_bot_token.strip()
        if not token:
            raise RuntimeError("TELEGRAM_BOT_TOKEN is not configured")

        app = ApplicationBuilder().token(token).build()
        app.add_handler(CommandHandler("start", self._on_start))
        app.add_handler(CommandHandler("status", self._on_status))
        app.add_handler(CommandHandler("watchlist", self._on_watchlist))
        app.add_handler(CommandHandler("score", self._on_score))
        return app

    async def _on_start(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
    ) -> None:
        if update.effective_chat is None or update.message is None:
            return
        reply = await self._commands.handle_start(
            chat_id=update.effective_chat.id,
            args=list(context.args or []),
        )
        await update.message.reply_text(reply)

    async def _on_status(
        self,
        update: Update,
        _context: ContextTypes.DEFAULT_TYPE,
    ) -> None:
        if update.effective_chat is None or update.message is None:
            return
        reply = await self._commands.handle_status(chat_id=update.effective_chat.id)
        await update.message.reply_text(reply)

    async def _on_watchlist(
        self,
        update: Update,
        _context: ContextTypes.DEFAULT_TYPE,
    ) -> None:
        if update.effective_chat is None or update.message is None:
            return
        reply = await self._commands.handle_watchlist(chat_id=update.effective_chat.id)
        await update.message.reply_text(reply)

    async def _on_score(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
    ) -> None:
        if update.effective_chat is None or update.message is None:
            return
        reply = await self._commands.handle_score(
            chat_id=update.effective_chat.id,
            args=list(context.args or []),
        )
        await update.message.reply_text(reply)

    async def start(self) -> None:
        """Initialize Telegram bot application and start async long-polling."""
        if not self._settings.telegram_bot_token.strip():
            logger.warning("worker.telegram_token_missing_polling_disabled")
            return
        self._app = self._build_application()
        await self._app.initialize()
        await self._app.start()
        if self._app.updater is not None:
            await self._app.updater.start_polling(drop_pending_updates=True)
        logger.info("worker.telegram_bot_started", bot=self._settings.telegram_bot_username)

    async def stop(self) -> None:
        """Stop polling and shut down the Telegram bot cleanly."""
        if self._app is not None:
            if self._app.updater is not None and self._app.updater.running:
                await self._app.updater.stop()
            await self._app.stop()
            await self._app.shutdown()
            self._app = None
            logger.info("worker.telegram_bot_stopped")

    async def send_message(self, chat_id: int, text: str) -> None:
        """Send an alert message to ``chat_id`` via Telegram Bot API."""
        if self._app is None:
            logger.warning(
                "worker.telegram_send_skipped_not_started",
                chat_id=chat_id,
            )
            return
        await self._app.bot.send_message(chat_id=chat_id, text=text)
