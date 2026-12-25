"use client";

import { useEffect, useState } from "react";
import {
  AlertTriangle,
  Check,
  Copy,
  ExternalLink,
  RefreshCw,
  Send,
} from "lucide-react";

import { arthalaApi, ArthalaApiError, type TelegramLinkResponse } from "@/lib/api";
import { useLocale } from "@/lib/i18n/LocaleProvider";
import { formatCountdownMmSs, type WebUserSession } from "@/lib/watchlist/session";

interface TelegramConnectCardProps {
  session: WebUserSession;
  onRefreshStatus: () => Promise<void>;
  onSwitchToAccount: () => void;
}

export function TelegramConnectCard({
  session,
  onRefreshStatus,
  onSwitchToAccount,
}: TelegramConnectCardProps) {
  const { t } = useLocale();

  const [linkData, setLinkData] = useState<TelegramLinkResponse | null>(null);
  const [secondsLeft, setSecondsLeft] = useState(0);
  const [generating, setGenerating] = useState(false);
  const [refreshing, setRefreshing] = useState(false);
  const [copied, setCopied] = useState(false);
  const [errorMessage, setErrorMessage] = useState<string | null>(null);

  const hasLiveJwt = session.mode === "jwt" && Boolean(session.accessToken);
  const isExpired = linkData !== null && secondsLeft <= 0;

  useEffect(() => {
    if (secondsLeft <= 0) return;
    const timer = setInterval(() => {
      setSecondsLeft((prev) => Math.max(0, prev - 1));
    }, 1000);
    return () => clearInterval(timer);
  }, [secondsLeft]);

  // Auto-refresh connection state when the investor returns from Telegram app.
  useEffect(() => {
    if (!hasLiveJwt || !linkData || isExpired || session.telegramConnected) {
      return;
    }
    const handleFocus = () => {
      void onRefreshStatus();
    };
    window.addEventListener("focus", handleFocus);
    return () => window.removeEventListener("focus", handleFocus);
  }, [hasLiveJwt, linkData, isExpired, session.telegramConnected, onRefreshStatus]);

  async function handleGenerateLink() {
    if (!hasLiveJwt || !session.accessToken) {
      setErrorMessage(t.watchlistPage.telegram.requiresAccountNotice);
      return;
    }
    setGenerating(true);
    setCopied(false);
    setErrorMessage(null);
    try {
      const res = await arthalaApi.createTelegramLink(session.accessToken);
      setLinkData(res);
      setSecondsLeft(res.expires_in_seconds);
    } catch (err) {
      setLinkData(null);
      setSecondsLeft(0);
      if (err instanceof ArthalaApiError && err.status === 401) {
        setErrorMessage(t.watchlistPage.telegram.sessionExpiredError);
      } else if (err instanceof ArthalaApiError && err.detail) {
        setErrorMessage(err.detail);
      } else {
        setErrorMessage(t.watchlistPage.telegram.generateErrorFallback);
      }
    } finally {
      setGenerating(false);
    }
  }

  async function handleCheckStatus() {
    setRefreshing(true);
    try {
      await onRefreshStatus();
    } finally {
      setRefreshing(false);
    }
  }

  async function handleCopyCommand() {
    if (!linkData) return;
    const cmd = `/start ${linkData.token}`;
    try {
      await navigator.clipboard.writeText(cmd);
      setCopied(true);
      setTimeout(() => setCopied(false), 2000);
    } catch {
      // Clipboard unavailable in restricted context.
    }
  }

  return (
    <section
      data-testid="telegram-connect-card"
      className="rounded-2xl border border-slate-800 bg-[#0c1424] p-5 sm:p-6"
    >
      <div className="flex flex-wrap items-start justify-between gap-3">
        <div className="flex items-start gap-2.5">
          <span className="flex h-9 w-9 shrink-0 items-center justify-center rounded-xl border border-sky-500/30 bg-sky-500/12 text-sky-400">
            <Send className="h-5 w-5" aria-hidden="true" />
          </span>
          <div>
            <h2 className="text-base font-bold text-white">
              {t.watchlistPage.telegram.title}
            </h2>
            <p className="mt-0.5 text-xs text-slate-400">
              {t.watchlistPage.telegram.subtitle}
            </p>
          </div>
        </div>

        <span
          data-testid="telegram-connection-badge"
          className={`inline-flex items-center gap-1.5 rounded-full border px-2.5 py-0.5 text-xs font-semibold ${
            session.telegramConnected
              ? "border-emerald-500/35 bg-emerald-500/12 text-emerald-300"
              : "border-slate-700 bg-slate-900 text-slate-300"
          }`}
        >
          <span
            className={`h-1.5 w-1.5 rounded-full ${
              session.telegramConnected ? "bg-emerald-400" : "bg-slate-400"
            }`}
          />
          <span>
            {session.telegramConnected
              ? t.watchlistPage.telegram.connectedBadge
              : t.watchlistPage.telegram.notConnectedBadge}
          </span>
        </span>
      </div>

      <ol className="mt-4 space-y-2 text-xs text-slate-300">
        {t.watchlistPage.telegram.steps.map((step, idx) => (
          <li key={step} className="flex items-start gap-2">
            <span className="inline-flex h-5 w-5 shrink-0 items-center justify-center rounded-full bg-slate-800 font-mono text-[10px] font-bold text-sky-300">
              {idx + 1}
            </span>
            <span className="leading-relaxed">{step}</span>
          </li>
        ))}
      </ol>

      <div className="mt-5 space-y-3">
        {!hasLiveJwt ? (
          <div
            data-testid="telegram-requires-account-notice"
            className="space-y-3 rounded-xl border border-amber-500/35 bg-amber-500/10 p-4 text-xs text-amber-200"
          >
            <div className="flex items-start gap-2">
              <AlertTriangle
                className="mt-0.5 h-4 w-4 shrink-0 text-amber-400"
                aria-hidden="true"
              />
              <p className="leading-relaxed">
                {t.watchlistPage.telegram.requiresAccountNotice}
              </p>
            </div>
            <button
              type="button"
              onClick={onSwitchToAccount}
              data-testid="telegram-switch-account-btn"
              className="inline-flex w-full cursor-pointer items-center justify-center rounded-lg bg-amber-400 px-3 py-2 text-xs font-bold text-slate-950 transition-colors hover:bg-amber-300"
            >
              {t.watchlistPage.telegram.switchToAccountCta}
            </button>
          </div>
        ) : (
          <>
            <button
              type="button"
              disabled={generating}
              onClick={() => void handleGenerateLink()}
              data-testid="generate-telegram-link-btn"
              className="inline-flex w-full cursor-pointer items-center justify-center gap-2 rounded-xl bg-sky-500 px-4 py-2.5 text-sm font-bold text-slate-950 transition-colors hover:bg-sky-400 disabled:opacity-60"
            >
              <Send className="h-4 w-4" aria-hidden="true" />
              <span>
                {generating
                  ? t.watchlistPage.telegram.regenerating
                  : t.watchlistPage.telegram.generateButton}
              </span>
            </button>

            {errorMessage && (
              <div
                role="alert"
                data-testid="telegram-link-error"
                className="flex items-start gap-2 rounded-xl border border-rose-500/35 bg-rose-500/10 px-3.5 py-2.5 text-xs text-rose-200"
              >
                <AlertTriangle
                  className="mt-0.5 h-4 w-4 shrink-0 text-rose-400"
                  aria-hidden="true"
                />
                <span>{errorMessage}</span>
              </div>
            )}

            {linkData && (
              <div
                data-testid="telegram-link-result"
                className="rounded-xl border border-sky-500/30 bg-slate-950/80 p-4"
              >
                <div className="flex flex-wrap items-center justify-between gap-2 text-xs">
                  <span className="break-all font-mono text-sky-300">
                    /start {linkData.token}
                  </span>
                  <span
                    className={`font-mono font-semibold ${
                      isExpired ? "text-rose-400" : "text-emerald-300"
                    }`}
                  >
                    {isExpired
                      ? t.watchlistPage.telegram.expiredNotice
                      : t.watchlistPage.telegram.expiresIn.replace(
                          "{time}",
                          formatCountdownMmSs(secondsLeft),
                        )}
                  </span>
                </div>

                <div className="mt-3 flex flex-wrap gap-2">
                  <a
                    href={linkData.deep_link_url}
                    target="_blank"
                    rel="noopener noreferrer"
                    data-testid="telegram-deeplink-anchor"
                    className="inline-flex flex-1 items-center justify-center gap-1.5 rounded-lg bg-emerald-500 px-3 py-2 text-xs font-bold text-slate-950 transition-colors hover:bg-emerald-400"
                  >
                    <span>{t.watchlistPage.telegram.openDeepLink}</span>
                    <ExternalLink className="h-3.5 w-3.5" aria-hidden="true" />
                  </a>

                  <button
                    type="button"
                    onClick={() => void handleCopyCommand()}
                    className="inline-flex cursor-pointer items-center justify-center gap-1.5 rounded-lg border border-slate-700 bg-slate-900 px-3 py-2 text-xs font-semibold text-slate-200 transition-colors hover:border-sky-500/40"
                  >
                    {copied ? (
                      <Check
                        className="h-3.5 w-3.5 text-emerald-400"
                        aria-hidden="true"
                      />
                    ) : (
                      <Copy className="h-3.5 w-3.5" aria-hidden="true" />
                    )}
                    <span>
                      {copied
                        ? t.watchlistPage.telegram.copied
                        : t.watchlistPage.telegram.copyCommand}
                    </span>
                  </button>
                </div>

                {!session.telegramConnected && (
                  <button
                    type="button"
                    disabled={refreshing}
                    onClick={() => void handleCheckStatus()}
                    data-testid="telegram-refresh-status-btn"
                    className="mt-2.5 inline-flex w-full cursor-pointer items-center justify-center gap-1.5 rounded-lg border border-slate-700 bg-slate-900/90 px-3 py-1.5 text-[11px] font-semibold text-slate-200 transition-colors hover:border-emerald-500/40 hover:text-emerald-300 disabled:opacity-60"
                  >
                    <RefreshCw
                      className={`h-3.5 w-3.5 ${refreshing ? "animate-spin" : ""}`}
                      aria-hidden="true"
                    />
                    <span>
                      {refreshing
                        ? t.watchlistPage.telegram.refreshingStatus
                        : t.watchlistPage.telegram.refreshStatusButton}
                    </span>
                  </button>
                )}
              </div>
            )}
          </>
        )}
      </div>
    </section>
  );
}
