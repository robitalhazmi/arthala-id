"use client";

import { useEffect, useState } from "react";
import { Check, CheckCircle2, Copy, ExternalLink, Send } from "lucide-react";

import { arthalaApi, type TelegramLinkResponse } from "@/lib/api";
import { getPublicConfig } from "@/lib/config";
import { useLocale } from "@/lib/i18n/LocaleProvider";
import {
  formatCountdownMmSs,
  generateOfflineLinkToken,
  type WebUserSession,
} from "@/lib/watchlist/session";

interface TelegramConnectCardProps {
  session: WebUserSession;
  onMarkDemoLinked: () => void;
}

export function TelegramConnectCard({
  session,
  onMarkDemoLinked,
}: TelegramConnectCardProps) {
  const { t } = useLocale();
  const config = getPublicConfig();

  const [linkData, setLinkData] = useState<TelegramLinkResponse | null>(null);
  const [secondsLeft, setSecondsLeft] = useState(0);
  const [generating, setGenerating] = useState(false);
  const [copied, setCopied] = useState(false);

  useEffect(() => {
    if (secondsLeft <= 0) return;
    const timer = setInterval(() => {
      setSecondsLeft((prev) => Math.max(0, prev - 1));
    }, 1000);
    return () => clearInterval(timer);
  }, [secondsLeft]);

  async function handleGenerateLink() {
    setGenerating(true);
    setCopied(false);
    try {
      if (session.mode === "jwt" && session.accessToken) {
        const res = await arthalaApi.createTelegramLink(session.accessToken);
        setLinkData(res);
        setSecondsLeft(res.expires_in_seconds);
      } else {
        const token = generateOfflineLinkToken();
        setLinkData({
          bot_username: config.telegramBotUsername,
          token,
          deep_link_url: `https://t.me/${config.telegramBotUsername}?start=${token}`,
          expires_in_seconds: 900,
        });
        setSecondsLeft(900);
      }
    } catch {
      const token = generateOfflineLinkToken();
      setLinkData({
        bot_username: config.telegramBotUsername,
        token,
        deep_link_url: `https://t.me/${config.telegramBotUsername}?start=${token}`,
        expires_in_seconds: 900,
      });
      setSecondsLeft(900);
    } finally {
      setGenerating(false);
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

  const isExpired = linkData !== null && secondsLeft <= 0;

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

        {linkData && (
          <div
            data-testid="telegram-link-result"
            className="rounded-xl border border-sky-500/30 bg-slate-950/80 p-4"
          >
            <div className="flex flex-wrap items-center justify-between gap-2 text-xs">
              <span className="font-mono text-sky-300">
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
                  <Check className="h-3.5 w-3.5 text-emerald-400" aria-hidden="true" />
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

            {session.mode === "local" && !session.telegramConnected && (
              <button
                type="button"
                onClick={onMarkDemoLinked}
                className="mt-2.5 inline-flex w-full cursor-pointer items-center justify-center gap-1.5 rounded-lg border border-emerald-500/30 bg-emerald-500/10 px-3 py-1.5 text-[11px] font-semibold text-emerald-300 transition-colors hover:bg-emerald-500/20"
              >
                <CheckCircle2 className="h-3.5 w-3.5" aria-hidden="true" />
                <span>{t.watchlistPage.telegram.markLinkedDemo}</span>
              </button>
            )}
          </div>
        )}
      </div>
    </section>
  );
}
