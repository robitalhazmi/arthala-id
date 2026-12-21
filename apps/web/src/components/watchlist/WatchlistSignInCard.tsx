"use client";

import { useState, type FormEvent } from "react";
import { KeyRound, LogIn, ShieldCheck } from "lucide-react";

import type { PlanTier } from "@/lib/api/types";
import { useLocale } from "@/lib/i18n/LocaleProvider";
import type { WebUserSession } from "@/lib/watchlist/session";

interface WatchlistSignInCardProps {
  onSignIn: (session: WebUserSession) => void;
}

export function WatchlistSignInCard({ onSignIn }: WatchlistSignInCardProps) {
  const { t } = useLocale();
  const [mode, setMode] = useState<"local" | "jwt">("local");
  const [email, setEmail] = useState("");
  const [fullName, setFullName] = useState("");
  const [planTier, setPlanTier] = useState<PlanTier>("FREE");
  const [jwtToken, setJwtToken] = useState("");
  const [error, setError] = useState<string | null>(null);

  function handleSubmit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    setError(null);

    if (mode === "jwt") {
      const cleanedToken = jwtToken.trim();
      if (!cleanedToken) {
        setError(t.watchlistPage.auth.invalidJwt);
        return;
      }
      onSignIn({
        mode: "jwt",
        email: email.trim() || "api-user@arthala.id",
        fullName: fullName.trim() || "Arthala API User",
        planTier: "FREE",
        accessToken: cleanedToken,
        telegramConnected: false,
        proExpiresAt: null,
      });
      return;
    }

    const cleanedEmail = email.trim();
    if (!cleanedEmail || !cleanedEmail.includes("@")) {
      setError(t.watchlistPage.auth.invalidEmail);
      return;
    }

    const expiry =
      planTier === "PRO"
        ? new Date(Date.now() + 30 * 86_400_000).toISOString()
        : null;

    onSignIn({
      mode: "local",
      email: cleanedEmail,
      fullName: fullName.trim() || cleanedEmail.split("@")[0] || cleanedEmail,
      planTier,
      telegramConnected: false,
      proExpiresAt: expiry,
    });
  }

  return (
    <section
      data-testid="watchlist-signin-card"
      className="rounded-2xl border border-slate-800 bg-[#0c1424] p-6 shadow-lg"
    >
      <div className="flex flex-wrap items-start justify-between gap-4">
        <div className="flex items-start gap-3">
          <span className="flex h-10 w-10 shrink-0 items-center justify-center rounded-xl border border-emerald-500/30 bg-emerald-500/12 text-emerald-400">
            <ShieldCheck className="h-5 w-5" aria-hidden="true" />
          </span>
          <div>
            <h2 className="text-lg font-bold text-white">
              {t.watchlistPage.auth.signedOutTitle}
            </h2>
            <p className="mt-1 max-w-2xl text-xs leading-relaxed text-slate-400">
              {t.watchlistPage.auth.signedOutBody}
            </p>
          </div>
        </div>

        <div className="inline-flex rounded-xl border border-slate-800 bg-slate-950/80 p-1 text-xs">
          <button
            type="button"
            onClick={() => {
              setError(null);
              setMode("local");
            }}
            data-testid="signin-tab-local"
            className={`cursor-pointer rounded-lg px-3 py-1.5 font-semibold transition-colors ${
              mode === "local"
                ? "bg-emerald-500 text-slate-950"
                : "text-slate-300 hover:text-white"
            }`}
          >
            {t.watchlistPage.auth.tabLocal}
          </button>
          <button
            type="button"
            onClick={() => {
              setError(null);
              setMode("jwt");
            }}
            data-testid="signin-tab-jwt"
            className={`cursor-pointer rounded-lg px-3 py-1.5 font-semibold transition-colors ${
              mode === "jwt"
                ? "bg-sky-500 text-slate-950"
                : "text-slate-300 hover:text-white"
            }`}
          >
            {t.watchlistPage.auth.tabJwt}
          </button>
        </div>
      </div>

      <form onSubmit={handleSubmit} className="mt-5 grid gap-4 sm:grid-cols-2 lg:grid-cols-12">
        {mode === "local" ? (
          <>
            <div className="lg:col-span-4">
              <label
                htmlFor="signin-email"
                className="block text-xs font-semibold text-slate-300"
              >
                {t.watchlistPage.auth.emailLabel}
              </label>
              <input
                id="signin-email"
                type="email"
                required
                value={email}
                onChange={(e) => setEmail(e.target.value)}
                placeholder={t.watchlistPage.auth.emailPlaceholder}
                className="mt-1.5 h-10 w-full rounded-xl border border-slate-700/80 bg-slate-950/80 px-3 text-sm text-white placeholder-slate-500 focus:border-emerald-400 focus:outline-none"
              />
            </div>

            <div className="lg:col-span-3">
              <label
                htmlFor="signin-name"
                className="block text-xs font-semibold text-slate-300"
              >
                {t.watchlistPage.auth.nameLabel}
              </label>
              <input
                id="signin-name"
                type="text"
                value={fullName}
                onChange={(e) => setFullName(e.target.value)}
                placeholder={t.watchlistPage.auth.namePlaceholder}
                className="mt-1.5 h-10 w-full rounded-xl border border-slate-700/80 bg-slate-950/80 px-3 text-sm text-white placeholder-slate-500 focus:border-emerald-400 focus:outline-none"
              />
            </div>

            <div className="lg:col-span-2">
              <span className="block text-xs font-semibold text-slate-300">
                {t.watchlistPage.auth.planPreviewLabel}
              </span>
              <div className="mt-1.5 grid grid-cols-2 gap-1.5">
                {(["FREE", "PRO"] as const).map((tier) => (
                  <button
                    key={tier}
                    type="button"
                    onClick={() => setPlanTier(tier)}
                    aria-pressed={planTier === tier}
                    data-testid={`signin-plan-${tier}`}
                    className={`h-10 cursor-pointer rounded-xl border font-mono text-xs font-bold transition-colors ${
                      planTier === tier
                        ? tier === "PRO"
                          ? "border-emerald-500/60 bg-emerald-500/20 text-emerald-300"
                          : "border-sky-500/60 bg-sky-500/20 text-sky-200"
                        : "border-slate-700 bg-slate-950 text-slate-400 hover:text-white"
                    }`}
                  >
                    {tier}
                  </button>
                ))}
              </div>
            </div>
          </>
        ) : (
          <div className="sm:col-span-2 lg:col-span-9">
            <label
              htmlFor="signin-jwt"
              className="flex items-center gap-1.5 text-xs font-semibold text-slate-300"
            >
              <KeyRound className="h-3.5 w-3.5 text-sky-400" aria-hidden="true" />
              <span>{t.watchlistPage.auth.jwtLabel}</span>
            </label>
            <input
              id="signin-jwt"
              type="password"
              value={jwtToken}
              onChange={(e) => setJwtToken(e.target.value)}
              placeholder={t.watchlistPage.auth.jwtPlaceholder}
              className="mt-1.5 h-10 w-full rounded-xl border border-slate-700/80 bg-slate-950/80 px-3 font-mono text-xs text-white placeholder-slate-500 focus:border-sky-400 focus:outline-none"
            />
          </div>
        )}

        <div className="flex items-end sm:col-span-2 lg:col-span-3">
          <button
            type="submit"
            data-testid="watchlist-signin-submit"
            className="inline-flex h-10 w-full cursor-pointer items-center justify-center gap-2 rounded-xl bg-emerald-500 px-4 text-sm font-bold text-slate-950 transition-colors hover:bg-emerald-400"
          >
            <LogIn className="h-4 w-4" aria-hidden="true" />
            <span>{t.watchlistPage.auth.signInButton}</span>
          </button>
        </div>

        {error && (
          <p className="text-xs font-medium text-rose-400 sm:col-span-2 lg:col-span-12">
            {error}
          </p>
        )}
      </form>
    </section>
  );
}
