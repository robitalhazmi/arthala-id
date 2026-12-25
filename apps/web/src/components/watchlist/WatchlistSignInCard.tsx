"use client";

import { useState, type FormEvent } from "react";
import { KeyRound, Lock, LogIn, ShieldCheck, UserPlus } from "lucide-react";

import { arthalaApi, ArthalaApiError } from "@/lib/api";
import { useLocale } from "@/lib/i18n/LocaleProvider";
import {
  createSessionFromAuthResponse,
  createSessionFromProfile,
  type WebUserSession,
} from "@/lib/watchlist/session";

interface WatchlistSignInCardProps {
  onSignIn: (session: WebUserSession) => void;
}

type AuthTabMode = "login" | "register" | "jwt";

export function WatchlistSignInCard({ onSignIn }: WatchlistSignInCardProps) {
  const { locale, t } = useLocale();
  const [mode, setMode] = useState<AuthTabMode>("login");
  const [email, setEmail] = useState("");
  const [fullName, setFullName] = useState("");
  const [password, setPassword] = useState("");
  const [jwtToken, setJwtToken] = useState("");
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string | null>(null);

  function switchMode(next: AuthTabMode) {
    setError(null);
    setMode(next);
  }

  async function handleSubmit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    setError(null);

    if (mode === "jwt") {
      const cleanedToken = jwtToken.trim();
      if (!cleanedToken) {
        setError(t.watchlistPage.auth.invalidJwt);
        return;
      }
      setSubmitting(true);
      try {
        const profile = await arthalaApi.getAuthMe(cleanedToken);
        onSignIn(createSessionFromProfile(profile, cleanedToken));
      } catch (err) {
        if (err instanceof ArthalaApiError) {
          setError(err.detail || t.watchlistPage.auth.authFailedFallback);
        } else {
          setError(t.watchlistPage.auth.apiUnreachableNotice);
        }
      } finally {
        setSubmitting(false);
      }
      return;
    }

    const cleanedEmail = email.trim().toLowerCase();
    if (!cleanedEmail || !cleanedEmail.includes("@")) {
      setError(t.watchlistPage.auth.invalidEmail);
      return;
    }

    if (mode === "register" && password.length < 8) {
      setError(t.watchlistPage.auth.invalidPassword);
      return;
    }
    if (mode === "login" && password.length === 0) {
      setError(t.watchlistPage.auth.invalidPasswordLogin);
      return;
    }

    setSubmitting(true);
    try {
      const res =
        mode === "register"
          ? await arthalaApi.register({
              email: cleanedEmail,
              password,
              full_name: fullName.trim() || null,
              preferred_lang: locale,
            })
          : await arthalaApi.login({
              email: cleanedEmail,
              password,
            });
      onSignIn(createSessionFromAuthResponse(res));
    } catch (err) {
      if (err instanceof ArthalaApiError) {
        setError(err.detail || t.watchlistPage.auth.authFailedFallback);
      } else {
        setError(t.watchlistPage.auth.apiUnreachableNotice);
      }
    } finally {
      setSubmitting(false);
    }
  }

  const submitLabel =
    mode === "register"
      ? submitting
        ? t.watchlistPage.auth.creatingAccount
        : t.watchlistPage.auth.registerButton
      : mode === "jwt"
        ? submitting
          ? t.watchlistPage.auth.verifyingToken
          : t.watchlistPage.auth.jwtSignInButton
        : submitting
          ? t.watchlistPage.auth.signingIn
          : t.watchlistPage.auth.signInButton;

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

        <div className="inline-flex flex-wrap rounded-xl border border-slate-800 bg-slate-950/80 p-1 text-xs">
          <button
            type="button"
            onClick={() => switchMode("login")}
            data-testid="signin-tab-login"
            className={`cursor-pointer rounded-lg px-3 py-1.5 font-semibold transition-colors ${
              mode === "login"
                ? "bg-emerald-500 text-slate-950"
                : "text-slate-300 hover:text-white"
            }`}
          >
            {t.watchlistPage.auth.tabSignIn}
          </button>
          <button
            type="button"
            onClick={() => switchMode("register")}
            data-testid="signin-tab-register"
            className={`cursor-pointer rounded-lg px-3 py-1.5 font-semibold transition-colors ${
              mode === "register"
                ? "bg-emerald-500 text-slate-950"
                : "text-slate-300 hover:text-white"
            }`}
          >
            {t.watchlistPage.auth.tabRegister}
          </button>
          <button
            type="button"
            onClick={() => switchMode("jwt")}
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

      <form
        onSubmit={(event) => void handleSubmit(event)}
        className="mt-5 grid gap-4 sm:grid-cols-2 lg:grid-cols-12"
      >
        {mode === "jwt" ? (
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
        ) : (
          <>
            <div className={mode === "register" ? "lg:col-span-3" : "lg:col-span-5"}>
              <label
                htmlFor="signin-email"
                className="block text-xs font-semibold text-slate-300"
              >
                {t.watchlistPage.auth.emailLabel}
              </label>
              <input
                id="signin-email"
                type="email"
                autoComplete="email"
                required
                value={email}
                onChange={(e) => setEmail(e.target.value)}
                placeholder={t.watchlistPage.auth.emailPlaceholder}
                className="mt-1.5 h-10 w-full rounded-xl border border-slate-700/80 bg-slate-950/80 px-3 text-sm text-white placeholder-slate-500 focus:border-emerald-400 focus:outline-none"
              />
            </div>

            {mode === "register" && (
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
                  autoComplete="name"
                  value={fullName}
                  onChange={(e) => setFullName(e.target.value)}
                  placeholder={t.watchlistPage.auth.namePlaceholder}
                  className="mt-1.5 h-10 w-full rounded-xl border border-slate-700/80 bg-slate-950/80 px-3 text-sm text-white placeholder-slate-500 focus:border-emerald-400 focus:outline-none"
                />
              </div>
            )}

            <div className={mode === "register" ? "lg:col-span-3" : "lg:col-span-4"}>
              <label
                htmlFor="signin-password"
                className="flex items-center gap-1.5 text-xs font-semibold text-slate-300"
              >
                <Lock className="h-3.5 w-3.5 text-emerald-400" aria-hidden="true" />
                <span>{t.watchlistPage.auth.passwordLabel}</span>
              </label>
              <input
                id="signin-password"
                type="password"
                autoComplete={mode === "register" ? "new-password" : "current-password"}
                required
                minLength={mode === "register" ? 8 : 1}
                value={password}
                onChange={(e) => setPassword(e.target.value)}
                placeholder={t.watchlistPage.auth.passwordPlaceholder}
                className="mt-1.5 h-10 w-full rounded-xl border border-slate-700/80 bg-slate-950/80 px-3 text-sm text-white placeholder-slate-500 focus:border-emerald-400 focus:outline-none"
              />
            </div>
          </>
        )}

        <div className="flex items-end sm:col-span-2 lg:col-span-3">
          <button
            type="submit"
            disabled={submitting}
            data-testid="watchlist-signin-submit"
            className="inline-flex h-10 w-full cursor-pointer items-center justify-center gap-2 rounded-xl bg-emerald-500 px-4 text-sm font-bold text-slate-950 transition-colors hover:bg-emerald-400 disabled:opacity-60"
          >
            {mode === "register" ? (
              <UserPlus className="h-4 w-4" aria-hidden="true" />
            ) : (
              <LogIn className="h-4 w-4" aria-hidden="true" />
            )}
            <span>{submitLabel}</span>
          </button>
        </div>

        {mode === "register" && (
          <p className="text-[11px] text-slate-400 sm:col-span-2 lg:col-span-12">
            {t.watchlistPage.auth.passwordHint}
          </p>
        )}

        {error && (
          <p
            role="alert"
            data-testid="watchlist-signin-error"
            className="text-xs font-medium text-rose-400 sm:col-span-2 lg:col-span-12"
          >
            {error}
          </p>
        )}
      </form>
    </section>
  );
}
