"use client";

import { useEffect, useMemo, useState } from "react";
import {
  Activity,
  AlertTriangle,
  Check,
  Copy,
  KeyRound,
  Lock,
  RefreshCw,
  ShieldCheck,
  Terminal,
  Trash2,
} from "lucide-react";
import { useLocale } from "@/lib/i18n/LocaleProvider";
import {
  ArthalaApiError,
  arthalaApi,
  type DeveloperApiKeyCreateResponse,
  type DeveloperApiKeyListResponse,
  type DeveloperApiScope,
  type DeveloperUsageResponse,
} from "@/lib/api";

interface DeveloperApiPanelProps {
  accessToken: string | null;
}

const ALL_SCOPES: readonly DeveloperApiScope[] = [
  "screener:read",
  "tickers:read",
  "dividends:read",
  "watchlist:read",
  "predict:write",
  "watchlist:write",
];

type LoadState = "idle" | "loading" | "ready" | "error";

export function DeveloperApiPanel({ accessToken }: DeveloperApiPanelProps) {
  const { locale, t } = useLocale();
  const copy = t.watchlistPage.developerApi;

  const [loadState, setLoadState] = useState<LoadState>(
    accessToken ? "loading" : "idle",
  );
  const [refreshNonce, setRefreshNonce] = useState(0);
  const [keysData, setKeysData] = useState<DeveloperApiKeyListResponse | null>(null);
  const [usageData, setUsageData] = useState<DeveloperUsageResponse | null>(null);
  const [errorMessage, setErrorMessage] = useState<string | null>(null);

  const [keyName, setKeyName] = useState("");
  const [selectedScopes, setSelectedScopes] = useState<DeveloperApiScope[]>([
    "screener:read",
    "tickers:read",
  ]);
  const [expiryDays, setExpiryDays] = useState<string>("90");
  const [creating, setCreating] = useState(false);
  const [revokingId, setRevokingId] = useState<string | null>(null);
  const [formError, setFormError] = useState<string | null>(null);
  const [createdSecret, setCreatedSecret] =
    useState<DeveloperApiKeyCreateResponse | null>(null);
  const [copiedTarget, setCopiedTarget] = useState<"key" | "curl" | null>(null);

  useEffect(() => {
    if (!accessToken) {
      return;
    }
    const controller = new AbortController();
    let active = true;

    async function loadDeveloperConsole() {
      try {
        const [keysRes, usageRes] = await Promise.all([
          arthalaApi.listDeveloperApiKeys(accessToken!, { signal: controller.signal }),
          arthalaApi.getDeveloperApiUsage(accessToken!, 14, { signal: controller.signal }),
        ]);
        if (!active || controller.signal.aborted) return;
        setKeysData(keysRes);
        setUsageData(usageRes);
        setErrorMessage(null);
        setLoadState("ready");
      } catch (err) {
        if (!active || controller.signal.aborted) return;
        setLoadState("error");
        setErrorMessage(
          err instanceof Error ? err.message : copy.unavailableBody,
        );
      }
    }

    void loadDeveloperConsole();
    return () => {
      active = false;
      controller.abort();
    };
  }, [accessToken, refreshNonce, copy.unavailableBody]);

  function triggerRefresh() {
    if (!accessToken) return;
    setLoadState("loading");
    setErrorMessage(null);
    setRefreshNonce((n) => n + 1);
  }

  const allowedScopeSet = useMemo(
    () => new Set<DeveloperApiScope>(keysData?.tier.allowed_scopes ?? []),
    [keysData],
  );
  const proOnlyScopeSet = useMemo(
    () =>
      new Set<DeveloperApiScope>(
        keysData?.tier.pro_only_scopes ?? ["predict:write", "watchlist:write"],
      ),
    [keysData],
  );

  const numFmt = useMemo(
    () => new Intl.NumberFormat(locale === "id" ? "id-ID" : "en-US"),
    [locale],
  );

  function toggleScope(scope: DeveloperApiScope) {
    if (keysData && !allowedScopeSet.has(scope)) return;
    setSelectedScopes((prev) =>
      prev.includes(scope) ? prev.filter((s) => s !== scope) : [...prev, scope],
    );
  }

  async function handleCreateKey(event: React.FormEvent) {
    event.preventDefault();
    if (!accessToken || creating) return;
    const trimmed = keyName.trim();
    if (trimmed.length < 2 || selectedScopes.length === 0) return;

    setCreating(true);
    setFormError(null);
    try {
      const expiresIn = expiryDays === "never" ? null : Number(expiryDays);
      const res = await arthalaApi.createDeveloperApiKey(
        {
          name: trimmed,
          scopes: selectedScopes,
          expires_in_days: expiresIn,
        },
        accessToken,
      );
      setCreatedSecret(res);
      setKeyName("");
      triggerRefresh();
    } catch (err) {
      if (err instanceof ArthalaApiError) {
        setFormError(err.message);
      } else {
        setFormError(err instanceof Error ? err.message : copy.unavailableBody);
      }
    } finally {
      setCreating(false);
    }
  }

  async function handleRevoke(keyId: string) {
    if (!accessToken || revokingId) return;
    setRevokingId(keyId);
    setFormError(null);
    try {
      await arthalaApi.revokeDeveloperApiKey(keyId, accessToken);
      if (createdSecret?.key.id === keyId) {
        setCreatedSecret(null);
      }
      triggerRefresh();
    } catch (err) {
      setFormError(err instanceof Error ? err.message : copy.unavailableBody);
    } finally {
      setRevokingId(null);
    }
  }

  async function handleCopy(text: string, target: "key" | "curl") {
    try {
      await navigator.clipboard.writeText(text);
      setCopiedTarget(target);
      window.setTimeout(() => setCopiedTarget(null), 2000);
    } catch {
      // Clipboard API unavailable in restricted contexts; ignore silently.
    }
  }

  const tier = keysData?.tier ?? null;
  const atKeyLimit = tier ? tier.active_key_count >= tier.max_active_keys : false;
  const quotaPct =
    usageData && usageData.daily_quota > 0
      ? Math.min(100, Math.round((usageData.requests_today / usageData.daily_quota) * 100))
      : 0;
  const maxEndpointCalls = useMemo(() => {
    if (!usageData || usageData.by_endpoint.length === 0) return 1;
    return Math.max(1, ...usageData.by_endpoint.map((item) => item.request_count));
  }, [usageData]);

  return (
    <section
      data-testid="developer-api-panel"
      className="rounded-2xl border border-slate-800 bg-[#0c1424] p-5 sm:p-6"
    >
      {/* Header */}
      <div className="flex flex-col gap-3 sm:flex-row sm:items-start sm:justify-between">
        <div className="flex items-start gap-3">
          <div className="flex h-10 w-10 shrink-0 items-center justify-center rounded-xl border border-sky-500/30 bg-sky-500/10 text-sky-400">
            <KeyRound className="h-5 w-5" aria-hidden="true" />
          </div>
          <div className="min-w-0">
            <div className="flex flex-wrap items-center gap-2">
              <span className="text-[11px] font-semibold uppercase tracking-[0.14em] text-sky-400">
                {copy.eyebrow}
              </span>
              {tier && (
                <span
                  className={`inline-flex items-center rounded-full border px-2 py-0.5 text-[11px] font-semibold ${
                    tier.is_pro_active
                      ? "border-emerald-500/40 bg-emerald-500/15 text-emerald-300"
                      : "border-slate-700 bg-slate-900 text-slate-300"
                  }`}
                >
                  {tier.is_pro_active ? copy.proBadge : copy.freeBadge}
                </span>
              )}
            </div>
            <h2 className="mt-1 text-lg font-bold tracking-tight text-slate-100 sm:text-xl">
              {copy.title}
            </h2>
            <p className="mt-1 max-w-3xl text-xs leading-relaxed text-slate-400 sm:text-sm">
              {copy.subtitle}
            </p>
          </div>
        </div>

        {accessToken && (
          <button
            type="button"
            onClick={triggerRefresh}
            disabled={loadState === "loading"}
            className="inline-flex shrink-0 items-center gap-1.5 self-start rounded-lg border border-slate-700 bg-slate-900 px-3 py-1.5 text-xs font-medium text-slate-200 transition hover:border-slate-500 hover:text-white disabled:opacity-50"
          >
            <RefreshCw
              className={`h-3.5 w-3.5 ${loadState === "loading" ? "animate-spin" : ""}`}
              aria-hidden="true"
            />
            <span>{copy.refreshButton}</span>
          </button>
        )}
      </div>

      {/* Signed-out preview */}
      {!accessToken ? (
        <div className="mt-5 rounded-xl border border-slate-800/90 bg-slate-950/60 p-4 sm:p-5">
          <div className="flex items-start gap-2.5">
            <Lock className="mt-0.5 h-4 w-4 shrink-0 text-sky-400" aria-hidden="true" />
            <div className="min-w-0">
              <p className="text-sm font-semibold text-slate-100">{copy.signedOutTitle}</p>
              <p className="mt-1 text-xs leading-relaxed text-slate-400">
                {copy.signedOutBody}
              </p>
            </div>
          </div>
          <div className="mt-4 grid gap-2.5 sm:grid-cols-2">
            <div className="rounded-lg border border-slate-800 bg-slate-900/70 px-3.5 py-2.5 text-xs text-slate-300">
              {copy.freeTierSummary}
            </div>
            <div className="rounded-lg border border-emerald-500/30 bg-emerald-500/10 px-3.5 py-2.5 text-xs text-emerald-200">
              {copy.proTierSummary}
            </div>
          </div>
        </div>
      ) : loadState === "loading" && !keysData ? (
        <div className="mt-5 flex items-center gap-2 rounded-xl border border-slate-800 bg-slate-950/60 p-4 text-xs text-sky-300">
          <RefreshCw className="h-3.5 w-3.5 animate-spin" aria-hidden="true" />
          <span>{copy.loadingBody}</span>
        </div>
      ) : loadState === "error" && !keysData ? (
        <div className="mt-5 rounded-xl border border-rose-500/30 bg-rose-500/10 p-4 text-xs text-rose-200">
          <div className="flex items-center gap-2 font-semibold">
            <AlertTriangle className="h-4 w-4 shrink-0" aria-hidden="true" />
            <span>{copy.unavailableTitle}</span>
          </div>
          <p className="mt-1 text-rose-200/80">{errorMessage ?? copy.unavailableBody}</p>
        </div>
      ) : (
        <div className="mt-5 space-y-5">
          {/* One-time secret reveal banner */}
          {createdSecret && (
            <div
              data-testid="developer-api-secret-banner"
              className="rounded-xl border border-emerald-500/40 bg-emerald-500/10 p-4"
            >
              <div className="flex flex-wrap items-center justify-between gap-2">
                <div className="flex items-center gap-2 text-xs font-semibold text-emerald-300">
                  <ShieldCheck className="h-4 w-4 shrink-0" aria-hidden="true" />
                  <span>{copy.secretBannerTitle}</span>
                </div>
                <button
                  type="button"
                  onClick={() => setCreatedSecret(null)}
                  className="text-xs font-medium text-emerald-200/80 hover:text-white"
                >
                  {copy.secretDismiss}
                </button>
              </div>
              <div className="mt-3 flex flex-col gap-2 sm:flex-row sm:items-center">
                <code
                  data-testid="developer-api-plaintext-key"
                  className="block flex-1 break-all rounded-lg border border-emerald-500/30 bg-slate-950/90 px-3 py-2 font-mono text-xs text-emerald-200"
                >
                  {createdSecret.api_key}
                </code>
                <div className="flex shrink-0 gap-2">
                  <button
                    type="button"
                    onClick={() => void handleCopy(createdSecret.api_key, "key")}
                    className="inline-flex items-center gap-1.5 rounded-lg bg-emerald-500 px-3 py-2 text-xs font-semibold text-slate-950 transition hover:bg-emerald-400"
                  >
                    {copiedTarget === "key" ? (
                      <Check className="h-3.5 w-3.5" aria-hidden="true" />
                    ) : (
                      <Copy className="h-3.5 w-3.5" aria-hidden="true" />
                    )}
                    <span>
                      {copiedTarget === "key" ? copy.secretCopied : copy.secretCopyKey}
                    </span>
                  </button>
                  <button
                    type="button"
                    onClick={() => void handleCopy(createdSecret.curl_example, "curl")}
                    className="inline-flex items-center gap-1.5 rounded-lg border border-emerald-500/40 bg-slate-950/80 px-3 py-2 text-xs font-semibold text-emerald-200 transition hover:border-emerald-400"
                  >
                    <Terminal className="h-3.5 w-3.5" aria-hidden="true" />
                    <span>
                      {copiedTarget === "curl" ? copy.secretCopied : copy.secretCopyCurl}
                    </span>
                  </button>
                </div>
              </div>
              <pre className="mt-2.5 overflow-x-auto rounded-lg border border-slate-800 bg-slate-950/90 px-3 py-2 font-mono text-[11px] text-slate-300">
                {createdSecret.curl_example}
              </pre>
            </div>
          )}

          {/* Usage metering & quota overview */}
          {usageData && tier && (
            <div className="grid gap-4 lg:grid-cols-12">
              <div className="rounded-xl border border-slate-800/90 bg-slate-950/60 p-4 lg:col-span-7">
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <div className="flex items-center gap-2 text-xs font-semibold text-slate-200">
                    <Activity className="h-4 w-4 text-sky-400" aria-hidden="true" />
                    <span>{copy.quotaUsageTitle}</span>
                  </div>
                  <span className="font-mono text-xs text-slate-300">
                    {numFmt.format(usageData.requests_today)} /{" "}
                    {numFmt.format(usageData.daily_quota)}
                  </span>
                </div>
                <div className="mt-2.5 h-2 w-full overflow-hidden rounded-full bg-slate-800">
                  <div
                    className={`h-full rounded-full transition-all ${
                      quotaPct >= 90
                        ? "bg-rose-400"
                        : quotaPct >= 70
                          ? "bg-amber-400"
                          : "bg-emerald-400"
                    }`}
                    style={{ width: `${Math.max(quotaPct, usageData.requests_today > 0 ? 4 : 0)}%` }}
                  />
                </div>
                <p className="mt-1.5 text-[11px] text-slate-400">
                  {copy.quotaRemaining.replace(
                    "{remaining}",
                    numFmt.format(usageData.daily_remaining),
                  )}
                </p>

                <div className="mt-4 grid grid-cols-2 gap-2.5 sm:grid-cols-4">
                  <div className="rounded-lg border border-slate-800 bg-slate-900/60 p-2.5">
                    <div className="text-[11px] text-slate-400">{copy.rateLimitLabel}</div>
                    <div className="mt-0.5 font-mono text-sm font-bold text-slate-100">
                      {usageData.rate_limit_per_min}/m
                    </div>
                  </div>
                  <div className="rounded-lg border border-slate-800 bg-slate-900/60 p-2.5">
                    <div className="text-[11px] text-slate-400">{copy.activeKeysLabel}</div>
                    <div className="mt-0.5 font-mono text-sm font-bold text-slate-100">
                      {tier.active_key_count}/{tier.max_active_keys}
                    </div>
                  </div>
                  <div className="rounded-lg border border-slate-800 bg-slate-900/60 p-2.5">
                    <div className="text-[11px] text-slate-400">
                      {copy.windowRequestsLabel}
                    </div>
                    <div className="mt-0.5 font-mono text-sm font-bold text-emerald-300">
                      {numFmt.format(usageData.total_requests_window)}
                    </div>
                  </div>
                  <div className="rounded-lg border border-slate-800 bg-slate-900/60 p-2.5">
                    <div className="text-[11px] text-slate-400">{copy.avgLatencyLabel}</div>
                    <div className="mt-0.5 font-mono text-sm font-bold text-sky-300">
                      {usageData.avg_latency_ms.toFixed(1)} ms
                    </div>
                  </div>
                </div>
              </div>

              {/* Endpoint breakdown */}
              <div className="rounded-xl border border-slate-800/90 bg-slate-950/60 p-4 lg:col-span-5">
                <div className="flex items-center justify-between gap-2 text-xs font-semibold text-slate-200">
                  <span>{copy.endpointBreakdownTitle}</span>
                  <span className="font-mono text-[11px] text-slate-400">
                    429: {usageData.total_rate_limited_window} · err:{" "}
                    {usageData.total_errors_window}
                  </span>
                </div>
                {usageData.by_endpoint.length === 0 ? (
                  <p className="mt-3 text-xs leading-relaxed text-slate-400">
                    {copy.endpointEmpty}
                  </p>
                ) : (
                  <div className="mt-3 space-y-2.5">
                    {usageData.by_endpoint.map((ep) => {
                      const pct = Math.max(
                        8,
                        Math.round((ep.request_count / maxEndpointCalls) * 100),
                      );
                      return (
                        <div key={ep.endpoint_group}>
                          <div className="flex items-center justify-between text-xs">
                            <span className="font-mono text-slate-200">
                              /v1/{ep.endpoint_group}
                            </span>
                            <span className="font-mono text-[11px] text-slate-400">
                              {numFmt.format(ep.request_count)} ({ep.avg_latency_ms.toFixed(0)} ms)
                            </span>
                          </div>
                          <div className="mt-1 h-1.5 w-full overflow-hidden rounded-full bg-slate-800">
                            <div
                              className="h-full rounded-full bg-sky-400"
                              style={{ width: `${pct}%` }}
                            />
                          </div>
                        </div>
                      );
                    })}
                  </div>
                )}
              </div>
            </div>
          )}

          {/* Create Key Form + Keys Ledger */}
          <div className="grid gap-4 lg:grid-cols-12">
            <form
              onSubmit={(e) => void handleCreateKey(e)}
              className="rounded-xl border border-slate-800/90 bg-slate-950/60 p-4 lg:col-span-5"
            >
              <h3 className="text-sm font-semibold text-slate-100">{copy.createFormTitle}</h3>

              <div className="mt-3 space-y-3">
                <div>
                  <label
                    htmlFor="dev-api-key-name"
                    className="block text-xs font-medium text-slate-300"
                  >
                    {copy.keyNameLabel}
                  </label>
                  <input
                    id="dev-api-key-name"
                    type="text"
                    value={keyName}
                    onChange={(e) => setKeyName(e.target.value)}
                    placeholder={copy.keyNamePlaceholder}
                    minLength={2}
                    maxLength={80}
                    required
                    disabled={atKeyLimit || creating}
                    className="mt-1 w-full rounded-lg border border-slate-700 bg-slate-900 px-3 py-2 text-xs text-slate-100 placeholder:text-slate-500 focus:border-sky-400 focus:outline-none disabled:opacity-50"
                  />
                </div>

                <div>
                  <label
                    htmlFor="dev-api-key-expiry"
                    className="block text-xs font-medium text-slate-300"
                  >
                    {copy.expiryLabel}
                  </label>
                  <select
                    id="dev-api-key-expiry"
                    value={expiryDays}
                    onChange={(e) => setExpiryDays(e.target.value)}
                    disabled={atKeyLimit || creating}
                    className="mt-1 w-full rounded-lg border border-slate-700 bg-slate-900 px-3 py-2 text-xs text-slate-100 focus:border-sky-400 focus:outline-none disabled:opacity-50"
                  >
                    <option value="30">{copy.expiry30}</option>
                    <option value="90">{copy.expiry90}</option>
                    <option value="365">{copy.expiry365}</option>
                    <option value="never">{copy.expiryNever}</option>
                  </select>
                </div>

                <div>
                  <span className="block text-xs font-medium text-slate-300">
                    {copy.scopesLabel}
                  </span>
                  <div className="mt-1.5 grid grid-cols-1 gap-1.5 sm:grid-cols-2">
                    {ALL_SCOPES.map((scope) => {
                      const isAllowed = !keysData || allowedScopeSet.has(scope);
                      const isProOnly = proOnlyScopeSet.has(scope);
                      const checked = selectedScopes.includes(scope);
                      return (
                        <label
                          key={scope}
                          className={`flex items-start gap-2 rounded-lg border px-2.5 py-2 text-xs transition ${
                            isAllowed
                              ? checked
                                ? "cursor-pointer border-sky-500/50 bg-sky-500/10 text-slate-100"
                                : "cursor-pointer border-slate-800 bg-slate-900/60 text-slate-300 hover:border-slate-700"
                              : "cursor-not-allowed border-slate-800/70 bg-slate-950/60 text-slate-500 opacity-65"
                          }`}
                        >
                          <input
                            type="checkbox"
                            checked={checked}
                            disabled={!isAllowed || atKeyLimit || creating}
                            onChange={() => toggleScope(scope)}
                            className="mt-0.5 accent-sky-400"
                          />
                          <span className="min-w-0 leading-tight">
                            <span className="flex items-center gap-1.5 font-mono text-[11px] font-semibold">
                              <span>{scope}</span>
                              {isProOnly && (
                                <span className="rounded bg-amber-500/20 px-1 py-0.5 text-[9px] font-bold text-amber-300">
                                  {copy.proScopeTag}
                                </span>
                              )}
                            </span>
                            <span className="mt-0.5 block text-[11px] text-slate-400">
                              {copy.scopes[scope]}
                            </span>
                          </span>
                        </label>
                      );
                    })}
                  </div>
                </div>

                {atKeyLimit && tier && (
                  <p className="rounded-lg border border-amber-500/30 bg-amber-500/10 px-3 py-2 text-[11px] text-amber-200">
                    {copy.keyLimitReached
                      .replace("{active}", String(tier.active_key_count))
                      .replace("{max}", String(tier.max_active_keys))}
                  </p>
                )}

                {formError && (
                  <p className="rounded-lg border border-rose-500/30 bg-rose-500/10 px-3 py-2 text-[11px] text-rose-200">
                    {formError}
                  </p>
                )}

                <button
                  type="submit"
                  disabled={
                    atKeyLimit ||
                    creating ||
                    keyName.trim().length < 2 ||
                    selectedScopes.length === 0
                  }
                  className="inline-flex w-full items-center justify-center gap-2 rounded-lg bg-sky-500 px-4 py-2 text-xs font-semibold text-slate-950 transition hover:bg-sky-400 disabled:cursor-not-allowed disabled:opacity-50"
                >
                  <KeyRound className="h-3.5 w-3.5" aria-hidden="true" />
                  <span>{creating ? copy.generatingCta : copy.generateCta}</span>
                </button>
              </div>
            </form>

            {/* Issued Keys Ledger */}
            <div className="rounded-xl border border-slate-800/90 bg-slate-950/60 p-4 lg:col-span-7">
              <h3 className="text-sm font-semibold text-slate-100">{copy.keysLedgerTitle}</h3>

              {!keysData || keysData.keys.length === 0 ? (
                <p className="mt-3 text-xs leading-relaxed text-slate-400">{copy.keysEmpty}</p>
              ) : (
                <div className="mt-3 space-y-2.5">
                  {keysData.keys.map((item) => (
                    <div
                      key={item.id}
                      data-testid={`developer-api-key-row-${item.key_prefix}`}
                      className="rounded-xl border border-slate-800 bg-slate-900/70 p-3.5"
                    >
                      <div className="flex flex-wrap items-start justify-between gap-2">
                        <div className="min-w-0">
                          <div className="flex flex-wrap items-center gap-2">
                            <span className="text-sm font-semibold text-slate-100">
                              {item.name}
                            </span>
                            <span
                              className={`rounded-full border px-2 py-0.5 text-[10px] font-semibold ${
                                item.is_active
                                  ? "border-emerald-500/40 bg-emerald-500/10 text-emerald-300"
                                  : "border-slate-700 bg-slate-800 text-slate-400"
                              }`}
                            >
                              {item.is_active ? copy.statusActive : copy.statusRevoked}
                            </span>
                          </div>
                          <div className="mt-1 flex flex-wrap items-center gap-2 font-mono text-[11px] text-slate-400">
                            <span className="rounded bg-slate-950 px-1.5 py-0.5 text-sky-300">
                              {item.key_prefix}…
                            </span>
                            <span>{item.rate_limit_per_min} req/m</span>
                            <span>·</span>
                            <span>
                              {copy.todayCalls.replace(
                                "{count}",
                                numFmt.format(item.requests_today),
                              )}
                            </span>
                            <span>·</span>
                            <span>
                              {copy.totalCalls.replace(
                                "{count}",
                                numFmt.format(item.total_requests),
                              )}
                            </span>
                          </div>
                        </div>

                        {item.is_active && (
                          <button
                            type="button"
                            onClick={() => void handleRevoke(item.id)}
                            disabled={revokingId === item.id}
                            className="inline-flex shrink-0 items-center gap-1 rounded-lg border border-rose-500/30 bg-rose-500/10 px-2.5 py-1.5 text-xs font-medium text-rose-300 transition hover:bg-rose-500/20 disabled:opacity-50"
                          >
                            <Trash2 className="h-3.5 w-3.5" aria-hidden="true" />
                            <span>
                              {revokingId === item.id
                                ? copy.revokingButton
                                : copy.revokeButton}
                            </span>
                          </button>
                        )}
                      </div>

                      <div className="mt-2.5 flex flex-wrap gap-1.5">
                        {item.scopes.map((scope) => (
                          <span
                            key={scope}
                            className="rounded-md border border-slate-700/80 bg-slate-950/80 px-2 py-0.5 font-mono text-[10px] text-slate-300"
                          >
                            {scope}
                          </span>
                        ))}
                      </div>
                    </div>
                  ))}
                </div>
              )}
            </div>
          </div>
        </div>
      )}
    </section>
  );
}
