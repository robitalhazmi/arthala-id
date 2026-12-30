import { getPublicConfig } from "@/lib/config";
import { normalizeTicker } from "@/lib/format";
import type {
  AuthLoginRequest,
  AuthRegisterRequest,
  AuthTokenResponse,
  AuthUserProfile,
  DeveloperApiKeyCreateRequest,
  DeveloperApiKeyCreateResponse,
  DeveloperApiKeyListResponse,
  DeveloperApiKeyRevokeResponse,
  DeveloperUsageResponse,
  DividendCalendarQueryParams,
  DividendCalendarResponse,
  HealthResponse,
  PortfolioRecommendationsResponse,
  PredictDistressRequest,
  PredictDistressResponse,
  RiskProfile,
  ScreenerQueryParams,
  ScreenerResponse,
  SystemStatusResponse,
  TelegramLinkResponse,
  TickerDetailResponse,
  WatchlistDeleteResponse,
  WatchlistItem,
  WatchlistResponse,
  WatchlistUpsertRequest,
} from "@/lib/api/types";

export class ArthalaApiError extends Error {
  readonly status: number;
  readonly detail: string;
  readonly endpoint: string;

  constructor(message: string, status: number, detail: string, endpoint: string) {
    super(message);
    this.name = "ArthalaApiError";
    this.status = status;
    this.detail = detail;
    this.endpoint = endpoint;
  }
}

export interface ApiClientOptions {
  baseUrl?: string;
  timeoutMs?: number;
  fetchImpl?: typeof fetch;
}

export interface RequestOptions {
  accessToken?: string;
  signal?: AbortSignal;
  cache?: RequestCache;
}

function buildQueryString(params: Record<string, unknown>): string {
  const sp = new URLSearchParams();
  for (const [key, value] of Object.entries(params)) {
    if (value === undefined || value === null || value === "") {
      continue;
    }
    sp.set(key, String(value));
  }
  const encoded = sp.toString();
  return encoded ? `?${encoded}` : "";
}

export class ArthalaApiClient {
  readonly baseUrl: string;
  private readonly timeoutMs: number;
  private readonly fetchImpl: typeof fetch;

  constructor(options?: ApiClientOptions) {
    const rawBase = (options?.baseUrl ?? getPublicConfig().apiBaseUrl).trim();
    this.baseUrl = rawBase.replace(/\/+$/, "");
    this.timeoutMs = options?.timeoutMs ?? 10_000;
    // Wrap globalThis.fetch so browsers never throw `Illegal invocation`
    // when invoking `window.fetch` through an instance property.
    this.fetchImpl =
      options?.fetchImpl ?? ((input, init) => globalThis.fetch(input, init));
  }

  private async request<T>(
    path: string,
    init: RequestInit = {},
    options?: RequestOptions,
  ): Promise<T> {
    const url = `${this.baseUrl}${path}`;
    const controller = new AbortController();
    const timeoutId = setTimeout(() => controller.abort(), this.timeoutMs);

    const externalSignal = options?.signal;
    const onExternalAbort = () => controller.abort();
    if (externalSignal) {
      if (externalSignal.aborted) {
        controller.abort();
      } else {
        externalSignal.addEventListener("abort", onExternalAbort, { once: true });
      }
    }

    const headers = new Headers(init.headers);
    headers.set("Accept", "application/json");
    if (init.body !== undefined && !headers.has("Content-Type")) {
      headers.set("Content-Type", "application/json");
    }
    if (options?.accessToken) {
      headers.set("Authorization", `Bearer ${options.accessToken}`);
    }

    try {
      const fetchFn = this.fetchImpl;
      const response = await fetchFn(url, {
        ...init,
        headers,
        cache: options?.cache ?? "no-store",
        signal: controller.signal,
      });

      const contentType = response.headers.get("content-type") ?? "";
      const isJson = contentType.includes("application/json");

      if (!response.ok) {
        let detail = response.statusText || "Request failed";
        if (isJson) {
          try {
            const payload = (await response.json()) as { detail?: unknown };
            if (typeof payload.detail === "string" && payload.detail.trim()) {
              detail = payload.detail;
            } else if (Array.isArray(payload.detail) && payload.detail.length > 0) {
              const first = payload.detail[0] as { msg?: unknown };
              if (typeof first?.msg === "string" && first.msg.trim()) {
                detail = first.msg;
              }
            }
          } catch {
            // Fall back to HTTP status text.
          }
        }
        throw new ArthalaApiError(
          `Arthala API ${response.status} on ${path}: ${detail}`,
          response.status,
          detail,
          path,
        );
      }

      return (await response.json()) as T;
    } finally {
      clearTimeout(timeoutId);
      externalSignal?.removeEventListener("abort", onExternalAbort);
    }
  }

  async getHealth(options?: RequestOptions): Promise<HealthResponse> {
    return this.request<HealthResponse>("/health", { method: "GET" }, options);
  }

  async getSystemStatus(options?: RequestOptions): Promise<SystemStatusResponse> {
    return this.request<SystemStatusResponse>("/v1/status", { method: "GET" }, options);
  }

  async getScreener(
    params: ScreenerQueryParams = {},
    options?: RequestOptions,
  ): Promise<ScreenerResponse> {
    const query = buildQueryString({ ...params });
    return this.request<ScreenerResponse>(`/v1/screener${query}`, { method: "GET" }, options);
  }

  async getTickerDetail(
    symbol: string,
    params: { price_days?: number; quarters?: number } = {},
    options?: RequestOptions,
  ): Promise<TickerDetailResponse> {
    const ticker = normalizeTicker(symbol);
    const query = buildQueryString({ ...params });
    return this.request<TickerDetailResponse>(
      `/v1/tickers/${encodeURIComponent(ticker)}${query}`,
      { method: "GET" },
      options,
    );
  }

  async predictDistress(
    payload: PredictDistressRequest,
    options?: RequestOptions,
  ): Promise<PredictDistressResponse> {
    return this.request<PredictDistressResponse>(
      "/v1/predict/distress",
      {
        method: "POST",
        body: JSON.stringify(payload),
      },
      options,
    );
  }

  async getDividendCalendar(
    params: DividendCalendarQueryParams = {},
    options?: RequestOptions,
  ): Promise<DividendCalendarResponse> {
    const query = buildQueryString({ ...params });
    return this.request<DividendCalendarResponse>(
      `/v1/dividends/calendar${query}`,
      { method: "GET" },
      options,
    );
  }

  async register(
    payload: AuthRegisterRequest,
    options?: Omit<RequestOptions, "accessToken">,
  ): Promise<AuthTokenResponse> {
    return this.request<AuthTokenResponse>(
      "/v1/auth/register",
      {
        method: "POST",
        body: JSON.stringify(payload),
      },
      options,
    );
  }

  async login(
    payload: AuthLoginRequest,
    options?: Omit<RequestOptions, "accessToken">,
  ): Promise<AuthTokenResponse> {
    return this.request<AuthTokenResponse>(
      "/v1/auth/login",
      {
        method: "POST",
        body: JSON.stringify(payload),
      },
      options,
    );
  }

  async getAuthMe(
    accessToken: string,
    options?: Omit<RequestOptions, "accessToken">,
  ): Promise<AuthUserProfile> {
    return this.request<AuthUserProfile>(
      "/v1/auth/me",
      { method: "GET" },
      { ...options, accessToken },
    );
  }

  async getWatchlist(
    accessToken: string,
    options?: Omit<RequestOptions, "accessToken">,
  ): Promise<WatchlistResponse> {
    return this.request<WatchlistResponse>(
      "/v1/watchlist",
      { method: "GET" },
      { ...options, accessToken },
    );
  }

  async upsertWatchlistItem(
    payload: WatchlistUpsertRequest,
    accessToken: string,
    options?: Omit<RequestOptions, "accessToken">,
  ): Promise<WatchlistItem> {
    return this.request<WatchlistItem>(
      "/v1/watchlist",
      {
        method: "POST",
        body: JSON.stringify({
          ...payload,
          ticker: normalizeTicker(payload.ticker),
        }),
      },
      { ...options, accessToken },
    );
  }

  async deleteWatchlistItem(
    symbol: string,
    accessToken: string,
    options?: Omit<RequestOptions, "accessToken">,
  ): Promise<WatchlistDeleteResponse> {
    const ticker = normalizeTicker(symbol);
    return this.request<WatchlistDeleteResponse>(
      `/v1/watchlist/${encodeURIComponent(ticker)}`,
      { method: "DELETE" },
      { ...options, accessToken },
    );
  }

  async createTelegramLink(
    accessToken: string,
    options?: Omit<RequestOptions, "accessToken">,
  ): Promise<TelegramLinkResponse> {
    return this.request<TelegramLinkResponse>(
      "/v1/watchlist/telegram-link",
      { method: "POST" },
      { ...options, accessToken },
    );
  }

  async getWatchlistRecommendations(
    accessToken: string,
    params: { risk_profile?: RiskProfile; limit?: number } = {},
    options?: Omit<RequestOptions, "accessToken">,
  ): Promise<PortfolioRecommendationsResponse> {
    const query = buildQueryString({ ...params });
    return this.request<PortfolioRecommendationsResponse>(
      `/v1/watchlist/recommendations${query}`,
      { method: "GET" },
      { ...options, accessToken },
    );
  }

  async listDeveloperApiKeys(
    accessToken: string,
    options?: Omit<RequestOptions, "accessToken">,
  ): Promise<DeveloperApiKeyListResponse> {
    return this.request<DeveloperApiKeyListResponse>(
      "/v1/developer/keys",
      { method: "GET" },
      { ...options, accessToken },
    );
  }

  async createDeveloperApiKey(
    payload: DeveloperApiKeyCreateRequest,
    accessToken: string,
    options?: Omit<RequestOptions, "accessToken">,
  ): Promise<DeveloperApiKeyCreateResponse> {
    return this.request<DeveloperApiKeyCreateResponse>(
      "/v1/developer/keys",
      {
        method: "POST",
        body: JSON.stringify(payload),
      },
      { ...options, accessToken },
    );
  }

  async revokeDeveloperApiKey(
    keyId: string,
    accessToken: string,
    options?: Omit<RequestOptions, "accessToken">,
  ): Promise<DeveloperApiKeyRevokeResponse> {
    return this.request<DeveloperApiKeyRevokeResponse>(
      `/v1/developer/keys/${encodeURIComponent(keyId)}`,
      { method: "DELETE" },
      { ...options, accessToken },
    );
  }

  async getDeveloperApiUsage(
    accessToken: string,
    days = 14,
    options?: Omit<RequestOptions, "accessToken">,
  ): Promise<DeveloperUsageResponse> {
    const query = buildQueryString({ days });
    return this.request<DeveloperUsageResponse>(
      `/v1/developer/usage${query}`,
      { method: "GET" },
      { ...options, accessToken },
    );
  }

  async getScreenerRecommendations(
    params: { tickers?: string[]; risk_profile?: RiskProfile; limit?: number } = {},
    options?: RequestOptions,
  ): Promise<PortfolioRecommendationsResponse> {
    const normalizedTickers = (params.tickers ?? [])
      .map((t) => normalizeTicker(t))
      .filter((t) => t.length > 0);
    const query = buildQueryString({
      tickers: normalizedTickers.length > 0 ? normalizedTickers.join(",") : undefined,
      risk_profile: params.risk_profile,
      limit: params.limit,
    });
    return this.request<PortfolioRecommendationsResponse>(
      `/v1/screener/recommendations${query}`,
      { method: "GET" },
      options,
    );
  }
}

export const arthalaApi = new ArthalaApiClient();
