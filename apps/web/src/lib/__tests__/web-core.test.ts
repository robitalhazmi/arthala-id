import { describe, expect, it, vi } from "vitest";

import { ArthalaApiClient, ArthalaApiError } from "@/lib/api/client";
import { getPublicConfig } from "@/lib/config";
import {
  formatIdr,
  formatIdrCompact,
  formatMultiple,
  formatPercent,
  normalizeTicker,
} from "@/lib/format";
import { DEFAULT_LOCALE, isSupportedLocale, MESSAGES } from "@/lib/i18n";

function collectLeafKeys(obj: unknown, prefix = ""): string[] {
  if (typeof obj !== "object" || obj === null || Array.isArray(obj)) {
    return [prefix];
  }
  const keys: string[] = [];
  for (const [key, value] of Object.entries(obj)) {
    const nextPrefix = prefix ? `${prefix}.${key}` : key;
    keys.push(...collectLeafKeys(value, nextPrefix));
  }
  return keys.sort();
}

describe("i18n bilingual message catalogs", () => {
  it("defaults to English and keeps EN and ID keys strictly 1:1", () => {
    expect(DEFAULT_LOCALE).toBe("en");
    expect(isSupportedLocale("en")).toBe(true);
    expect(isSupportedLocale("id")).toBe(true);
    expect(isSupportedLocale("fr")).toBe(false);

    const enKeys = collectLeafKeys(MESSAGES.en);
    const idKeys = collectLeafKeys(MESSAGES.id);
    expect(idKeys).toEqual(enKeys);

    expect(MESSAGES.en.brand.name).toBe("Arthala ID");
    expect(MESSAGES.id.brand.name).toBe("Arthala ID");
    expect(MESSAGES.en.brand.attribution).toContain("Robit Al Hazmi");
    expect(MESSAGES.id.brand.attribution).toContain("Robit Al Hazmi");
  });
});

describe("bilingual IDX financial formatters", () => {
  it("normalizes ticker codes and strips .JK suffix", () => {
    expect(normalizeTicker(" bbca.jk ")).toBe("BBCA");
    expect(normalizeTicker("tlkm")).toBe("TLKM");
  });

  it("formats IDR, compact trillions/billions, percentages, and multiples", () => {
    expect(formatIdr(10250, "en")).toBe("Rp10,250");
    expect(formatIdr(10250, "id")).toBe("Rp10.250");
    expect(formatIdr(null, "en")).toBe("—");

    expect(formatIdrCompact(1_260_000_000_000_000, "en")).toBe("Rp1,260.0T");
    expect(formatIdrCompact(15_500_000_000, "en")).toBe("Rp15.5B");
    expect(formatIdrCompact(15_500_000_000, "id")).toBe("Rp15,5M");

    expect(formatPercent(2.95, "en", { signed: true })).toBe("+2.95%");
    expect(formatPercent(-1.4, "en", { signed: true })).toBe("-1.40%");
    expect(formatMultiple(12.345, "en")).toBe("12.35x");
  });
});

describe("ArthalaApiClient", () => {
  it("serializes screener query parameters cleanly and omits undefined values", async () => {
    const fetchMock = vi.fn<typeof fetch>().mockResolvedValue(
      new Response(
        JSON.stringify({
          items: [],
          total: 0,
          page: 1,
          page_size: 25,
          total_pages: 0,
          sectors: ["Financials"],
          as_of_date: "2026-11-28",
          model_version: "arthala-distress-lgbm-v3",
        }),
        { status: 200, headers: { "content-type": "application/json" } },
      ),
    );

    const client = new ArthalaApiClient({
      baseUrl: "https://api.arthala.id///",
      fetchImpl: fetchMock,
    });
    const res = await client.getScreener({
      sector: "Financials",
      risk_tier: "SAFE",
      max_per: 20,
      sort_by: "dividend_yield_pct",
      sort_dir: "desc",
      page: 1,
      page_size: 25,
    });

    expect(res.sectors).toEqual(["Financials"]);
    expect(fetchMock).toHaveBeenCalledTimes(1);
    const [calledUrl] = fetchMock.mock.calls[0] ?? [];
    expect(String(calledUrl)).toBe(
      "https://api.arthala.id/v1/screener?sector=Financials&risk_tier=SAFE&max_per=20&sort_by=dividend_yield_pct&sort_dir=desc&page=1&page_size=25",
    );
  });

  it("normalizes ticker paths and forwards Bearer tokens on authenticated watchlist calls", async () => {
    const fetchMock = vi.fn<typeof fetch>().mockResolvedValue(
      new Response(
        JSON.stringify({
          bot_username: "ArthalaIDBot",
          token: "tok-demo-123",
          deep_link_url: "https://t.me/ArthalaIDBot?start=tok-demo-123",
          expires_in_seconds: 900,
        }),
        { status: 200, headers: { "content-type": "application/json" } },
      ),
    );

    const client = new ArthalaApiClient({
      baseUrl: "http://localhost:8000",
      fetchImpl: fetchMock,
    });
    const link = await client.createTelegramLink("sample-jwt-token");
    expect(link.bot_username).toBe("ArthalaIDBot");

    const [, init] = fetchMock.mock.calls[0] ?? [];
    const headers = new Headers(init?.headers);
    expect(headers.get("Authorization")).toBe("Bearer sample-jwt-token");
  });

  it("throws typed ArthalaApiError with FastAPI detail message on HTTP errors", async () => {
    const fetchMock = vi.fn<typeof fetch>().mockResolvedValue(
      new Response(JSON.stringify({ detail: "Ticker 'ZZZZ' not found" }), {
        status: 404,
        statusText: "Not Found",
        headers: { "content-type": "application/json" },
      }),
    );

    const client = new ArthalaApiClient({
      baseUrl: "http://localhost:8000",
      fetchImpl: fetchMock,
    });

    await expect(client.getTickerDetail("zzzz.jk")).rejects.toMatchObject({
      name: "ArthalaApiError",
      status: 404,
      detail: "Ticker 'ZZZZ' not found",
      endpoint: "/v1/tickers/ZZZZ",
    } satisfies Partial<ArthalaApiError>);
  });

  it("posts register/login payloads, queries /v1/auth/me, and unpacks 422 array errors", async () => {
    const fetchMock = vi
      .fn<typeof fetch>()
      .mockResolvedValueOnce(
        new Response(
          JSON.stringify({
            access_token: "jwt-reg-123",
            token_type: "bearer",
            expires_in_seconds: 604800,
            user: {
              id: "uid-1",
              email: "investor@arthala.id",
              full_name: "Robit",
              preferred_lang: "en",
              plan_tier: "FREE",
              is_pro_active: false,
              pro_expires_at: null,
              telegram_connected: false,
            },
          }),
          { status: 201, headers: { "content-type": "application/json" } },
        ),
      )
      .mockResolvedValueOnce(
        new Response(
          JSON.stringify({
            id: "uid-1",
            email: "investor@arthala.id",
            full_name: "Robit",
            preferred_lang: "en",
            plan_tier: "FREE",
            is_pro_active: false,
            pro_expires_at: null,
            telegram_connected: true,
          }),
          { status: 200, headers: { "content-type": "application/json" } },
        ),
      )
      .mockResolvedValueOnce(
        new Response(
          JSON.stringify({
            detail: [{ msg: "String should have at least 8 characters" }],
          }),
          { status: 422, statusText: "Unprocessable Entity", headers: { "content-type": "application/json" } },
        ),
      );

    const client = new ArthalaApiClient({
      baseUrl: "http://localhost:8000",
      fetchImpl: fetchMock,
    });

    const reg = await client.register({
      email: "investor@arthala.id",
      password: "strongpassword",
      full_name: "Robit",
      preferred_lang: "en",
    });
    expect(reg.access_token).toBe("jwt-reg-123");

    const me = await client.getAuthMe("jwt-reg-123");
    expect(me.telegram_connected).toBe(true);

    await expect(
      client.login({ email: "investor@arthala.id", password: "bad" }),
    ).rejects.toMatchObject({
      name: "ArthalaApiError",
      status: 422,
      detail: "String should have at least 8 characters",
    } satisfies Partial<ArthalaApiError>);
  });

  it("invokes globalThis.fetch without binding `this` to ArthalaApiClient (prevents browser Illegal invocation)", async () => {
    const originalFetch = globalThis.fetch;
    const strictBrowserFetch = function (this: unknown): Promise<Response> {
      if (this !== undefined && this !== globalThis) {
        throw new TypeError("Failed to execute 'fetch' on 'Window': Illegal invocation");
      }
      return Promise.resolve(
        new Response(
          JSON.stringify({
            status: "ok",
            service: "arthala-api",
            product: "Arthala ID",
            author: "Robit Al Hazmi",
            version: "0.1.0",
            database: "ok",
            ml_model_loaded: true,
            active_model_version: "arthala-distress-lgbm-v3",
            model_source: "mlflow_production",
            timestamp_utc: "2026-12-25T00:00:00Z",
          }),
          { status: 200, headers: { "content-type": "application/json" } },
        ),
      );
    } as typeof fetch;

    globalThis.fetch = strictBrowserFetch;
    try {
      const defaultClient = new ArthalaApiClient({ baseUrl: "https://api.arthala.id" });
      const resDefault = await defaultClient.getHealth();
      expect(resDefault.status).toBe("ok");

      const explicitClient = new ArthalaApiClient({
        baseUrl: "https://api.arthala.id",
        fetchImpl: strictBrowserFetch,
      });
      const resExplicit = await explicitClient.getHealth();
      expect(resExplicit.status).toBe("ok");
    } finally {
      globalThis.fetch = originalFetch;
    }
  });
});

describe("Midtrans website compliance: pricing, legal policies & business contact", () => {
  it("resolves business contact defaults cleanly from public config", () => {
    const cfg = getPublicConfig();
    expect(cfg.businessEmail).toBe("robitalhazmi@gmail.com");
    expect(cfg.businessLocation).toBe("East Java, Indonesia");
    expect(cfg.telegramBotUrl).toBe("https://t.me/ArthalaIDBot");
  });

  it("provides complete bilingual EN and ID pricing (IDR), terms, refund, and privacy copy", () => {
    for (const dict of [MESSAGES.en, MESSAGES.id]) {
      expect(dict.pricingPage.proPlan.price).toBe("Rp39.000");
      expect(dict.pricingPage.order.durations.m1.price).toBe("Rp39.000");
      expect(dict.pricingPage.order.durations.m3.price).toBe("Rp117.000");
      expect(dict.pricingPage.order.durations.m12.price).toBe("Rp468.000");
      expect(dict.legalPages.terms.sections.length).toBe(16);
      expect(dict.legalPages.refund.sections.length).toBe(5);
      expect(dict.legalPages.privacy.sections.length).toBe(6);
      expect(dict.footer.termsLink).toBeTruthy();
      expect(dict.footer.refundLink).toBeTruthy();
      expect(dict.footer.privacyLink).toBeTruthy();
    }
  });
});
