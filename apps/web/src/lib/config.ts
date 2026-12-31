/**
 * Centralized public frontend configuration for Arthala ID (`apps/web`).
 * Reads strictly from `NEXT_PUBLIC_*` environment variables documented in `.env.example`.
 */

const DEFAULT_API_URL = "http://localhost:8000";
const DEFAULT_TELEGRAM_BOT_USERNAME = "ArthalaIDBot";
const DEFAULT_BUSINESS_EMAIL = "robitalhazmi@gmail.com";
const DEFAULT_BUSINESS_LOCATION = "East Java, Indonesia";

function stripTrailingSlashes(url: string): string {
  return url.replace(/\/+$/, "");
}

function normalizeBotUsername(raw: string | undefined): string {
  const cleaned = (raw ?? "").trim().replace(/^@+/, "");
  return cleaned || DEFAULT_TELEGRAM_BOT_USERNAME;
}

export interface WebPublicConfig {
  apiBaseUrl: string;
  mayarProUrl: string | null;
  telegramBotUsername: string;
  telegramBotUrl: string;
  businessEmail: string;
  businessLocation: string;
  githubRepoUrl: string;
}

export function getPublicConfig(): WebPublicConfig {
  const rawApiUrl = (process.env.NEXT_PUBLIC_API_URL ?? "").trim();
  const apiBaseUrl = stripTrailingSlashes(rawApiUrl || DEFAULT_API_URL);

  const rawMayarUrl = (process.env.NEXT_PUBLIC_MAYAR_PRO_URL ?? "").trim();
  const mayarProUrl = rawMayarUrl.length > 0 ? rawMayarUrl : null;

  const telegramBotUsername = normalizeBotUsername(
    process.env.NEXT_PUBLIC_TELEGRAM_BOT_USERNAME,
  );
  const businessEmail =
    (process.env.NEXT_PUBLIC_BUSINESS_EMAIL ?? "").trim() || DEFAULT_BUSINESS_EMAIL;
  const businessLocation =
    (process.env.NEXT_PUBLIC_BUSINESS_LOCATION ?? "").trim() || DEFAULT_BUSINESS_LOCATION;

  return {
    apiBaseUrl,
    mayarProUrl,
    telegramBotUsername,
    telegramBotUrl: `https://t.me/${telegramBotUsername}`,
    businessEmail,
    businessLocation,
    githubRepoUrl: "https://github.com/robitalhazmi/arthala-id",
  };
}
