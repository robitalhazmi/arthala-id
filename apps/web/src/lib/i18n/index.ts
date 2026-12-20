import enMessages from "@/messages/en.json";
import idMessagesRaw from "@/messages/id.json";

export type Locale = "en" | "id";

export type Messages = typeof enMessages;

export const DEFAULT_LOCALE: Locale = "en";
export const LOCALE_STORAGE_KEY = "arthala_locale";

// Compile-time guarantee that `id.json` stays 1:1 with `en.json`.
const idMessages: Messages = idMessagesRaw;

export const MESSAGES: Record<Locale, Messages> = {
  en: enMessages,
  id: idMessages,
};

export function isSupportedLocale(value: unknown): value is Locale {
  return value === "en" || value === "id";
}

export function getMessages(locale: Locale): Messages {
  return MESSAGES[locale];
}
