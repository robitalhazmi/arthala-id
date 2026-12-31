import type { Metadata } from "next";

import { LegalDocumentView } from "@/components/legal/LegalDocumentView";

export const metadata: Metadata = {
  title: "Privacy Policy — Arthala ID",
  description:
    "How Arthala ID collects, secures, and protects account, watchlist, Telegram, and payment reference data under Indonesian law.",
};

export default function PrivacyPolicyPage() {
  return <LegalDocumentView kind="privacy" />;
}
