import type { Metadata } from "next";

import { LegalDocumentView } from "@/components/legal/LegalDocumentView";

export const metadata: Metadata = {
  title: "Terms & Conditions — Arthala ID",
  description:
    "Terms & Conditions governing access, digital software licensing, Rupiah (IDR) fees, and usage of Arthala ID by Robit Al Hazmi.",
};

export default function TermsPage() {
  return <LegalDocumentView kind="terms" />;
}
