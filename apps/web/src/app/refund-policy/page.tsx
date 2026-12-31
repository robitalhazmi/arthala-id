import type { Metadata } from "next";

import { LegalDocumentView } from "@/components/legal/LegalDocumentView";

export const metadata: Metadata = {
  title: "Refund & Cancellation Policy — Arthala ID",
  description:
    "7-day full refund guarantee, cancellation policy, and IDR refund processing timelines for Arthala ID Pro digital subscriptions.",
};

export default function RefundPolicyPage() {
  return <LegalDocumentView kind="refund" />;
}
