import type { Metadata } from "next";

import { PricingCheckoutView } from "@/components/pricing/PricingCheckoutView";

export const metadata: Metadata = {
  title: "Pricing & On-Site Checkout (IDR) — Arthala ID",
  description:
    "Arthala ID Free (Rp0) and Pro (Rp39.000 / 30 days IDR) IDX fundamental analytics, ML risk alerts, and Developer API subscriptions with on-site Rupiah checkout.",
};

export default function PricingPage() {
  return <PricingCheckoutView />;
}
