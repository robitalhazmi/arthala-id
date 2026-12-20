import type { Metadata } from "next";
import type { ReactNode } from "react";

import "@/app/globals.css";
import { Footer } from "@/components/Footer";
import { Navbar } from "@/components/Navbar";
import { LocaleProvider } from "@/lib/i18n/LocaleProvider";

export const metadata: Metadata = {
  title: {
    default: "Arthala ID — by Robit Al Hazmi | IDX Fundamental & MLOps Intelligence",
    template: "%s | Arthala ID by Robit Al Hazmi",
  },
  description:
    "Open-source Indonesian Stock Exchange (IDX) fundamental screener, dividend tracker, LightGBM financial distress MLOps with bilingual SHAP explainability, and real-time Telegram alerts.",
  keywords: [
    "IDX",
    "BEI",
    "Indonesian stocks",
    "stock screener",
    "dividend calendar",
    "LightGBM",
    "SHAP",
    "MLOps",
    "Arthala ID",
    "Robit Al Hazmi",
  ],
};

export default function RootLayout({ children }: { children: ReactNode }) {
  return (
    <html lang="en" className="dark">
      <body className="flex min-h-screen flex-col bg-[#060b14] font-sans text-slate-100 antialiased">
        <LocaleProvider>
          <Navbar />
          <main className="flex-1">{children}</main>
          <Footer />
        </LocaleProvider>
      </body>
    </html>
  );
}
