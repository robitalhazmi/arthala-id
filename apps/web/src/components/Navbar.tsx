"use client";

import { useState } from "react";
import Link from "next/link";
import { usePathname } from "next/navigation";
import { Activity, Menu, Send, TrendingUp, X } from "lucide-react";

import { LanguageToggle } from "@/components/LanguageToggle";
import { getPublicConfig } from "@/lib/config";
import { useLocale } from "@/lib/i18n/LocaleProvider";

export function Navbar() {
  const pathname = usePathname();
  const { t } = useLocale();
  const [mobileOpen, setMobileOpen] = useState(false);
  const config = getPublicConfig();

  const navLinks = [
    { href: "/", label: t.nav.screener, match: (p: string) => p === "/" || p.startsWith("/ticker/") },
    { href: "/watchlist", label: t.nav.watchlist, match: (p: string) => p.startsWith("/watchlist") },
    { href: "/pricing", label: t.nav.pricing, match: (p: string) => p.startsWith("/pricing") },
    { href: "/status", label: t.nav.status, match: (p: string) => p.startsWith("/status") },
  ];

  return (
    <header className="sticky top-0 z-40 border-b border-slate-800/80 bg-[#060b14]/85 backdrop-blur-md">
      <div className="mx-auto flex h-16 max-w-7xl items-center justify-between gap-4 px-4 sm:px-6 lg:px-8">
        <Link
          href="/"
          className="group flex items-center gap-3 focus:outline-none"
          onClick={() => setMobileOpen(false)}
        >
          <span className="flex h-9 w-9 items-center justify-center rounded-xl border border-emerald-400/30 bg-gradient-to-br from-emerald-500/20 via-emerald-500/10 to-sky-500/20 text-emerald-400 shadow-inner transition-transform group-hover:scale-105">
            <TrendingUp className="h-5 w-5" aria-hidden="true" />
          </span>
          <span className="flex flex-col leading-tight">
            <span className="text-base font-bold tracking-tight text-white">
              {t.brand.name}
            </span>
            <span className="text-[11px] font-medium text-slate-400">
              {t.brand.attribution}
            </span>
          </span>
        </Link>

        <nav className="hidden items-center gap-1 md:flex" aria-label="Main navigation">
          {navLinks.map((item) => {
            const active = item.match(pathname);
            return (
              <Link
                key={item.href}
                href={item.href}
                className={`rounded-lg px-3.5 py-2 text-sm font-medium transition-colors ${
                  active
                    ? "bg-emerald-500/15 text-emerald-300 ring-1 ring-inset ring-emerald-500/30"
                    : "text-slate-300 hover:bg-slate-800/70 hover:text-white"
                }`}
              >
                {item.label}
              </Link>
            );
          })}
        </nav>

        <div className="flex items-center gap-2.5">
          <a
            href={config.telegramBotUrl}
            target="_blank"
            rel="noopener noreferrer"
            className="hidden items-center gap-1.5 rounded-lg border border-sky-500/30 bg-sky-500/10 px-3 py-1.5 text-xs font-semibold text-sky-300 transition-colors hover:bg-sky-500/20 lg:inline-flex"
          >
            <Send className="h-3.5 w-3.5" aria-hidden="true" />
            <span>{t.nav.telegramBot}</span>
          </a>

          <LanguageToggle />

          <button
            type="button"
            onClick={() => setMobileOpen((prev) => !prev)}
            aria-expanded={mobileOpen}
            aria-label={mobileOpen ? t.nav.closeMenu : t.nav.openMenu}
            className="inline-flex h-9 w-9 cursor-pointer items-center justify-center rounded-lg border border-slate-700/80 bg-slate-900 text-slate-200 transition-colors hover:bg-slate-800 md:hidden"
          >
            {mobileOpen ? (
              <X className="h-5 w-5" aria-hidden="true" />
            ) : (
              <Menu className="h-5 w-5" aria-hidden="true" />
            )}
          </button>
        </div>
      </div>

      {mobileOpen && (
        <div className="border-t border-slate-800 bg-[#080f1d] px-4 py-3 md:hidden">
          <nav className="flex flex-col gap-1.5" aria-label="Mobile navigation">
            {navLinks.map((item) => {
              const active = item.match(pathname);
              return (
                <Link
                  key={item.href}
                  href={item.href}
                  onClick={() => setMobileOpen(false)}
                  className={`rounded-lg px-3 py-2.5 text-sm font-medium transition-colors ${
                    active
                      ? "bg-emerald-500/15 text-emerald-300 ring-1 ring-inset ring-emerald-500/30"
                      : "text-slate-200 hover:bg-slate-800/80"
                  }`}
                >
                  {item.label}
                </Link>
              );
            })}
            <div className="mt-2 flex items-center gap-2 border-t border-slate-800/80 pt-3">
              <a
                href={config.telegramBotUrl}
                target="_blank"
                rel="noopener noreferrer"
                className="inline-flex flex-1 items-center justify-center gap-1.5 rounded-lg border border-sky-500/30 bg-sky-500/10 px-3 py-2 text-xs font-semibold text-sky-300"
              >
                <Send className="h-3.5 w-3.5" aria-hidden="true" />
                <span>{t.nav.telegramBot}</span>
              </a>
              <a
                href={config.githubRepoUrl}
                target="_blank"
                rel="noopener noreferrer"
                className="inline-flex flex-1 items-center justify-center gap-1.5 rounded-lg border border-slate-700 bg-slate-900 px-3 py-2 text-xs font-semibold text-slate-200"
              >
                <Activity className="h-3.5 w-3.5" aria-hidden="true" />
                <span>{t.nav.github}</span>
              </a>
            </div>
          </nav>
        </div>
      )}
    </header>
  );
}
