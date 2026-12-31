"use client";

import Link from "next/link";
import { useState } from "react";
import {
  ArrowRight,
  Building2,
  CheckCircle2,
  Clock,
  CreditCard,
  Mail,
  MapPin,
  QrCode,
  Send,
  ShieldCheck,
  Sparkles,
} from "lucide-react";

import { getPublicConfig } from "@/lib/config";
import { useLocale } from "@/lib/i18n/LocaleProvider";

type DurationKey = "m1" | "m3" | "m12";
type PaymentMethodKey = "qris" | "gopay" | "va";

interface ConfirmedOrder {
  orderId: string;
  fullName: string;
  email: string;
  durationKey: DurationKey;
  paymentMethod: PaymentMethodKey;
}

function buildOrderReference(): string {
  const now = new Date();
  const y = now.getUTCFullYear();
  const m = String(now.getUTCMonth() + 1).padStart(2, "0");
  const d = String(now.getUTCDate()).padStart(2, "0");
  const suffix = String(Math.floor(1000 + Math.random() * 9000));
  return `ARTH-PRO-${y}${m}${d}-${suffix}`;
}

export function PricingCheckoutView() {
  const { t } = useLocale();
  const config = getPublicConfig();
  const copy = t.pricingPage;

  const [durationKey, setDurationKey] = useState<DurationKey>("m1");
  const [paymentMethod, setPaymentMethod] = useState<PaymentMethodKey>("qris");
  const [fullName, setFullName] = useState("");
  const [email, setEmail] = useState("");
  const [acceptedPolicies, setAcceptedPolicies] = useState(false);
  const [formError, setFormError] = useState<string | null>(null);
  const [confirmed, setConfirmed] = useState<ConfirmedOrder | null>(null);

  const selectedDuration = copy.order.durations[durationKey];

  function handleSubmitOrder(event: React.FormEvent) {
    event.preventDefault();
    const cleanName = fullName.trim();
    const cleanEmail = email.trim();
    if (cleanName.length < 2 || !cleanEmail.includes("@") || !acceptedPolicies) {
      setFormError(copy.order.validationError);
      return;
    }
    setFormError(null);
    setConfirmed({
      orderId: buildOrderReference(),
      fullName: cleanName,
      email: cleanEmail,
      durationKey,
      paymentMethod,
    });
  }

  const mailtoSupportHref = confirmed
    ? `mailto:${config.businessEmail}?subject=${encodeURIComponent(
        `Arthala ID Pro Order #${confirmed.orderId}`,
      )}&body=${encodeURIComponent(
        `Order Reference: ${confirmed.orderId}\nBuyer Name: ${confirmed.fullName}\nAccount Email: ${confirmed.email}\nPlan: Arthala ID Pro (${copy.order.durations[confirmed.durationKey].label})\nTotal: ${copy.order.durations[confirmed.durationKey].price} (IDR)\nPreferred Payment: ${copy.order.paymentMethods[confirmed.paymentMethod]}\n`,
      )}`
    : `mailto:${config.businessEmail}`;

  return (
    <div className="mx-auto max-w-7xl space-y-10 px-4 py-10 sm:px-6 lg:px-8">
      {/* Hero */}
      <section className="rounded-3xl border border-slate-800/90 bg-gradient-to-br from-[#0c1628] via-[#09111f] to-[#060b14] p-6 sm:p-10">
        <p className="text-xs font-semibold tracking-[0.14em] text-emerald-400 uppercase">
          {copy.eyebrow}
        </p>
        <h1 className="mt-2 text-2xl font-extrabold tracking-tight text-white sm:text-4xl">
          {copy.title}
        </h1>
        <p className="mt-3 max-w-3xl text-sm leading-relaxed text-slate-300 sm:text-base">
          {copy.subtitle}
        </p>

        <div className="mt-5 flex flex-wrap gap-2.5">
          <span className="inline-flex items-center gap-1.5 rounded-full border border-emerald-500/35 bg-emerald-500/10 px-3 py-1 text-xs font-semibold text-emerald-300">
            <CreditCard className="h-3.5 w-3.5" aria-hidden="true" />
            <span>{copy.currencyBadge}</span>
          </span>
          <span className="inline-flex items-center gap-1.5 rounded-full border border-sky-500/35 bg-sky-500/10 px-3 py-1 text-xs font-semibold text-sky-300">
            <ShieldCheck className="h-3.5 w-3.5" aria-hidden="true" />
            <span>{copy.onSiteBadge}</span>
          </span>
        </div>
      </section>

      {/* Product Catalog Cards */}
      <section aria-label="Product catalog" className="grid gap-6 md:grid-cols-2">
        {/* Free Plan */}
        <article className="flex flex-col rounded-2xl border border-slate-800 bg-[#0c1424] p-6 sm:p-7">
          <div className="flex items-center justify-between gap-2">
            <h2 className="text-xl font-bold text-white">{copy.freePlan.name}</h2>
            <span className="rounded-full border border-slate-700 bg-slate-900 px-2.5 py-0.5 text-xs font-semibold text-slate-300">
              {copy.freePlan.badge}
            </span>
          </div>
          <div className="mt-3 flex items-baseline gap-1.5">
            <span className="font-mono text-3xl font-extrabold text-white tabular-nums">
              {copy.freePlan.price}
            </span>
            <span className="text-sm text-slate-400">{copy.freePlan.period}</span>
          </div>
          <p className="mt-3 text-sm leading-relaxed text-slate-400">
            {copy.freePlan.description}
          </p>

          <ul className="mt-6 flex-1 space-y-2.5 text-sm text-slate-300">
            {copy.freePlan.features.map((feat) => (
              <li key={feat} className="flex items-start gap-2.5">
                <CheckCircle2
                  className="mt-0.5 h-4 w-4 shrink-0 text-slate-400"
                  aria-hidden="true"
                />
                <span>{feat}</span>
              </li>
            ))}
          </ul>

          <Link
            href="/watchlist"
            className="mt-6 inline-flex w-full items-center justify-center gap-2 rounded-xl border border-slate-700 bg-slate-900 px-4 py-2.5 text-sm font-semibold text-slate-100 transition-colors hover:border-slate-500 hover:text-white"
          >
            <span>{copy.freePlan.cta}</span>
            <ArrowRight className="h-4 w-4" aria-hidden="true" />
          </Link>
        </article>

        {/* Pro Plan */}
        <article className="flex flex-col rounded-2xl border border-emerald-500/45 bg-gradient-to-b from-emerald-950/35 to-[#0c1424] p-6 shadow-lg sm:p-7">
          <div className="flex items-center justify-between gap-2">
            <h2 className="text-xl font-bold text-white">{copy.proPlan.name}</h2>
            <span className="inline-flex items-center gap-1 rounded-full bg-emerald-500/15 px-2.5 py-0.5 text-xs font-semibold text-emerald-300">
              <Sparkles className="h-3.5 w-3.5" aria-hidden="true" />
              <span>{copy.proPlan.badge}</span>
            </span>
          </div>
          <div className="mt-3 flex items-baseline gap-1.5">
            <span className="font-mono text-3xl font-extrabold text-emerald-300 tabular-nums">
              {copy.proPlan.price}
            </span>
            <span className="text-sm text-slate-300">{copy.proPlan.period}</span>
          </div>
          <p className="mt-3 text-sm leading-relaxed text-slate-300">
            {copy.proPlan.description}
          </p>

          <ul className="mt-6 flex-1 space-y-2.5 text-sm text-slate-200">
            {copy.proPlan.features.map((feat) => (
              <li key={feat} className="flex items-start gap-2.5">
                <CheckCircle2
                  className="mt-0.5 h-4 w-4 shrink-0 text-emerald-400"
                  aria-hidden="true"
                />
                <span>{feat}</span>
              </li>
            ))}
          </ul>

          <a
            href="#order"
            className="mt-6 inline-flex w-full items-center justify-center gap-2 rounded-xl bg-emerald-500 px-4 py-2.5 text-sm font-bold text-slate-950 transition-colors hover:bg-emerald-400"
          >
            <span>{copy.proPlan.cta}</span>
            <ArrowRight className="h-4 w-4" aria-hidden="true" />
          </a>
        </article>
      </section>

      {/* Interactive On-Site Order & Payment Section (Zero External Redirect) */}
      <section
        id="order"
        data-testid="onsite-order-section"
        className="rounded-2xl border border-slate-800 bg-[#0c1424] p-6 sm:p-8"
      >
        <p className="text-xs font-semibold tracking-[0.14em] text-sky-400 uppercase">
          {copy.order.eyebrow}
        </p>
        <h2 className="mt-1 text-xl font-bold text-white sm:text-2xl">{copy.order.title}</h2>
        <p className="mt-1.5 max-w-3xl text-sm text-slate-400">{copy.order.subtitle}</p>

        <div className="mt-6 grid gap-6 lg:grid-cols-12">
          <div className="lg:col-span-7">
            {confirmed ? (
              <div
                data-testid="onsite-order-confirmation"
                className="rounded-2xl border border-emerald-500/40 bg-emerald-500/10 p-5 sm:p-6"
              >
                <div className="flex items-start gap-3">
                  <ShieldCheck
                    className="mt-0.5 h-6 w-6 shrink-0 text-emerald-400"
                    aria-hidden="true"
                  />
                  <div className="min-w-0">
                    <h3 className="text-base font-bold text-emerald-200">
                      {copy.order.confirmationTitle.replace("{orderId}", confirmed.orderId)}
                    </h3>
                    <p className="mt-1 text-xs text-emerald-100/80">
                      {copy.order.confirmationSubtitle}
                    </p>
                  </div>
                </div>

                <dl className="mt-4 grid gap-2 rounded-xl border border-emerald-500/25 bg-slate-950/70 p-4 text-xs sm:grid-cols-2">
                  <div>
                    <dt className="text-slate-400">{copy.order.fullNameLabel}</dt>
                    <dd className="mt-0.5 font-semibold text-white">{confirmed.fullName}</dd>
                  </div>
                  <div>
                    <dt className="text-slate-400">{copy.order.emailLabel}</dt>
                    <dd className="mt-0.5 font-semibold text-white">{confirmed.email}</dd>
                  </div>
                  <div>
                    <dt className="text-slate-400">{copy.order.summaryDurationLabel}</dt>
                    <dd className="mt-0.5 font-semibold text-emerald-300">
                      {copy.order.durations[confirmed.durationKey].label}
                    </dd>
                  </div>
                  <div>
                    <dt className="text-slate-400">{copy.order.summaryTotalLabel}</dt>
                    <dd className="mt-0.5 font-mono text-sm font-bold text-emerald-300">
                      {copy.order.durations[confirmed.durationKey].price} (IDR)
                    </dd>
                  </div>
                </dl>

                <p className="mt-4 text-xs leading-relaxed text-slate-200">
                  {copy.order.confirmationGatewayNote.replace("{orderId}", confirmed.orderId)}
                </p>

                <div className="mt-5 flex flex-wrap gap-2.5">
                  <a
                    href={mailtoSupportHref}
                    className="inline-flex items-center gap-2 rounded-xl bg-emerald-500 px-4 py-2 text-xs font-bold text-slate-950 transition hover:bg-emerald-400"
                  >
                    <Mail className="h-3.5 w-3.5" aria-hidden="true" />
                    <span>
                      {copy.order.confirmationEmailCta.replace("{orderId}", confirmed.orderId)}
                    </span>
                  </a>
                  <button
                    type="button"
                    onClick={() => setConfirmed(null)}
                    className="inline-flex items-center rounded-xl border border-slate-700 bg-slate-900 px-4 py-2 text-xs font-semibold text-slate-200 transition hover:border-slate-500 hover:text-white"
                  >
                    {copy.order.confirmationEditCta}
                  </button>
                </div>
              </div>
            ) : (
              <form onSubmit={handleSubmitOrder} className="space-y-5">
                {/* Duration selector */}
                <div>
                  <span className="block text-xs font-semibold text-slate-200">
                    {copy.order.durationLabel}
                  </span>
                  <div className="mt-2 grid gap-2.5 sm:grid-cols-3">
                    {(["m1", "m3", "m12"] as const).map((key) => {
                      const opt = copy.order.durations[key];
                      const active = durationKey === key;
                      return (
                        <button
                          key={key}
                          type="button"
                          onClick={() => setDurationKey(key)}
                          className={`rounded-xl border p-3 text-left transition ${
                            active
                              ? "border-emerald-500/70 bg-emerald-500/15 text-white"
                              : "border-slate-800 bg-slate-950/60 text-slate-300 hover:border-slate-700"
                          }`}
                        >
                          <div className="text-xs font-semibold">{opt.label}</div>
                          <div className="mt-1 font-mono text-base font-bold text-emerald-300">
                            {opt.price}
                          </div>
                          <div className="mt-0.5 text-[11px] text-slate-400">{opt.unitNote}</div>
                        </button>
                      );
                    })}
                  </div>
                </div>

                {/* Payment Method selector */}
                <div>
                  <span className="block text-xs font-semibold text-slate-200">
                    {copy.order.paymentMethodLabel}
                  </span>
                  <div className="mt-2 space-y-2">
                    {(["qris", "gopay", "va"] as const).map((method) => (
                      <label
                        key={method}
                        className={`flex cursor-pointer items-center gap-3 rounded-xl border px-3.5 py-2.5 text-xs transition ${
                          paymentMethod === method
                            ? "border-sky-500/60 bg-sky-500/10 text-white"
                            : "border-slate-800 bg-slate-950/60 text-slate-300 hover:border-slate-700"
                        }`}
                      >
                        <input
                          type="radio"
                          name="payment_method"
                          checked={paymentMethod === method}
                          onChange={() => setPaymentMethod(method)}
                          className="accent-sky-400"
                        />
                        <QrCode className="h-4 w-4 shrink-0 text-emerald-400" aria-hidden="true" />
                        <span>{copy.order.paymentMethods[method]}</span>
                      </label>
                    ))}
                  </div>
                </div>

                {/* Buyer fields */}
                <div className="grid gap-3.5 sm:grid-cols-2">
                  <div>
                    <label
                      htmlFor="order-full-name"
                      className="block text-xs font-semibold text-slate-200"
                    >
                      {copy.order.fullNameLabel}
                    </label>
                    <input
                      id="order-full-name"
                      type="text"
                      value={fullName}
                      onChange={(e) => setFullName(e.target.value)}
                      placeholder={copy.order.fullNamePlaceholder}
                      required
                      minLength={2}
                      className="mt-1.5 w-full rounded-xl border border-slate-700 bg-slate-950 px-3.5 py-2.5 text-sm text-white placeholder:text-slate-500 focus:border-emerald-400 focus:outline-none"
                    />
                  </div>
                  <div>
                    <label
                      htmlFor="order-email"
                      className="block text-xs font-semibold text-slate-200"
                    >
                      {copy.order.emailLabel}
                    </label>
                    <input
                      id="order-email"
                      type="email"
                      value={email}
                      onChange={(e) => setEmail(e.target.value)}
                      placeholder={copy.order.emailPlaceholder}
                      required
                      className="mt-1.5 w-full rounded-xl border border-slate-700 bg-slate-950 px-3.5 py-2.5 text-sm text-white placeholder:text-slate-500 focus:border-emerald-400 focus:outline-none"
                    />
                  </div>
                </div>

                {/* Terms & Refund consent */}
                <label className="flex cursor-pointer items-start gap-2.5 text-xs leading-relaxed text-slate-300">
                  <input
                    type="checkbox"
                    checked={acceptedPolicies}
                    onChange={(e) => setAcceptedPolicies(e.target.checked)}
                    className="mt-0.5 accent-emerald-400"
                  />
                  <span>
                    {copy.order.consentPrefix}{" "}
                    <Link
                      href="/terms"
                      className="font-semibold text-emerald-300 underline underline-offset-2 hover:text-emerald-200"
                    >
                      {copy.order.consentTerms}
                    </Link>
                    {copy.order.consentAnd}{" "}
                    <Link
                      href="/refund-policy"
                      className="font-semibold text-emerald-300 underline underline-offset-2 hover:text-emerald-200"
                    >
                      {copy.order.consentRefund}
                    </Link>
                    {copy.order.consentAndPrivacy}{" "}
                    <Link
                      href="/privacy"
                      className="font-semibold text-emerald-300 underline underline-offset-2 hover:text-emerald-200"
                    >
                      {copy.order.consentPrivacy}
                    </Link>
                    .
                  </span>
                </label>

                {formError && (
                  <p className="rounded-xl border border-rose-500/35 bg-rose-500/10 px-3.5 py-2.5 text-xs text-rose-200">
                    {formError}
                  </p>
                )}

                <button
                  type="submit"
                  data-testid="onsite-order-submit"
                  className="inline-flex w-full items-center justify-center gap-2 rounded-xl bg-emerald-500 px-5 py-3 text-sm font-bold text-slate-950 transition hover:bg-emerald-400"
                >
                  <QrCode className="h-4 w-4" aria-hidden="true" />
                  <span>
                    {copy.order.submitCta.replace("{amount}", selectedDuration.price)}
                  </span>
                </button>
              </form>
            )}
          </div>

          {/* Right-hand Order Summary */}
          <aside className="rounded-2xl border border-slate-800/90 bg-slate-950/70 p-5 lg:col-span-5">
            <h3 className="text-sm font-bold text-white">{copy.order.summaryTitle}</h3>
            <dl className="mt-4 space-y-3 text-xs">
              <div className="flex items-start justify-between gap-3">
                <dt className="text-slate-400">{copy.order.summaryProductLabel}</dt>
                <dd className="text-right font-semibold text-slate-100">
                  {copy.order.summaryProductValue}
                </dd>
              </div>
              <div className="flex items-start justify-between gap-3">
                <dt className="text-slate-400">{copy.order.summaryDurationLabel}</dt>
                <dd className="text-right font-semibold text-slate-100">
                  {selectedDuration.label}
                </dd>
              </div>
              <div className="flex items-start justify-between gap-3">
                <dt className="text-slate-400">{copy.order.summaryDeliveryLabel}</dt>
                <dd className="max-w-[60%] text-right text-slate-300">
                  {copy.order.summaryDeliveryValue}
                </dd>
              </div>
              <div className="border-t border-slate-800 pt-3">
                <div className="flex items-baseline justify-between gap-3">
                  <dt className="text-sm font-bold text-white">
                    {copy.order.summaryTotalLabel}
                  </dt>
                  <dd className="font-mono text-xl font-extrabold text-emerald-300 tabular-nums">
                    {selectedDuration.price}
                  </dd>
                </div>
                <p className="mt-1 text-right text-[11px] text-slate-400">
                  {selectedDuration.unitNote}
                </p>
              </div>
            </dl>
            <p className="mt-5 rounded-xl border border-slate-800 bg-slate-900/70 p-3 text-[11px] leading-relaxed text-slate-400">
              {copy.order.summaryNote}
            </p>
          </aside>
        </div>
      </section>

      {/* Business Contact Card */}
      <section
        data-testid="business-contact-card"
        className="rounded-2xl border border-slate-800 bg-[#0c1424] p-6"
      >
        <h2 className="text-lg font-bold text-white">{copy.contactCard.title}</h2>
        <p className="mt-1 text-sm text-slate-400">{copy.contactCard.subtitle}</p>

        <div className="mt-5 grid gap-4 sm:grid-cols-2 lg:grid-cols-4">
          <div className="rounded-xl border border-slate-800/80 bg-slate-950/60 p-4">
            <div className="flex items-center gap-2 text-xs font-semibold text-slate-400">
              <Building2 className="h-4 w-4 text-emerald-400" aria-hidden="true" />
              <span>{copy.contactCard.operatorLabel}</span>
            </div>
            <p className="mt-2 text-sm font-semibold text-white">
              {copy.contactCard.operatorValue}
            </p>
          </div>
          <div className="rounded-xl border border-slate-800/80 bg-slate-950/60 p-4">
            <div className="flex items-center gap-2 text-xs font-semibold text-slate-400">
              <Mail className="h-4 w-4 text-sky-400" aria-hidden="true" />
              <span>{copy.contactCard.emailLabel}</span>
            </div>
            <a
              href={`mailto:${config.businessEmail}`}
              className="mt-2 block break-all text-sm font-semibold text-sky-300 hover:text-sky-200"
            >
              {config.businessEmail}
            </a>
          </div>
          <div className="rounded-xl border border-slate-800/80 bg-slate-950/60 p-4">
            <div className="flex items-center gap-2 text-xs font-semibold text-slate-400">
              <Send className="h-4 w-4 text-sky-400" aria-hidden="true" />
              <span>{copy.contactCard.telegramLabel}</span>
            </div>
            <a
              href={config.telegramBotUrl}
              target="_blank"
              rel="noopener noreferrer"
              className="mt-2 block text-sm font-semibold text-sky-300 hover:text-sky-200"
            >
              @{config.telegramBotUsername}
            </a>
          </div>
          <div className="rounded-xl border border-slate-800/80 bg-slate-950/60 p-4">
            <div className="flex items-center gap-2 text-xs font-semibold text-slate-400">
              <MapPin className="h-4 w-4 text-emerald-400" aria-hidden="true" />
              <span>{copy.contactCard.locationLabel}</span>
            </div>
            <p className="mt-2 text-sm font-semibold text-white">{config.businessLocation}</p>
            <p className="mt-1 flex items-center gap-1 text-[11px] text-slate-400">
              <Clock className="h-3 w-3 shrink-0" aria-hidden="true" />
              <span>{copy.contactCard.hoursValue}</span>
            </p>
          </div>
        </div>
      </section>
    </div>
  );
}
