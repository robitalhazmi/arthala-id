import { TickerShell } from "@/components/TickerShell";

interface TickerPageProps {
  params: Promise<{ symbol: string }>;
}

export default async function TickerPage({ params }: TickerPageProps) {
  const { symbol } = await params;
  return <TickerShell symbol={symbol} />;
}
