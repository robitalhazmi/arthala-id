import { TickerDeepDive } from "@/components/ticker/TickerDeepDive";

interface TickerPageProps {
  params: Promise<{ symbol: string }>;
}

export default async function TickerPage({ params }: TickerPageProps) {
  const { symbol } = await params;
  return <TickerDeepDive symbol={symbol} />;
}
