import type { Metadata } from "next";

import { StatusDashboard } from "@/components/status/StatusDashboard";

export const metadata: Metadata = {
  title: "System Health & Pipeline Status",
  description:
    "Live ETL freshness, Pandera quarantine counts, Kafka replay heartbeat, MLflow model version, and Evidently AI drift observability for Arthala ID.",
};

export default function StatusPage() {
  return <StatusDashboard />;
}
