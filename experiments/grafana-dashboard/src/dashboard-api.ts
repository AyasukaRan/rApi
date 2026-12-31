import { createParser, type EventSourceMessage } from "eventsource-parser";
import { api } from "@/lib/http-client";
import { requireServerSuccess } from "@/lib/server-error-message";
import {
  withCacheHitPercentiles,
  withChannelKeyReport,
  withLedgerHealthPanels,
  withMonitoringTotals,
  withNetThroughputPanels,
  type DashboardConfig,
  type DashboardEnvelope,
  type Dimension,
} from "./dashboard-config";
import type { MetricQueryRequest } from "./metrics";
import { parseMetricBatch } from "./metrics";
import { migrateLedgerBillingTotals } from "./ledger-billing-migration";

export async function loadDashboard(signal?: AbortSignal): Promise<DashboardEnvelope> {
  const response = await api.get<{ success: boolean; data: DashboardEnvelope }>("/api/dashboard", {
    signal,
    disableDuplicate: true,
  });
  const envelope = requireServerSuccess(response.data).data;
  return envelope.dashboard
    ? {
        ...envelope,
        dashboard: withLedgerHealthPanels(
          withNetThroughputPanels(
            withCacheHitPercentiles(
              withMonitoringTotals(
                withChannelKeyReport(migrateLedgerBillingTotals(envelope.dashboard)),
              ),
            ),
          ),
        ),
      }
    : envelope;
}

export async function saveDashboard(
  revision: number,
  dashboard: DashboardConfig,
): Promise<DashboardEnvelope> {
  const response = await api.put<{ success: boolean; data: DashboardEnvelope }>("/api/dashboard", {
    revision,
    dashboard: withCacheHitPercentiles(withMonitoringTotals(migrateLedgerBillingTotals(dashboard))),
  });
  return requireServerSuccess(response.data).data;
}

export async function queryMetrics(request: MetricQueryRequest, signal: AbortSignal) {
  const response = await api.post("/api/dashboard/query", request, { signal });
  return parseMetricBatch(requireServerSuccess(response.data).data);
}

export async function getMetricVariables(
  dimension: Dimension,
): Promise<Array<{ text: string; value: string }>> {
  const response = await api.get("/api/dashboard/variables", { params: { dimension } });
  const values: unknown = requireServerSuccess(response.data).data;
  if (
    !Array.isArray(values) ||
    values.some(
      (item) =>
        typeof item?.text !== "string" ||
        (typeof item?.value !== "string" && typeof item?.value !== "number"),
    )
  )
    throw new Error("Invalid variable options");
  return values.map((item) => ({ text: item.text, value: String(item.value) }));
}

// Same authenticated fetch adapter as model-log streaming; the server revalidates the session.
export async function streamMetrics(
  request: MetricQueryRequest,
  signal: AbortSignal,
  onEvent: (event: EventSourceMessage) => void,
) {
  const response = await api.post<ReadableStream<Uint8Array>>(
    "/api/dashboard/stream",
    { ...request, point_deltas: true },
    {
      headers: { Accept: "text/event-stream", "X-Dashboard-Progressive": "1" },
      timeout: 0,
      adapter: "fetch",
      responseType: "stream",
      signal,
      skipErrorHandler: true,
    },
  );
  const reader = response.data.getReader();
  const decoder = new TextDecoder();
  const parser = createParser({ onEvent });
  let watchdog: ReturnType<typeof setTimeout>;
  try {
    while (!signal.aborted) {
      const stalled = new Promise<never>((_, reject) => {
        watchdog = setTimeout(() => reject(new Error("Metric stream stalled")), 45000);
      });
      const { done, value } = await Promise.race([reader.read(), stalled]);
      clearTimeout(watchdog!);
      if (done || signal.aborted) break;
      parser.feed(decoder.decode(value, { stream: true }));
    }
  } finally {
    clearTimeout(watchdog!);
    await reader.cancel().catch(() => {});
    reader.releaseLock();
  }
}
