import type { DataQuery, FieldConfigSource } from "@grafana/data";
import i18n from "i18next";

export const channelKeyMetricNames = [
  "channel_key_tokens",
  "channel_key_official_cost",
  "channel_account_balance_decrease",
] as const;

export function isChannelKeyMetric(metric: string): boolean {
  return channelKeyMetricNames.some((value) => value === metric);
}

export const monitoringMetricNames = [
  "monitor_active_requests",
  "monitor_requests_rate",
  "monitor_success_rate",
  "monitor_latency_mean_ms",
  "monitor_latency_p95_ms",
  "monitor_ttft_mean_ms",
  "monitor_ttft_p95_ms",
  "monitor_output_tps",
  "monitor_input_tokens",
  "monitor_output_tokens",
  "monitor_billed_cny",
  "monitor_input_tps",
  "monitor_net_input_tps",
  "monitor_net_output_tps",
  "monitor_billing_cny_per_minute",
  "monitor_upstream_attempts_rate",
  "monitor_collector_up",
  "monitor_process_resident_memory_bytes",
  "monitor_process_heap_bytes",
  "monitor_process_cpu_cores",
  "monitor_container_cpu_cores",
  "monitor_container_memory_working_set_bytes",
  "monitor_ledger_queue_p95_ms",
  "monitor_ledger_transaction_p95_ms",
  "monitor_ledger_account_lock_p95_ms",
  "monitor_cpu_steal_percent",
  "monitor_cache_read_tps",
  "monitor_cache_write_tps",
  "monitor_cache_hit_percent",
  "monitor_cache_hit_p95_percent",
  "monitor_cache_hit_p99_percent",
  "monitor_tasks_rate",
  "monitor_network_receive_bytes_per_second",
  "monitor_network_transmit_bytes_per_second",
  "monitor_network_receive_bytes",
  "monitor_network_transmit_bytes",
] as const;

export function isMonitoringMetric(metric: string): boolean {
  return monitoringMetricNames.some((value) => value === metric);
}

export function isContainerMetric(metric: string): boolean {
  return (
    metric === "monitor_container_cpu_cores" ||
    metric === "monitor_container_memory_working_set_bytes"
  );
}

export function isNodeWideMetric(metric: string): boolean {
  return (
    metric === "monitor_active_requests" ||
    metric === "monitor_collector_up" ||
    metric === "monitor_cpu_steal_percent" ||
    metric.startsWith("monitor_ledger_") ||
    isContainerMetric(metric) ||
    metric.startsWith("monitor_process_") ||
    metric.startsWith("monitor_network_")
  );
}

export const consumedMetricNames = [
  "consumed_requests",
  "consumed_tokens",
  "consumed_billed_cny",
  "consumed_revenue_cny",
  "consumed_upstream_cost_cny",
  "consumed_gross_profit_cny",
  "consumed_covered_revenue_cny",
  "consumed_cost_actual_requests",
  "consumed_cost_estimated_requests",
  "consumed_cost_unrecorded_requests",
  "consumed_cost_coverage_percent",
  "consumed_gross_margin_percent",
  "consumed_mean_billed_cny",
  "consumed_mean_tokens",
  "consumed_cache_read_tokens",
  "consumed_cache_write_tokens",
] as const;

export function isConsumedMetric(metric: string): boolean {
  return consumedMetricNames.some((value) => value === metric);
}

export const metricNames = [
  ...monitoringMetricNames,
  ...consumedMetricNames,
  "ledger_billed_cny",
  "requests",
  "errors",
  "tokens",
  "input_tokens",
  "output_tokens",
  "quota",
  "cache_read_tokens",
  "cache_creation_tokens",
  "input_tokens_mean",
  "input_tokens_p95",
  "input_tokens_p99",
  "output_tokens_mean",
  "output_tokens_p95",
  "output_tokens_p99",
  "cache_read_tokens_mean",
  "cache_read_tokens_p95",
  "cache_read_tokens_p99",
  "cache_write_tokens_mean",
  "cache_write_tokens_p95",
  "cache_write_tokens_p99",
  ...channelKeyMetricNames,
  "avg_latency_ms",
  "p95_latency_ms",
  "avg_ttft_ms",
  "avg_tps",
  "success_rate",
  "peak_concurrency",
  "active_requests",
  "rpm",
  "tpm",
  "qps",
] as const;

export type MetricName = (typeof metricNames)[number];
export const metricLabels: Record<MetricName, string> = {
  ledger_billed_cny: "Billing",
  consumed_requests: "Billed requests",
  consumed_tokens: "Billed tokens",
  consumed_billed_cny: "Billing",
  consumed_revenue_cny: "Revenue",
  consumed_upstream_cost_cny: "Upstream cost",
  consumed_gross_profit_cny: "Gross profit",
  consumed_covered_revenue_cny: "Recorded revenue",
  consumed_cost_actual_requests: "Actual cost requests",
  consumed_cost_estimated_requests: "Estimated cost requests",
  consumed_cost_unrecorded_requests: "Unrecorded cost requests",
  consumed_cost_coverage_percent: "Cost coverage",
  consumed_gross_margin_percent: "Gross margin on recorded revenue",
  consumed_mean_billed_cny: "Usage per request",
  consumed_mean_tokens: "Tokens per request",
  consumed_cache_read_tokens: "Cache read tokens",
  consumed_cache_write_tokens: "Cache write tokens",
  monitor_active_requests: "Active requests",
  monitor_requests_rate: "Completed requests per second",
  monitor_success_rate: "Success rate",
  monitor_latency_mean_ms: "Average latency",
  monitor_latency_p95_ms: "P95 latency",
  monitor_ttft_mean_ms: "Average TTFT",
  monitor_ttft_p95_ms: "P95 TTFT",
  monitor_output_tps: "Output throughput",
  monitor_input_tokens: "Input tokens",
  monitor_output_tokens: "Output tokens",
  monitor_billed_cny: "Billing",
  monitor_input_tps: "Input throughput",
  monitor_net_input_tps: "Net input throughput",
  monitor_net_output_tps: "Net output throughput",
  monitor_billing_cny_per_minute: "Billing per minute",
  monitor_upstream_attempts_rate: "Upstream attempts per second",
  monitor_collector_up: "Collector status",
  monitor_process_resident_memory_bytes: "Resident memory",
  monitor_process_heap_bytes: "Heap memory",
  monitor_process_cpu_cores: "CPU cores used",
  monitor_ledger_queue_p95_ms: "Billing queue P95",
  monitor_ledger_transaction_p95_ms: "Ledger transaction P95",
  monitor_ledger_account_lock_p95_ms: "Account lock acquisition P95",
  monitor_cpu_steal_percent: "CPU steal time",
  monitor_container_cpu_cores: "Container CPU cores used",
  monitor_container_memory_working_set_bytes: "Container memory working set",
  monitor_cache_read_tps: "Cache read throughput",
  monitor_cache_write_tps: "Cache write throughput",
  monitor_cache_hit_percent: "Token-weighted cache hit rate",
  monitor_cache_hit_p95_percent: "P95 cache hit rate per request",
  monitor_cache_hit_p99_percent: "P99 cache hit rate per request",
  monitor_tasks_rate: "Async tasks per second",
  monitor_network_receive_bytes_per_second: "Network receive rate",
  monitor_network_transmit_bytes_per_second: "Network transmit rate",
  monitor_network_receive_bytes: "Received traffic",
  monitor_network_transmit_bytes: "Transmitted traffic",
  requests: "Requests",
  errors: "Errors",
  tokens: "Tokens",
  input_tokens: "Input tokens",
  output_tokens: "Output tokens",
  quota: "Billing",
  cache_read_tokens: "Cache read tokens",
  cache_creation_tokens: "Cache write tokens",
  input_tokens_mean: "Mean input tokens per request",
  input_tokens_p95: "P95 input tokens per request",
  input_tokens_p99: "P99 input tokens per request",
  output_tokens_mean: "Mean output tokens per request",
  output_tokens_p95: "P95 output tokens per request",
  output_tokens_p99: "P99 output tokens per request",
  cache_read_tokens_mean: "Mean cache read tokens per request",
  cache_read_tokens_p95: "P95 cache read tokens per request",
  cache_read_tokens_p99: "P99 cache read tokens per request",
  cache_write_tokens_mean: "Mean cache write tokens per request",
  cache_write_tokens_p95: "P95 cache write tokens per request",
  cache_write_tokens_p99: "P99 cache write tokens per request",
  channel_key_tokens: "Key Token consumption",
  channel_key_official_cost: "Key consumption at official prices",
  channel_account_balance_decrease: "Supplier balance decrease",
  avg_latency_ms: "Average latency",
  p95_latency_ms: "P95 latency",
  avg_ttft_ms: "Average TTFT",
  avg_tps: "Throughput",
  success_rate: "Success rate",
  peak_concurrency: "Peak concurrency",
  active_requests: "Active requests",
  rpm: "RPM",
  tpm: "TPM",
  qps: "QPS",
};
export type PanelType = "timeseries" | "stat" | "table" | "sankey";
export type Dimension = "users" | "models" | "groups" | "channels" | "nodes";
export type MetricFilters = Partial<Record<Exclude<Dimension, "channels">, string[]>> & {
  channels?: number[];
};

export interface MetricTarget extends DataQuery {
  refId: string;
  metric: MetricName;
  filters?: MetricFilters;
  groupBy?: "user" | "model" | "group" | "channel" | "node" | "source" | "container";
  topN?: 5 | 10 | 20 | 50;
  hide?: boolean;
  instant?: boolean;
}

export interface DashboardPanel {
  id: number;
  type: PanelType;
  title: string;
  description?: string;
  subtitle?: string;
  pluginVersion?: string;
  transparent?: boolean;
  gridPos: { x: number; y: number; w: number; h: number };
  datasource: { type: "new-api"; uid: "new-api" };
  targets: MetricTarget[];
  options: Record<string, unknown>;
  fieldConfig: FieldConfigSource;
}

export interface DashboardVariable {
  name: string;
  type: "query" | "custom" | "constant" | "interval";
  label?: string;
  query: string;
  multi?: boolean;
  includeAll?: boolean;
  current?: { text: string | string[]; value: string | string[] };
  options?: Array<{ text: string; value: string; selected?: boolean }>;
}

export interface DashboardConfig {
  schemaVersion: 1;
  title: string;
  panels: DashboardPanel[];
  time: { from: string; to: string };
  refresh: string;
  templating: { list: DashboardVariable[] };
}

export interface DashboardEnvelope {
  revision: number;
  dashboard: DashboardConfig | null;
}

function dashboardFilterScope(filters?: MetricFilters): string {
  return JSON.stringify(
    Object.entries(filters ?? {})
      .filter(([, values]) => values?.length)
      .sort(([left], [right]) => left.localeCompare(right))
      .map(([dimension, values]) => [dimension, [...new Set(values?.map(String))].sort()]),
  );
}

function monitoringTotalScope(target: MetricTarget): string {
  return JSON.stringify([
    target.metric,
    Boolean(target.instant),
    dashboardFilterScope(target.filters),
  ]);
}

// Extend saved cache-hit panels without replacing their layout or user query choices.
export function withCacheHitPercentiles(dashboard: DashboardConfig): DashboardConfig {
  let changed = false;
  const panels = dashboard.panels.map((panel) => {
    if (panel.type !== "timeseries") return panel;
    const scopes = new Set(
      panel.targets.map((target) => `${monitoringTotalScope(target)}|${target.groupBy ?? ""}`),
    );
    const refIds = new Set(panel.targets.map((target) => target.refId));
    const additions: MetricTarget[] = [];
    let nextRef = 1;
    for (const target of panel.targets) {
      if (target.metric !== "monitor_cache_hit_percent" || target.hide) continue;
      const missing = (["monitor_cache_hit_p95_percent", "monitor_cache_hit_p99_percent"] as const)
        .map((metric) => ({ ...target, metric }))
        .filter(
          (candidate) =>
            !scopes.has(`${monitoringTotalScope(candidate)}|${candidate.groupBy ?? ""}`),
        );
      if (panel.targets.length + additions.length + missing.length > 16) continue;
      for (const candidate of missing) {
        while (refIds.has(`CACHE${nextRef}`)) nextRef++;
        const refId = `CACHE${nextRef++}`;
        additions.push({ ...candidate, refId });
        scopes.add(`${monitoringTotalScope(candidate)}|${candidate.groupBy ?? ""}`);
        refIds.add(refId);
      }
    }
    if (!additions.length) return panel;
    changed = true;
    return {
      ...panel,
      targets: [...panel.targets, ...additions],
      fieldConfig: {
        ...panel.fieldConfig,
        overrides: [
          ...(panel.fieldConfig?.overrides ?? []),
          ...additions.map((target) => ({
            matcher: { id: "byFrameRefID", options: target.refId },
            properties: [{ id: "custom.stacking", value: { mode: "none", group: "A" } }],
          })),
        ],
      },
    };
  });
  return changed ? { ...dashboard, panels } : dashboard;
}

// Request the aggregate from the metrics service: summing displayed node peaks
// or averaging their percentiles/percentages would change the metric's meaning.
export function withMonitoringTotals(dashboard: DashboardConfig): DashboardConfig {
  let changed = false;
  // Match the server's saved-layout limits; existing custom dashboards must
  // remain queryable and saveable when there is no room for another scope.
  const combinations = new Set(
    dashboard.panels.flatMap((panel) =>
      panel.targets.map(
        (target) => `${dashboardFilterScope(target.filters)}|${target.groupBy ?? ""}`,
      ),
    ),
  );
  const panels = dashboard.panels.map((panel) => {
    if (panel.type !== "timeseries" && panel.type !== "stat") return panel;
    const scopes = new Set(
      panel.targets.filter((target) => !target.groupBy).map(monitoringTotalScope),
    );
    const refIds = new Set(panel.targets.map((target) => target.refId));
    const totals: MetricTarget[] = [];
    let nextRef = 1;
    for (const target of panel.targets) {
      if (panel.targets.length + totals.length >= 16) break;
      if (
        target.hide ||
        !["node", "model", "container"].includes(target.groupBy ?? "") ||
        !isMonitoringMetric(target.metric) ||
        target.metric === "monitor_collector_up"
      )
        continue;
      const scope = monitoringTotalScope(target);
      if (scopes.has(scope)) continue;
      const combination = `${dashboardFilterScope(target.filters)}|`;
      if (combinations.size >= 32 && !combinations.has(combination)) continue;
      while (refIds.has(`TOTAL${nextRef}`)) nextRef++;
      const refId = `TOTAL${nextRef++}`;
      totals.push({ ...target, refId, groupBy: undefined });
      scopes.add(scope);
      combinations.add(combination);
      refIds.add(refId);
    }
    if (!totals.length) return panel;
    changed = true;
    return {
      ...panel,
      targets: [...panel.targets, ...totals],
      ...(panel.type === "timeseries"
        ? {
            fieldConfig: {
              ...panel.fieldConfig,
              overrides: [
                ...(panel.fieldConfig?.overrides ?? []),
                ...totals.map((target) => ({
                  matcher: { id: "byFrameRefID", options: target.refId },
                  properties: [{ id: "custom.stacking", value: { mode: "none", group: "A" } }],
                })),
              ],
            },
          }
        : {}),
    };
  });
  return changed ? { ...dashboard, panels } : dashboard;
}

export function createPanel(id: number, type: PanelType, title: string): DashboardPanel {
  return {
    id,
    type,
    title,
    gridPos: { x: 0, y: 0, w: type === "sankey" ? 24 : 12, h: type === "sankey" ? 14 : 9 },
    datasource: { type: "new-api", uid: "new-api" },
    targets: [{ refId: "A", metric: "avg_latency_ms" }],
    options:
      type === "sankey"
        ? {
            metric: "quota",
            dimensions: ["channel", "channel_key"],
            topNodeLimit: 10,
            overflowMode: "aggregate",
          }
        : {},
    fieldConfig: { defaults: {}, overrides: [] },
  };
}

// Keep existing panels intact on saved dashboards. New dashboards reserve a
// row below the original charts, keeping their IDs and summary cards stable.
export function withNetThroughputPanels(
  dashboard: DashboardConfig,
  position: "append" | "below-throughput" = "append",
): DashboardConfig {
  const existing = dashboard.panels.flatMap((panel) => panel.targets);
  const nodeScopes = new Set(
    existing
      .filter((target) => target.groupBy === "node" && !target.hide)
      .map((target) => dashboardFilterScope(target.filters)),
  );
  const ids = new Set(dashboard.panels.map((panel) => panel.id));
  const additions: DashboardPanel[] = [];
  const y =
    position === "append"
      ? Math.max(0, ...dashboard.panels.map(({ gridPos }) => gridPos.y + gridPos.h))
      : 40;
  if (y > 100_000) return dashboard;
  let nextId = 1;
  for (const direction of ["output", "input"] as const) {
    if (dashboard.panels.length + additions.length >= 48) break;
    const metric = `monitor_net_${direction}_tps` as const;
    if (existing.some((target) => target.metric === metric)) continue;
    const matches = (target: MetricTarget) =>
      target.metric === `monitor_${direction}_tps` && !target.hide && !target.instant;
    const source = dashboard.panels.find(
      (panel) => panel.type === "timeseries" && panel.targets.some(matches),
    );
    if (!source) continue;
    const targets: MetricTarget[] = source.targets
      .filter(matches)
      .map((target) => ({ ...target, metric }));
    // Reuse a permitted node scope, avoiding new permissions or extra filter
    // combinations on dashboards already at the query limit.
    const total = targets.find((target) => !target.groupBy);
    if (
      total &&
      targets.length < 16 &&
      nodeScopes.has(dashboardFilterScope(total.filters)) &&
      !targets.some((target) => target.groupBy === "node")
    ) {
      let ref = 1;
      while (targets.some((target) => target.refId === `NODE${ref}`)) ref++;
      targets.push({ ...total, refId: `NODE${ref}`, groupBy: "node" });
    }
    while (ids.has(nextId)) nextId++;
    additions.push({
      ...createPanel(nextId++, "timeseries", i18n.t(metricLabels[metric])),
      description:
        direction === "input"
          ? i18n.t("Input tokens per second excluding cache reads and writes.")
          : i18n.t("Generated tokens per second. Output tokens already exclude the input cache."),
      gridPos: { x: additions.length * 12, y, w: 12, h: 8 },
      targets,
      options: { legend: { displayMode: "table", placement: "bottom", calcs: ["lastNotNull"] } },
      fieldConfig: {
        defaults: { min: 0, noValue: "—", custom: { spanNulls: false } },
        overrides: [],
      },
    });
  }
  if (!additions.length) return dashboard;
  const panels = dashboard.panels.map((panel) =>
    position === "below-throughput" && panel.gridPos.y >= y
      ? { ...panel, gridPos: { ...panel.gridPos, y: panel.gridPos.y + 8 } }
      : panel,
  );
  return { ...dashboard, panels: [...panels, ...additions] };
}

// Shared by new dashboards and the explicit, revision-checked append migration.
// Existing panel IDs, filters, options and positions are never rewritten here.
export function createAnalyticsPanels(
  firstId: number,
  startY: number,
  translate: (key: string) => string = (key) => i18n.t(key),
): DashboardPanel[] {
  const definitions: Array<{
    title: string;
    type: Exclude<PanelType, "sankey">;
    metrics: MetricName[];
    groupBy?: MetricTarget["groupBy"];
    topN?: MetricTarget["topN"];
  }> = [
    {
      title: "Financial summary",
      type: "stat",
      metrics: ["consumed_revenue_cny", "consumed_upstream_cost_cny", "consumed_gross_profit_cny"],
    },
    {
      title: "Cost coverage",
      type: "stat",
      metrics: [
        "consumed_cost_coverage_percent",
        "consumed_cost_actual_requests",
        "consumed_cost_estimated_requests",
        "consumed_cost_unrecorded_requests",
        "consumed_covered_revenue_cny",
        "consumed_gross_margin_percent",
      ],
    },
    {
      title: "Model Call Analytics",
      type: "table",
      metrics: ["consumed_requests"],
      groupBy: "model",
    },
    { title: "Call sources", type: "table", metrics: ["consumed_requests"], groupBy: "source" },
    {
      title: "Call source trend",
      type: "timeseries",
      metrics: ["consumed_requests"],
      groupBy: "source",
    },
    {
      title: "User Analytics",
      type: "table",
      metrics: ["consumed_revenue_cny"],
      groupBy: "user",
      topN: 10,
    },
    {
      title: "User usage trend",
      type: "timeseries",
      metrics: ["consumed_revenue_cny"],
      groupBy: "user",
      topN: 10,
    },
    {
      title: "Cost efficiency",
      type: "stat",
      metrics: [
        "consumed_mean_billed_cny",
        "consumed_mean_tokens",
        "consumed_cache_read_tokens",
        "consumed_cache_write_tokens",
      ],
    },
    {
      title: "Usage per request",
      type: "timeseries",
      metrics: ["consumed_mean_billed_cny"],
      groupBy: "model",
    },
  ];
  return definitions.map((definition, index) => {
    let options: Record<string, unknown> = {
      legend: { displayMode: "list", placement: "bottom", showLegend: true },
    };
    if (definition.type === "stat")
      options = {
        reduceOptions: { calcs: ["last"], values: false },
        graphMode: "none",
        colorMode: "value",
        text: { valueSize: 24 },
      };
    if (definition.type === "table")
      options = { cellHeight: "sm", showHeader: true, enablePagination: false };
    return {
      ...createPanel(firstId + index, definition.type, translate(definition.title)),
      description: translate(
        "Hourly billing reports. Cost and profit cover recorded costs only; unknown values remain unavailable.",
      ),
      gridPos: {
        x: (index % 2) * 12,
        y: startY + Math.floor(index / 2) * 8,
        w: index === 8 ? 24 : 12,
        h: 8,
      },
      targets: definition.metrics.map((metric, targetIndex) => ({
        refId: String.fromCharCode(65 + targetIndex),
        metric,
        instant: definition.type !== "timeseries",
        ...(definition.groupBy ? { groupBy: definition.groupBy } : {}),
        ...(definition.topN ? { topN: definition.topN } : {}),
      })),
      options,
      fieldConfig: {
        defaults: {
          noValue: "—",
          custom: { spanNulls: false },
          ...(definition.type === "stat"
            ? { color: { mode: "fixed" as const, fixedColor: "blue" } }
            : {}),
        },
        overrides: [],
      },
    };
  });
}

export function isChannelKeyReport(targets: MetricTarget[]): boolean {
  return (
    targets.length === channelKeyMetricNames.length &&
    channelKeyMetricNames.every((metric) => targets.some((target) => target.metric === metric)) &&
    targets.every(
      (target) =>
        target.instant &&
        !target.hide &&
        target.groupBy === targets[0].groupBy &&
        dashboardFilterScope(target.filters) === dashboardFilterScope(targets[0].filters),
    )
  );
}

function channelKeyReportPanel(
  targets: MetricTarget[],
  gridPos: DashboardPanel["gridPos"],
): DashboardPanel {
  return {
    ...createPanel(31, "table", i18n.t("Channel Key consumption")),
    description: i18n.t(
      "Keys with matching balance readings share one row. Tokens and official costs are added together, and the balance decrease is counted once. Each share uses the channel total for that metric.",
    ),
    gridPos,
    targets: targets.map((target, index) => ({ ...target, refId: ["A", "B", "C"][index] })),
    options: {
      cellHeight: "sm",
      showHeader: true,
      enablePagination: false,
      frozenColumns: { left: 1 },
    },
    fieldConfig: { defaults: { noValue: "—" }, overrides: [] },
  };
}

// Upgrade the three original summary tables on load. Leave custom comparisons,
// hidden series and mismatched scopes intact. No server write until the user saves.
export function withChannelKeyReport(dashboard: DashboardConfig): DashboardConfig {
  const originals = dashboard.panels
    .filter(
      (panel) =>
        panel.type === "table" &&
        panel.targets.length === 1 &&
        channelKeyMetricNames[panel.id - 31] === panel.targets[0].metric,
    )
    .sort((a, b) => a.id - b.id);
  const targets = originals.map((panel) => panel.targets[0]);
  if (!isChannelKeyReport(targets)) return dashboard;

  const others = dashboard.panels.filter((panel) => !originals.includes(panel));
  const [first, second, third] = originals.map((panel) => panel.gridPos);
  const x = Math.min(first.x, second.x);
  const y = Math.min(first.y, second.y);
  const w = Math.min(24 - x, Math.max(12, first.x + first.w - x, second.x + second.w - x));
  const h = Math.max(first.h, second.h, 8);
  const neighbors = others.filter(
    ({ gridPos: p }) => p.x < x + w && p.x + p.w > x && p.y < y + h && p.y + p.h > y,
  );
  // On compact dashboards an adjacent table can use the vacated balance
  // slot. Never move a chart or overwrite a custom layout that doesn't fit.
  const spare = neighbors[0];
  const canSwap =
    neighbors.length === 1 &&
    spare.type === "table" &&
    spare.gridPos.w <= third.w &&
    spare.gridPos.h <= third.h &&
    third.y >= y + h;
  const canFit = w >= 12 && first.y === second.y && (neighbors.length === 0 || canSwap);
  const end = Math.max(...dashboard.panels.map(({ gridPos: p }) => p.y + p.h));
  if (!canFit && end > 100000) return dashboard;
  const report = channelKeyReportPanel(
    targets,
    canFit ? { x, y, w, h } : { x: 0, y: end, w: 24, h: 8 },
  );
  const compactFullRow = canFit && !neighbors.length && third.w === 24 && third.y === y + h;
  const panels = dashboard.panels
    .filter((panel) => !originals.slice(1).includes(panel))
    .map((panel) => {
      if (panel === originals[0]) return report;
      if (canFit && canSwap && panel === spare) return { ...panel, gridPos: third };
      if (compactFullRow && panel.gridPos.y >= third.y + third.h) {
        return { ...panel, gridPos: { ...panel.gridPos, y: panel.gridPos.y - third.h } };
      }
      return panel;
    });
  return { ...dashboard, panels };
}

// Only extend existing monitoring layouts. Reuse their node visibility and
// filters, never grant node access or overwrite a user's customized panels.
export function withLedgerHealthPanels(dashboard: DashboardConfig): DashboardConfig {
  const source = dashboard.panels.find(
    (panel) =>
      panel.type === "timeseries" &&
      panel.targets.some(
        (target) => target.metric === "monitor_collector_up" && !target.hide && !target.instant,
      ),
  );
  if (!source) return dashboard;
  const scope = source.targets.find(
    (t) => t.metric === "monitor_collector_up" && !t.hide && !t.instant,
  );
  if (!scope || (scope.groupBy && scope.groupBy !== "node")) return dashboard;
  const existing = new Set(dashboard.panels.flatMap((p) => p.targets.map((t) => t.metric)));
  const metrics = [
    "monitor_ledger_queue_p95_ms",
    "monitor_ledger_transaction_p95_ms",
    "monitor_ledger_account_lock_p95_ms",
    "monitor_cpu_steal_percent",
  ] as const;
  const missing = metrics.filter((m) => !existing.has(m));
  if (!missing.length || dashboard.panels.length + missing.length > 48) return dashboard;
  const y = Math.max(0, ...dashboard.panels.map(({ gridPos }) => gridPos.y + gridPos.h));
  if (y > 100_000) return dashboard;
  const ids = new Set(dashboard.panels.map((p) => p.id));
  let id = 1;
  const additions = missing.map((metric, i) => {
    while (ids.has(id)) id++;
    const width = 24 / missing.length;
    return {
      ...createPanel(id++, "timeseries", i18n.t(metricLabels[metric])),
      gridPos: { x: i * width, y, w: width, h: 8 },
      targets: [{ ...scope, refId: "A", metric }],
      description: i18n.t("Node-wide metrics; model and channel filters do not apply."),
    };
  });
  return withMonitoringTotals({ ...dashboard, panels: [...dashboard.panels, ...additions] });
}

export function createDashboard(
  title: string,
  canReadChannels = false,
  canReadNodes = false,
): DashboardConfig {
  const summaryMetrics = [
    "monitor_active_requests",
    "monitor_requests_rate",
    "monitor_success_rate",
    "monitor_latency_p95_ms",
    "monitor_ttft_p95_ms",
    "monitor_output_tps",
    "monitor_input_tokens",
    "monitor_output_tokens",
    "ledger_billed_cny",
  ] as const;
  const panels: DashboardPanel[] = summaryMetrics.map((metric, index) => ({
    ...createPanel(index + 1, "stat", i18n.t(metricLabels[metric])),
    ...(isNodeWideMetric(metric)
      ? { description: i18n.t("Node-wide metrics; model and channel filters do not apply.") }
      : {}),
    gridPos:
      index < 6 ? { x: index * 4, y: 0, w: 4, h: 4 } : { x: (index - 6) * 8, y: 4, w: 8, h: 4 },
    targets: [{ refId: "A", metric, instant: true }],
    options: {
      reduceOptions: { calcs: ["last"], values: false },
      graphMode: "none",
      colorMode: "value",
    },
    fieldConfig: {
      defaults: {
        color: {
          mode: "fixed",
          fixedColor: [
            "green",
            "blue",
            "green",
            "purple",
            "blue",
            "green",
            "blue",
            "purple",
            "green",
          ][index],
        },
        noValue: "—",
        ...(metric === "ledger_billed_cny" ? { decimals: 4 } : {}),
      },
      overrides: [],
    },
  }));
  const monitoringPanels: Array<{
    title: string;
    metrics: MetricName[];
    model?: boolean;
    throughput?: boolean;
    resource?: boolean;
    description?: string;
  }> = [
    { title: "Concurrency", metrics: ["monitor_active_requests"] },
    { title: "Completed requests per second", metrics: ["monitor_requests_rate"], model: true },
    { title: "Success rate", metrics: ["monitor_success_rate"] },
    { title: "Upstream attempts per second", metrics: ["monitor_upstream_attempts_rate"] },
    { title: "Latency", metrics: ["monitor_latency_mean_ms", "monitor_latency_p95_ms"] },
    { title: "First token latency", metrics: ["monitor_ttft_mean_ms", "monitor_ttft_p95_ms"] },
    {
      title: "Output throughput",
      metrics: ["monitor_output_tps"],
      throughput: true,
      description:
        "Aggregate and per-model output tokens per second. Legend values show the last available sample in the selected range.",
    },
    {
      title: "Input throughput",
      metrics: ["monitor_input_tps"],
      throughput: true,
      description:
        "Aggregate and per-model input tokens per second, including cached tokens. Legend values show the last available sample in the selected range.",
    },
    {
      title: "Billing per minute",
      metrics: ["monitor_billing_cny_per_minute"],
      description:
        "Billing rates are estimated from monitoring samples; cumulative billing uses ledger records.",
    },
    { title: "Collector status", metrics: ["monitor_collector_up"] },
    {
      title: "CPU cores used",
      metrics: ["monitor_container_cpu_cores"],
      resource: true,
      description:
        "Per-node totals and individual container CPU usage. Model and channel filters do not apply. Legend values show the last available sample in the selected range.",
    },
    {
      title: "Memory usage",
      metrics: ["monitor_container_memory_working_set_bytes"],
      resource: true,
      description:
        "Per-node totals and individual container memory working sets, excluding inactive file cache. Model and channel filters do not apply. Legend values show the last available sample in the selected range.",
    },
    {
      title: "Cache throughput",
      metrics: ["monitor_cache_read_tps", "monitor_cache_write_tps"],
      throughput: true,
      description:
        "Aggregate and per-model cache read and write tokens per second. Cache writes are split by cache duration; cached tokens are already included in input. Legend values show the last available sample in the selected range.",
    },
    {
      title: "Cache hit rate",
      metrics: [
        "monitor_cache_hit_percent",
        "monitor_cache_hit_p95_percent",
        "monitor_cache_hit_p99_percent",
      ],
      description:
        "Token-weighted hit rate and per-request P95/P99. Percentiles use merged request distributions; missing usage is excluded and earlier history cannot be reconstructed.",
    },
    { title: "Async tasks per second", metrics: ["monitor_tasks_rate"] },
    {
      title: "Network transfer rate",
      metrics: [
        "monitor_network_receive_bytes_per_second",
        "monitor_network_transmit_bytes_per_second",
      ],
    },
  ];
  for (const [index, panel] of monitoringPanels.entries()) {
    panels.push({
      ...createPanel(index + 10, "timeseries", i18n.t(panel.title)),
      ...(panel.metrics.some(isNodeWideMetric)
        ? { description: i18n.t("Node-wide metrics; model and channel filters do not apply.") }
        : {}),
      ...(panel.description
        ? {
            description: i18n.t(
              panel.resource && !canReadNodes
                ? "Node-wide metrics; model and channel filters do not apply."
                : panel.description,
            ),
          }
        : {}),
      gridPos: { x: (index % 2) * 12, y: 8 + Math.floor(index / 2) * 8, w: 12, h: 8 },
      targets: panel.metrics.flatMap((metric, targetIndex): MetricTarget[] => {
        if (panel.resource) {
          return canReadNodes
            ? [
                { refId: "A", metric, groupBy: "node" },
                { refId: "B", metric, groupBy: "container" },
              ]
            : [{ refId: "A", metric }];
        }
        if (panel.throughput) {
          return [
            { refId: String.fromCharCode(65 + targetIndex * 2), metric },
            { refId: String.fromCharCode(66 + targetIndex * 2), metric, groupBy: "model" },
          ];
        }
        let groupBy: MetricTarget["groupBy"];
        if (panel.model) groupBy = "model";
        else if (canReadNodes) groupBy = "node";
        return [
          { refId: String.fromCharCode(65 + targetIndex), metric, ...(groupBy ? { groupBy } : {}) },
        ];
      }),
      ...(panel.throughput || panel.resource
        ? {
            options: {
              legend: { displayMode: "table", placement: "bottom", calcs: ["lastNotNull"] },
            },
          }
        : {}),
      fieldConfig: {
        defaults: {
          ...(panel.metrics.includes("monitor_billing_cny_per_minute") ? {} : { min: 0 }),
          noValue: "—",
          custom: { spanNulls: false },
        },
        overrides: [],
      },
    });
  }
  panels.push({
    ...createPanel(26, "stat", i18n.t("Network traffic")),
    description: i18n.t("Node-wide metrics; model and channel filters do not apply."),
    gridPos: { x: 0, y: 72, w: 24, h: 4 },
    targets: (["monitor_network_receive_bytes", "monitor_network_transmit_bytes"] as const).map(
      (metric, index) => ({
        refId: String.fromCharCode(65 + index),
        metric,
        instant: true,
        ...(canReadNodes ? { groupBy: "node" as const } : {}),
      }),
    ),
    options: {
      reduceOptions: { calcs: ["last"], values: false },
      graphMode: "none",
      colorMode: "value",
    },
    fieldConfig: { defaults: { noValue: "—" }, overrides: [] },
  });
  for (const [index, [kind, label]] of (
    [
      ["input", "Input tokens per request"],
      ["output", "Output tokens per request"],
      ["cache_read", "Cache read tokens per request"],
      ["cache_write", "Cache write tokens per request"],
    ] as const
  ).entries()) {
    panels.push({
      ...createPanel(index + 27, "timeseries", i18n.t(label)),
      description: i18n.t(
        "Collected completed requests per time bucket; no historical backfill. Mean uses recorded usage; P95/P99 are merged histogram estimates. Input includes cache; absent cache fields count as zero. Missing, estimated or synthetic usage, Realtime sessions and async tasks are excluded.",
      ),
      gridPos: { x: (index % 2) * 12, y: 76 + Math.floor(index / 2) * 8, w: 12, h: 8 },
      targets: [
        { refId: "A", metric: `${kind}_tokens_mean` },
        { refId: "B", metric: `${kind}_tokens_p95` },
        { refId: "C", metric: `${kind}_tokens_p99` },
      ],
      fieldConfig: { defaults: { unit: "short", min: 0 }, overrides: [] },
    });
  }
  if (canReadChannels) {
    panels.push(
      channelKeyReportPanel(
        channelKeyMetricNames.map((metric) => ({ refId: "", metric, instant: true })),
        { x: 0, y: 92, w: 24, h: 8 },
      ),
    );
  }
  const dashboard = withMonitoringTotals({
    schemaVersion: 1,
    title,
    time: { from: "now-6h", to: "now" },
    refresh: "",
    templating: {
      list: [
        ["users", "User"],
        ["models", "Model"],
        ["groups", "Group"],
        ["channels", "Channel"],
        ["nodes", "Node"],
      ].map(([name, label]) => ({
        name,
        label,
        type: "query",
        query: name,
        multi: true,
        includeAll: true,
        current: { value: "$__all", text: i18n.t("All") },
      })),
    },
    panels: [
      ...panels,
      ...createAnalyticsPanels(
        34,
        Math.max(...panels.map((panel) => panel.gridPos.y + panel.gridPos.h)),
      ),
    ],
  });
  return withLedgerHealthPanels(withNetThroughputPanels(dashboard, "below-throughput"));
}
