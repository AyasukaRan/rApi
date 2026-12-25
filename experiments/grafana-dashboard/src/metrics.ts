import { metricNames, type MetricName, type MetricTarget } from "./dashboard-config";

export interface MetricPoint {
  ts: number;
  value: number | null;
  partial_value?: number;
  unconfirmed_count?: number;
  confirmed_free_count?: number;
  estimated_count?: number;
  external_usage?: number;
  external_upper_bound?: boolean;
}
export interface MetricSeries {
  refId: string;
  metric: MetricName;
  labels: Record<string, string>;
  points: MetricPoint[];
  target_history?: Array<[number, number]>;
  window_costs?: Array<[number, number]>;
  actual_history?: Array<[from: number, to: number, share: number]>;
}
export interface MetricCoverage {
  refId: string;
  metric: MetricName;
  source:
    | "logs"
    | "quota_data"
    | "perf_metrics"
    | "request_observations"
    | "channel_history"
    | "prometheus"
    | "unavailable";
  status: "ok" | "partial" | "unavailable";
  reason?: string;
  effective_interval_ms: number;
  unit: string;
  observed_from?: number;
  observed_until?: number;
  snapshot_from?: number;
  snapshot_to?: number;
  snapshot_computed_at?: number;
  channel_id?: number;
  channel?: string;
}

export const metricCoverageLabels: Record<string, string> = {
  dashboard_source_preparing: "Loading...",
  ledger_snapshot:
    "Billing totals use synchronized ledger records; recent unsynced requests are not included.",
  ledger_scope_unavailable:
    "Billing ledger totals do not support the selected query mode or grouping.",
  ledger_snapshot_unavailable: "Billing ledger totals are temporarily unavailable.",
  ledger_snapshot_pending: "Billing ledger totals are being prepared.",
  ledger_snapshot_stale:
    "Billing ledger totals are delayed; the latest available snapshot is shown.",
  consumed_report_hourly: "Billing reports use hourly aggregates.",
  consumed_report_scope_unavailable:
    "These reports support all users or one user. Clear the other dashboard filters to view them.",
  consumed_report_pending: "Billing reports are being prepared.",
  consumed_report_unavailable: "Billing reports are temporarily unavailable.",
  consumed_report_limit: "Business query limit exceeded. Reduce the time range or grouping.",
  consumed_report_finance_unavailable: "Financial data is temporarily unavailable.",
  consumed_report_cost_partial: "Cost and profit include only requests with recorded costs.",
  consumed_report_cost_unrecorded: "Not recorded",
  dashboard_source_unavailable: "Monitoring data is temporarily unavailable.",
  monitoring_source_unavailable: "Monitoring data is temporarily unavailable.",
  monitoring_history_preparing: "Historical monitoring is being prepared.",
  monitoring_history_snapshot: "Historical monitoring uses a background snapshot.",
  monitoring_dimensions_unavailable: "Monitoring does not support the selected filters.",
  monitoring_no_samples: "No monitoring samples are available.",
  monitoring_partial_range: "Monitoring covers only part of the selected time range.",
  monitoring_cache_hit_distribution:
    "Cache hit percentiles are estimated from merged per-request histograms; missing, invalid and estimated usage is excluded.",
  monitoring_cache_hit_partial:
    "Cache hit percentiles cover only observed requests; some nodes, time periods or queued samples are missing.",
  monitoring_peak_envelope:
    "Concurrency trends retain prominent sampled peaks and valleys; peaks between samples cannot be reconstructed.",
  prometheus_sampled: "Metrics are sampled from the monitored nodes.",
  business_source_index_preparing:
    "Business log index is being prepared. Existing requests are unaffected.",
  business_query_limit: "Business query limit exceeded. Reduce the time range or grouping.",
  completed_log_records_include_retry_attempts: "Historical logs include retry attempts.",
  request_observation_dimensions_not_recorded: "These dimensions were not recorded.",
  node_dimension_not_recorded: "These dimensions were not recorded.",
  performance_dimensions_not_recorded: "These dimensions were not recorded.",
  hourly_complete_buckets_only: "Only complete hourly buckets are available.",
  logged_duration_rounded_to_seconds: "Recorded durations have one-second precision.",
  observed_since_collection_started:
    "Only data collected after monitoring was enabled is available.",
  concurrency_sampled_1s: "Concurrency is sampled every second.",
  observation_queue_dropped: "Some monitoring samples were dropped.",
  latency_histogram_limit: "Latency exceeds the measurable range.",
  reported_request_token_usage:
    "Reported request usage only; missing and estimated usage is excluded. Quantiles are estimated from merged token buckets.",
  channel_read_required: "You do not have permission to perform this action.",
  channel_key_single_channel_required: "Select exactly one channel to view key consumption.",
  channel_key_scope_unsupported: "Key consumption supports only the channel filter.",
  channel_key_scope_limit: "Select fewer channels or a shorter time range to view key usage.",
  channel_key_aggregation_pending: "Key consumption is being prepared.",
  channel_key_aggregation_failed: "Key usage statistics are temporarily unavailable.",
  channel_key_recorded_usage:
    "Retained, synced request logs only; channel tests and in-flight requests are excluded.",
  channel_key_official_price_unavailable:
    "Official-price consumption is unavailable for this channel or usage.",
  channel_key_official_reference:
    "Reference consumption at official prices; not actual supplier charges.",
  channel_account_balance_observations:
    "Decreases between valid balance readings. Matching histories are grouped; recharge and missing readings break the series.",
  channel_key_identity_unknown: "Some records cannot be assigned to a known key.",
  channel_balance_shared_inference:
    "Matching balance changes imply shared accounts. Original-currency decreases are converted to RMB at the current exchange rate; only complete observation intervals are included.",
  channel_balance_observations_missing: "Not enough consecutive balance readings are available.",
  node_observations_incomplete: "Some node observations are missing.",
  business_nodes_unavailable: "Some business data sources are unavailable.",
  business_source_unpartitioned: "This shared data source cannot separate node data.",
  business_sources_invalid: "Business data source ownership is invalid.",
  business_currency_units_mismatch: "Business data sources use incompatible billing units.",
  no_request_observations: "No monitoring samples are available.",
  no_records: "No data available",
};
export interface MetricBatch {
  complete?: boolean;
  from: number;
  to: number;
  series: MetricSeries[];
  coverage: MetricCoverage[];
  removed_series?: Array<Omit<MetricSeries, "points">>;
  removed_points?: Array<Omit<MetricSeries, "points"> & { timestamps: number[] }>;
}
export interface MetricQueryRequest {
  from: number;
  to: number;
  interval_ms: number;
  queries: MetricTarget[];
  calendar_day_timezone?: string;
  rolling?: boolean;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function parseSeries(value: unknown, removed = false): MetricSeries {
  if (
    !isRecord(value) ||
    typeof value.refId !== "string" ||
    !metricNames.includes(value.metric as MetricName) ||
    !isRecord(value.labels)
  )
    throw new Error("Invalid metric series");
  if (Object.values(value.labels).some((label) => typeof label !== "string"))
    throw new Error("Invalid metric labels");
  const points = removed ? [] : value.points;
  if (!Array.isArray(points) || points.length > 10000) throw new Error("Invalid metric points");
  const unique = new Map<number, MetricPoint>();
  const histories: Pick<MetricSeries, "target_history" | "window_costs"> = {};
  for (const kind of ["target_history", "window_costs"] as const) {
    const source = value[kind];
    if (source === undefined) continue;
    if (
      value.metric !== "channel_key_official_cost" ||
      !Array.isArray(source) ||
      source.length > 10000
    )
      throw new Error("Invalid routing history");
    const points: Array<[number, number]> = [];
    let last = -1;
    for (const row of source) {
      if (
        !Array.isArray(row) ||
        row.length !== 2 ||
        !Number.isSafeInteger(row[0]) ||
        row[0] <= last ||
        !Number.isFinite(row[1]) ||
        (kind === "target_history" ? row[1] < 0 || row[1] > 100 : row[1] <= 0)
      )
        throw new Error("Invalid routing history");
      points.push([row[0], row[1]]);
      last = row[0];
    }
    histories[kind] = points;
  }
  let actual: MetricSeries["actual_history"];
  if (value.actual_history !== undefined) {
    if (
      value.metric !== "channel_key_official_cost" ||
      !Array.isArray(value.actual_history) ||
      value.actual_history.length > 10000
    )
      throw new Error("Invalid site share history");
    actual = [];
    let until = 0;
    for (const row of value.actual_history) {
      if (
        !Array.isArray(row) ||
        row.length !== 3 ||
        !Number.isSafeInteger(row[0]) ||
        !Number.isSafeInteger(row[1]) ||
        row[0] < until ||
        row[0] >= row[1] ||
        !Number.isFinite(row[2]) ||
        row[2] < 0 ||
        row[2] > 100
      )
        throw new Error("Invalid site share history");
      actual.push([row[0], row[1], row[2]]);
      until = row[1];
    }
  }
  for (const point of points) {
    if (
      !isRecord(point) ||
      !Number.isSafeInteger(point.ts) ||
      Number(point.ts) < 0 ||
      (point.value !== null && (typeof point.value !== "number" || !Number.isFinite(point.value)))
    )
      throw new Error("Invalid metric point");
    if (
      (point.unconfirmed_count !== undefined &&
        (point.value !== null ||
          !Number.isSafeInteger(point.unconfirmed_count) ||
          Number(point.unconfirmed_count) <= 0)) ||
      (point.partial_value !== undefined &&
        (point.value !== null ||
          point.unconfirmed_count === undefined ||
          typeof point.partial_value !== "number" ||
          !Number.isFinite(point.partial_value) ||
          point.partial_value < 0))
    )
      throw new Error("Invalid metric point");
    if (
      (point.estimated_count !== undefined &&
        (!Number.isSafeInteger(point.estimated_count) ||
          Number(point.estimated_count) < 1 ||
          Number(point.estimated_count) > Number(point.unconfirmed_count ?? 0))) ||
      (point.confirmed_free_count !== undefined &&
        (!Number.isSafeInteger(point.confirmed_free_count) ||
          Number(point.confirmed_free_count) < 1)) ||
      (point.external_usage !== undefined &&
        (value.metric !== "channel_account_balance_decrease" ||
          point.value === null ||
          !Number.isFinite(point.external_usage) ||
          Number(point.external_usage) < 0)) ||
      (point.external_upper_bound !== undefined &&
        (typeof point.external_upper_bound !== "boolean" || point.external_usage === undefined))
    )
      throw new Error("Invalid metric point");
    unique.set(Number(point.ts), {
      ts: Number(point.ts),
      value: point.value as number | null,
      ...(point.partial_value !== undefined
        ? { partial_value: point.partial_value as number }
        : {}),
      ...(point.unconfirmed_count !== undefined
        ? { unconfirmed_count: point.unconfirmed_count as number }
        : {}),
      ...(point.estimated_count !== undefined
        ? { estimated_count: Number(point.estimated_count) }
        : {}),
      ...(point.confirmed_free_count !== undefined
        ? { confirmed_free_count: Number(point.confirmed_free_count) }
        : {}),
      ...(point.external_usage !== undefined
        ? { external_usage: Number(point.external_usage) }
        : {}),
      ...(point.external_upper_bound === true ? { external_upper_bound: true } : {}),
    });
  }
  return {
    refId: value.refId,
    metric: value.metric as MetricName,
    labels: value.labels as Record<string, string>,
    ...histories,
    ...(actual ? { actual_history: actual } : {}),
    points: [...unique.values()].sort((a, b) => a.ts - b.ts),
  };
}

export function parseMetricBatch(value: unknown): MetricBatch {
  if (
    !isRecord(value) ||
    !Number.isSafeInteger(value.from) ||
    !Number.isSafeInteger(value.to) ||
    Number(value.from) >= Number(value.to) ||
    !Array.isArray(value.series) ||
    value.series.length > 10000 ||
    !Array.isArray(value.coverage) ||
    (value.complete !== undefined && typeof value.complete !== "boolean")
  )
    throw new Error("Invalid metric response");
  const coverage: MetricCoverage[] = value.coverage.map((entry) => {
    if (
      !isRecord(entry) ||
      typeof entry.refId !== "string" ||
      !metricNames.includes(entry.metric as MetricName) ||
      ![
        "logs",
        "quota_data",
        "perf_metrics",
        "request_observations",
        "channel_history",
        "prometheus",
        "unavailable",
      ].includes(String(entry.source)) ||
      !["ok", "partial", "unavailable"].includes(String(entry.status)) ||
      typeof entry.unit !== "string" ||
      typeof entry.effective_interval_ms !== "number" ||
      !Number.isFinite(entry.effective_interval_ms) ||
      entry.effective_interval_ms < 0 ||
      (entry.reason !== undefined && typeof entry.reason !== "string") ||
      (entry.channel_id !== undefined &&
        (!Number.isSafeInteger(entry.channel_id) || Number(entry.channel_id) <= 0)) ||
      (entry.channel !== undefined && typeof entry.channel !== "string")
    )
      throw new Error("Invalid metric coverage");
    if (entry.observed_from !== undefined || entry.observed_until !== undefined) {
      if (
        !Number.isSafeInteger(entry.observed_from) ||
        !Number.isSafeInteger(entry.observed_until) ||
        Number(entry.observed_from) < Math.max(0, Number(value.from)) ||
        Number(entry.observed_until) > Math.min(8640000000000000, Number(value.to)) ||
        Number(entry.observed_from) >= Number(entry.observed_until)
      )
        throw new Error("Invalid metric observation window");
    }
    if (
      entry.metric === "ledger_billed_cny" &&
      entry.status === "unavailable" &&
      [
        "ledger_snapshot_pending",
        "ledger_snapshot_unavailable",
        "ledger_scope_unavailable",
      ].includes(String(entry.reason)) &&
      entry.snapshot_computed_at === undefined
    ) {
      // Older servers sent the requested window before the ledger snapshot was ready.
      const unavailable = { ...entry };
      delete unavailable.snapshot_from;
      delete unavailable.snapshot_to;
      return unavailable as unknown as MetricCoverage;
    }
    if (
      entry.snapshot_from !== undefined ||
      entry.snapshot_to !== undefined ||
      entry.snapshot_computed_at !== undefined
    ) {
      if (
        !Number.isSafeInteger(entry.snapshot_from) ||
        !Number.isSafeInteger(entry.snapshot_to) ||
        !Number.isSafeInteger(entry.snapshot_computed_at) ||
        Number(entry.snapshot_from) <= 0 ||
        Number(entry.snapshot_from) >= Number(entry.snapshot_to) ||
        Number(entry.snapshot_to) - Number(entry.snapshot_from) > 31 * 86400_000 ||
        Number(entry.snapshot_computed_at) < Number(entry.snapshot_from) ||
        Number(entry.snapshot_computed_at) > 8640000000000000
      )
        throw new Error("Invalid metric snapshot window");
    }
    return entry as unknown as MetricCoverage;
  });
  if (value.removed_series !== undefined && !Array.isArray(value.removed_series))
    throw new Error("Invalid removed series");
  if (
    value.removed_points !== undefined &&
    (!Array.isArray(value.removed_points) || value.removed_points.length > 2048)
  )
    throw new Error("Invalid removed points");
  let removedCount = 0;
  const removedPoints = (value.removed_points as unknown[] | undefined)?.map((item) => {
    if (!isRecord(item) || !Array.isArray(item.timestamps) || item.timestamps.length > 10000)
      throw new Error("Invalid removed points");
    removedCount += item.timestamps.length;
    if (removedCount > 50000) throw new Error("Invalid removed points");
    const identity = parseSeries(item, true);
    let previous = -1;
    for (const timestamp of item.timestamps) {
      if (
        !Number.isSafeInteger(timestamp) ||
        timestamp < Math.max(0, Number(value.from)) ||
        timestamp >= Number(value.to) ||
        timestamp <= previous
      )
        throw new Error("Invalid removed points");
      previous = timestamp;
    }
    return {
      refId: identity.refId,
      metric: identity.metric,
      labels: identity.labels,
      timestamps: item.timestamps as number[],
    };
  });
  return {
    from: Number(value.from),
    to: Number(value.to),
    ...(value.complete === undefined ? {} : { complete: value.complete as boolean }),
    coverage,
    series: value.series.map((item) => parseSeries(item)),
    removed_series: (value.removed_series as unknown[] | undefined)?.map((item) =>
      parseSeries(item, true),
    ),
    removed_points: removedPoints,
  };
}

export function metricSeriesKey(series: Pick<MetricSeries, "refId" | "metric" | "labels">): string {
  return JSON.stringify([
    series.refId,
    series.metric,
    Object.entries(series.labels).sort(([a], [b]) => a.localeCompare(b)),
  ]);
}

// A new snapshot replaces state; deltas replace matching timestamps without inventing values for gaps.
export function mergeMetricBatch(
  current: MetricBatch | undefined,
  incoming: MetricBatch,
  snapshot: boolean,
): MetricBatch {
  const series = new Map(
    (snapshot ? [] : (current?.series ?? [])).map((entry) => [metricSeriesKey(entry), entry]),
  );
  for (const removed of incoming.removed_series ?? []) series.delete(metricSeriesKey(removed));
  for (const removed of incoming.removed_points ?? []) {
    const key = metricSeriesKey(removed);
    const entry = series.get(key);
    if (!entry) continue;
    const timestamps = new Set(removed.timestamps);
    series.set(key, {
      ...entry,
      points: entry.points.filter((point) => !timestamps.has(point.ts)),
    });
  }
  for (const entry of incoming.series) {
    const key = metricSeriesKey(entry);
    const points = new Map((series.get(key)?.points ?? []).map((point) => [point.ts, point]));
    for (const point of entry.points) points.set(point.ts, point);
    series.set(key, { ...entry, points: [...points.values()].sort((a, b) => a.ts - b.ts) });
  }
  return {
    from: incoming.from,
    to: incoming.to,
    ...(incoming.complete === undefined ? {} : { complete: incoming.complete }),
    coverage: incoming.coverage,
    series: [...series.values()].map((entry) => ({
      ...entry,
      ...(entry.target_history
        ? {
            target_history: entry.target_history.filter(
              ([ts]) => ts >= incoming.from && ts < incoming.to,
            ),
          }
        : {}),
      ...(entry.window_costs
        ? {
            window_costs: entry.window_costs.filter(
              ([at]) => at >= incoming.from && at < incoming.to,
            ),
          }
        : {}),
      ...(entry.actual_history
        ? {
            actual_history: entry.actual_history.filter(
              ([from, to]) => from >= incoming.from && to <= incoming.to,
            ),
          }
        : {}),
      points: entry.points.filter((point) => point.ts >= incoming.from && point.ts < incoming.to),
    })),
  };
}
