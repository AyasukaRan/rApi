import {
  FieldType,
  LoadingState,
  type DataFrame,
  type DataQueryRequest,
  type DataQueryResponse,
} from "@grafana/data";
import {
  RuntimeDataSource,
  SafeSerializableSceneObject,
  VizPanel,
  sceneGraph,
} from "@grafana/scenes";
import { map, of, type Observable } from "rxjs";
import i18n from "i18next";
import { ROLE } from "@/lib/roles";
import { useAuthStore } from "@/stores/auth-store";
import { formatTimestamp } from "@/lib/format";
import { getMetricVariables } from "./dashboard-api";
import {
  isChannelKeyMetric,
  isChannelKeyReport,
  isContainerMetric,
  isConsumedMetric,
  isMonitoringMetric,
  isNodeWideMetric,
  metricLabels,
  type Dimension,
  type MetricFilters,
  type MetricTarget,
} from "./dashboard-config";
import {
  channelKeyReportFrame,
  tableAmountFormat,
  unconfirmedCostNote,
  type KeySummary,
  type KeySummaryRow,
} from "./channel-key-report";
import { SharedMetrics } from "./shared-metrics";
import { metricCoverageLabels, type MetricCoverage, type MetricSeries } from "./metrics";

const dimensions: Dimension[] = ["users", "models", "groups", "channels", "nodes"];
const informationalCoverage = new Set([
  "dashboard_source_preparing",
  "ledger_snapshot",
  "ledger_snapshot_pending",
  "completed_log_records_include_retry_attempts",
  "logged_duration_rounded_to_seconds",
  "observed_since_collection_started",
  "concurrency_sampled_1s",
  "reported_request_token_usage",
  "channel_key_recorded_usage",
  "channel_key_official_reference",
  "channel_account_balance_observations",
  "channel_balance_shared_inference",
  "channel_key_aggregation_pending",
  "channel_key_single_channel_required",
  "no_records",
  "prometheus_sampled",
  "monitoring_cache_hit_distribution",
  "monitoring_peak_envelope",
  "monitoring_history_preparing",
  "monitoring_history_snapshot",
  "consumed_report_hourly",
  "consumed_report_pending",
]);

// These totals describe one channel and one metric's recorded range. In particular,
// balance groups must never be combined into a supplier-wide account balance.
function summarizeKeys(
  target: MetricTarget,
  series: MetricSeries[],
  coverage: MetricCoverage[],
): KeySummary | undefined {
  const channels = new Map<
    string,
    { name: string; coverage?: MetricCoverage; members: MetricSeries[] }
  >();
  for (const entry of coverage) {
    if (entry.channel_id !== undefined)
      channels.set(String(entry.channel_id), {
        name: entry.channel || `#${entry.channel_id}`,
        coverage: entry,
        members: [],
      });
  }
  for (const member of series) {
    const id = member.labels.channel_id;
    if (!id) continue;
    let channel = channels.get(id);
    if (!channel) {
      channel = { name: member.labels.channel || `#${id}`, members: [] };
      channels.set(id, channel);
    }
    if (member.labels.key || member.labels.account) channel.members.push(member);
  }
  if (!channels.size) return undefined;

  const officialCost = target.metric === "channel_key_official_cost";
  let hasUnconfirmedAmount = false;
  const rows: KeySummaryRow[] = [];
  for (const [id, channel] of [...channels].sort(([a], [b]) => Number(a) - Number(b))) {
    const points = channel.members.map((member) =>
      channel.coverage?.status !== "unavailable" && member.points.length === 1
        ? member.points[0]
        : null,
    );
    const amounts = points.map(
      (point) => point?.value ?? (officialCost ? (point?.partial_value ?? null) : null),
    );
    const unconfirmedCount = officialCost
      ? points.reduce((total, point) => total + (point?.unconfirmed_count ?? 0), 0)
      : 0;
    hasUnconfirmedAmount ||= unconfirmedCount > 0;
    const complete = points.length > 0 && points.every((point) => point?.value != null);
    const partialTotal =
      unconfirmedCount > 0 &&
      points.every((point) => point?.value != null || point?.unconfirmed_count !== undefined) &&
      amounts.some((amount) => amount !== null);
    const sum =
      complete || partialTotal
        ? amounts.reduce<number>((total, amount) => total + (amount ?? 0), 0)
        : null;
    const total = sum !== null && Number.isFinite(sum) ? sum : null;
    // A partial official-cost total contains only confirmed amounts. Use that
    // same denominator for the visible rows, keeping an unknown key distinct from zero.
    const denominator = total !== null && total > 0 ? total : null;
    const reason = channel.coverage?.reason;
    let note = "";
    if (
      reason &&
      (!informationalCoverage.has(reason) ||
        reason === "channel_key_aggregation_pending" ||
        reason === "no_records")
    ) {
      note = i18n.t(metricCoverageLabels[reason] ?? "Data is incomplete.");
    } else if (total === null) {
      note = i18n.t("Data is incomplete.");
    }
    if (unconfirmedCount > 0) {
      note = unconfirmedCostNote(total, unconfirmedCount);
    }
    rows.push({
      channel: channel.name,
      key: i18n.t("Total"),
      usage: total,
      windowCosts: channel.members.find((member) => member.window_costs)?.window_costs,
      share: denominator !== null ? 100 : null,
      unconfirmed: unconfirmedCount,
      estimated: points.reduce((n, p) => n + (p?.estimated_count ?? 0), 0),
      free: points.reduce((n, p) => n + (p?.confirmed_free_count ?? 0), 0),
      note,
      labels: { channel_id: id },
    });
    channel.members.forEach((member, index) => {
      const key =
        member.labels.key_identity === "unknown" || member.labels.key === "Unknown key"
          ? i18n.t("Unknown key")
          : member.labels.key || member.labels.account;
      const usage = amounts[index];
      const unknown = officialCost ? (points[index]?.unconfirmed_count ?? 0) : 0;
      let memberNote = usage === null ? note || i18n.t("Data is incomplete.") : "";
      if (unknown > 0) {
        memberNote = unconfirmedCostNote(usage, unknown);
      }
      rows.push({
        channel: channel.name,
        key,
        usage,
        share: denominator !== null && usage !== null ? (usage / denominator) * 100 : null,
        unconfirmed: unknown,
        estimated: points[index]?.estimated_count,
        free: points[index]?.confirmed_free_count,
        external: points[index]?.external_usage,
        upperBound: points[index]?.external_upper_bound,
        history: member.target_history,
        actualHistory: member.actual_history,
        note: memberNote,
        labels: member.labels,
      });
    });
  }
  return { rows, hasUnconfirmedAmount };
}

function channelKeySummaryFrame(
  target: MetricTarget,
  series: MetricSeries[],
  coverage: MetricCoverage[],
  notices: NonNullable<DataFrame["meta"]>["notices"],
): DataFrame | undefined {
  const summary = summarizeKeys(target, series, coverage);
  if (!summary) return undefined;
  const { rows, hasUnconfirmedAmount } = summary;
  const identities = rows.map((row) => row.labels);
  return {
    name: target.metric,
    refId: target.refId,
    length: rows.length,
    fields: [
      {
        name: "Channel",
        type: FieldType.string,
        config: { displayNameFromDS: i18n.t("Channel"), custom: { width: 140 } },
        values: rows.map((row) => row.channel),
      },
      {
        name: "Key",
        type: FieldType.string,
        config: {
          displayNameFromDS: i18n.t(
            target.metric === "channel_account_balance_decrease" ? "Shared balance keys" : "Key",
          ),
          custom: { width: 190 },
        },
        values: rows.map((row) => row.key),
      },
      {
        name: "Usage",
        type: FieldType.number,
        config: {
          displayNameFromDS: i18n.t(hasUnconfirmedAmount ? "Confirmed amount" : "Usage"),
          unit: target.metric === "channel_key_tokens" ? "sishort" : "currency:financial:¥",
          ...(target.metric === "channel_key_tokens" ? {} : tableAmountFormat),
          noValue: "—",
          custom: target.metric === "channel_key_tokens" ? { width: 120 } : { minWidth: 150 },
        },
        values: rows.map((row) => row.usage),
      },
      {
        name: "Share",
        type: FieldType.number,
        config: {
          displayNameFromDS: hasUnconfirmedAmount ? i18n.t("Confirmed share") : i18n.t("Share"),
          unit: "percent",
          min: 0,
          max: 100,
          decimals: 1,
          noValue: "—",
          color: { mode: "fixed", fixedColor: "blue" },
          custom: {
            width: 130,
            cellOptions: { type: "gauge", mode: "basic", valueDisplayMode: "text" },
          },
        },
        values: rows.map((row) => row.share),
      },
      {
        name: "Note",
        type: FieldType.string,
        config: { displayNameFromDS: i18n.t("Note"), custom: { minWidth: 140 } },
        values: rows.map((row) => row.note),
      },
    ].filter((field) => field.name !== "Note" || rows.some((row) => row.note)),
    meta: { notices, custom: { coverage, identities } },
  };
}

function consumedSummaryFrame(
  target: MetricTarget,
  series: MetricSeries[],
  coverage: MetricCoverage[],
  notices: NonNullable<DataFrame["meta"]>["notices"],
): DataFrame | undefined {
  const dimension = target.groupBy;
  if (!dimension) return undefined;
  const members = series.filter((entry) => entry.labels[dimension] !== undefined);
  if (!members.length) return undefined;
  const unit = coverage[0]?.unit;
  const unavailable = coverage.some((entry) => entry.status === "unavailable");
  const values = members.map((entry) =>
    !unavailable && entry.points.length === 1 ? entry.points[0].value : null,
  );
  const additive =
    !target.metric.includes("_mean_") &&
    !target.metric.endsWith("_percent") &&
    target.metric !== "consumed_gross_profit_cny";
  const partialCost =
    target.metric === "consumed_upstream_cost_cny" &&
    coverage.some(
      (entry) =>
        entry.reason === "consumed_report_cost_partial" ||
        entry.reason === "consumed_report_cost_unrecorded",
    );
  const sum =
    additive && !partialCost && values.every((value) => value !== null && value >= 0)
      ? values.reduce<number>((total, value) => total + value!, 0)
      : null;
  const total = sum !== null && Number.isFinite(sum) ? sum : null;
  const reason = coverage.find(
    (entry) => entry.reason && !informationalCoverage.has(entry.reason),
  )?.reason;
  const note = reason ? i18n.t(metricCoverageLabels[reason] ?? "Data is incomplete.") : "";
  const rows = members.map((entry, index) => {
    let name =
      entry.labels[dimension] || i18n.t(dimension === "source" ? "Unidentified source" : "Unknown");
    if (entry.labels.is_other === "true") name = i18n.t("Other users");
    return {
      name,
      value: values[index],
      share:
        total !== null && total > 0 && values[index] !== null
          ? (values[index]! / total) * 100
          : null,
      note: note || (values[index] === null ? i18n.t("Data is incomplete.") : ""),
    };
  });
  return {
    name: target.metric,
    refId: target.refId,
    length: rows.length,
    fields: [
      {
        name: "Name",
        type: FieldType.string,
        config: { displayNameFromDS: i18n.t("Name"), custom: { minWidth: 140 } },
        values: rows.map((row) => row.name),
      },
      {
        name: "Usage",
        type: FieldType.number,
        config: {
          displayNameFromDS: i18n.t(metricLabels[target.metric]),
          unit,
          ...(unit?.startsWith("currency:") ? tableAmountFormat : {}),
          noValue: "—",
          custom: { width: 140 },
        },
        values: rows.map((row) => row.value),
      },
      {
        name: "Share",
        type: FieldType.number,
        config: {
          displayNameFromDS: i18n.t("Share"),
          unit: "percent",
          min: 0,
          max: 100,
          decimals: 1,
          noValue: "—",
          color: { mode: "fixed", fixedColor: "blue" },
          custom: {
            width: 130,
            cellOptions: { type: "gauge", mode: "basic", valueDisplayMode: "text" },
          },
        },
        values: rows.map((row) => row.share),
      },
      {
        name: "Note",
        type: FieldType.string,
        config: { displayNameFromDS: i18n.t("Note"), custom: { minWidth: 140 } },
        values: rows.map((row) => row.note),
      },
    ].filter((field) => field.name !== "Note" || rows.some((row) => row.note)),
    meta: { notices, custom: { coverage, identities: members.map((entry) => entry.labels) } },
  };
}

export class NewApiDataSource extends RuntimeDataSource {
  private transport = new SharedMetrics();
  constructor() {
    super("new-api", "new-api");
    this.interval = "1s";
  }

  metricFindQuery(query: unknown) {
    if (typeof query !== "string" || !dimensions.includes(query as Dimension))
      return Promise.reject(new Error("Unsupported variable dimension"));
    return getMetricVariables(query as Dimension);
  }

  query(request: DataQueryRequest<MetricTarget>): Observable<DataQueryResponse> {
    const context = request.scopedVars.__sceneObject;
    const scene = context instanceof SafeSerializableSceneObject ? context.valueOf() : undefined;
    let panel = scene;
    while (panel && !(panel instanceof VizPanel)) panel = panel.parent;
    // The flow panel uses its bounded report API; retain the runner for switching visualizations.
    if (panel instanceof VizPanel && panel.state.pluginId === "sankey") {
      return of({ data: [], state: LoadingState.Done });
    }
    if (
      (useAuthStore.getState().auth.user?.role ?? 0) < ROLE.SUPER_ADMIN &&
      request.targets.some(
        (target) =>
          !target.hide &&
          (target.groupBy === "node" ||
            target.groupBy === "container" ||
            target.filters?.nodes?.length),
      )
    ) {
      return of({
        data: [],
        error: { message: "You do not have permission to perform this action." },
        state: LoadingState.Error,
      });
    }
    const global: MetricFilters = {};
    for (const dimension of dimensions) {
      const variable = scene && sceneGraph.getVariables(scene).getByName(dimension);
      if (
        !variable ||
        !("value" in variable.state) ||
        variable.state.value === "$__all" ||
        (Array.isArray(variable.state.value) && variable.state.value.includes("$__all"))
      )
        continue;
      const selected = variable.getValue();
      const values = Array.isArray(selected) ? selected.map(String) : [String(selected)];
      if (dimension === "channels") global.channels = values.map(Number);
      else global[dimension] = values;
    }
    const queries = request.targets
      .filter((target) => !target.hide)
      .map((target) => {
        // Imported and unsaved previews share the same cumulative billing source,
        // regardless of visualization. Per-minute monitoring rates stay separate.
        if (target.metric === "monitor_billed_cny" || target.metric === "ledger_billed_cny")
          target = {
            ...target,
            metric: "ledger_billed_cny",
            ...(panel instanceof VizPanel && panel.state.pluginId === "stat"
              ? { instant: true }
              : {}),
          };
        const filters: MetricFilters = { ...target.filters };
        let disjoint = false;
        for (const dimension of dimensions) {
          if (
            isNodeWideMetric(target.metric) &&
            (dimension === "models" || dimension === "channels")
          )
            continue;
          const selected = global[dimension];
          if (!selected?.length) continue;
          const local = filters[dimension];
          const values = local?.length
            ? selected.filter((item) =>
                local.some((candidate) => String(candidate) === String(item)),
              )
            : selected;
          if (!values.length) disjoint = true;
          if (dimension === "channels") filters.channels = values.map(Number);
          else filters[dimension] = values.map(String);
        }
        return { ...target, filters, hide: disjoint };
      })
      .filter((target) => !target.hide);
    if (!queries.length) return of({ data: [], state: LoadingState.Done });
    const overallRefs = new Set(
      queries
        .filter(
          (target) =>
            !target.groupBy &&
            isMonitoringMetric(target.metric) &&
            target.metric !== "monitor_collector_up",
        )
        .map((target) => target.refId),
    );
    let calendarDayTimezone: string | undefined;
    if (request.range.raw.from === "now/d" && request.range.raw.to === "now") {
      const zone = scene ? sceneGraph.getTimeRange(scene).getTimeZone() : request.timezone;
      calendarDayTimezone =
        !zone || zone === "browser" ? Intl.DateTimeFormat().resolvedOptions().timeZone : zone;
      if (calendarDayTimezone === "utc") calendarDayTimezone = "UTC";
    }
    return this.transport
      .observe(
        {
          from: request.range.from.valueOf(),
          to: request.range.to.valueOf(),
          interval_ms: Math.max(1000, request.intervalMs),
          queries,
          ...(calendarDayTimezone ? { calendar_day_timezone: calendarDayTimezone } : {}),
        },
        request.range.raw.to === "now",
      )
      .pipe(
        map((update) => {
          const error = update.error
            ? new Error(i18n.t(update.error.message), { cause: update.error })
            : undefined;
          const seriesWithCoverage: MetricSeries[] = [...(update.batch?.series ?? [])];
          for (const coverage of update.batch?.coverage ?? []) {
            if (
              coverage.reason !== "hidden_query" &&
              !seriesWithCoverage.some(
                (series) =>
                  series.refId === coverage.refId &&
                  (coverage.channel_id === undefined ||
                    series.labels.channel_id === String(coverage.channel_id)),
              )
            ) {
              seriesWithCoverage.push({
                refId: coverage.refId,
                metric: coverage.metric,
                labels:
                  coverage.channel_id === undefined
                    ? {}
                    : {
                        channel_id: String(coverage.channel_id),
                        channel: coverage.channel || `#${coverage.channel_id}`,
                      },
                points: [],
              });
            }
          }
          let frames: DataFrame[] = seriesWithCoverage.map((series) => {
            const amountDecimals = series.metric === "consumed_mean_billed_cny" ? 4 : 2;
            const coverage =
              update.batch?.coverage.find(
                (item) =>
                  item.refId === series.refId &&
                  item.channel_id !== undefined &&
                  String(item.channel_id) === series.labels.channel_id,
              ) ??
              update.batch?.coverage.find(
                (item) => item.refId === series.refId && item.channel_id === undefined,
              );
            const notices = [];
            if (update.reportAsOf !== undefined) {
              notices.push({
                severity: "warning" as const,
                text: i18n.t("Refreshing. Showing the report through {{time}}.", {
                  time: formatTimestamp(update.reportAsOf / 1000),
                }),
              });
            }
            if (series.metric === "monitor_billing_cny_per_minute")
              notices.push({
                severity: "info" as const,
                text: i18n.t(
                  "Billing rates are estimated from monitoring samples; cumulative billing uses ledger records.",
                ),
              });
            if (coverage?.reason)
              notices.push({
                severity: informationalCoverage.has(coverage.reason)
                  ? ("info" as const)
                  : ("warning" as const),
                text: [
                  coverage.channel,
                  i18n.t(metricCoverageLabels[coverage.reason] ?? "Data is incomplete."),
                ]
                  .filter(Boolean)
                  .join(" · "),
              });
            if (coverage?.observed_from !== undefined && coverage.observed_until !== undefined) {
              notices.push({
                severity: "info" as const,
                text: i18n.t("Observed: {{from}} – {{to}}", {
                  from: formatTimestamp(coverage.observed_from / 1000),
                  to: formatTimestamp(coverage.observed_until / 1000),
                }),
              });
            }
            if (
              coverage?.snapshot_from !== undefined &&
              coverage.snapshot_to !== undefined &&
              coverage.snapshot_computed_at !== undefined
            ) {
              notices.push({
                severity: "info" as const,
                text: i18n.t("Snapshot: {{from}} – {{to}}; computed at {{computed}}.", {
                  from: formatTimestamp(coverage.snapshot_from / 1000),
                  to: formatTimestamp(coverage.snapshot_to / 1000),
                  computed: formatTimestamp(coverage.snapshot_computed_at / 1000),
                }),
              });
            }
            if (error) notices.push({ severity: "warning" as const, text: error.message });
            let displayLabels = Object.entries(series.labels).map(([label, value]) => {
              if (label !== "outcome") return value;
              if (value === "success") return i18n.t("Success");
              if (value === "failure") return i18n.t("Failed");
              if (value === "ignored") return i18n.t("Ignored");
              return value;
            });
            if (isContainerMetric(series.metric)) {
              displayLabels = [series.labels.node, series.labels.container].filter(Boolean);
              if (series.labels.node && !series.labels.container)
                displayLabels.push(i18n.t("Total"));
            }
            if (overallRefs.has(series.refId)) displayLabels.unshift(i18n.t("Overall"));
            if (isChannelKeyMetric(series.metric)) {
              displayLabels = [series.labels.key || series.labels.account].filter(Boolean);
              if (series.labels.key_identity === "unknown" || series.labels.key === "Unknown key")
                displayLabels = [i18n.t("Unknown key")];
              if (series.labels.account) displayLabels.push(i18n.t("Balance-matched group"));
              if (series.labels.channel) displayLabels.unshift(series.labels.channel);
            }
            if (isConsumedMetric(series.metric)) {
              displayLabels = Object.entries(series.labels)
                .filter(([name]) => name !== "is_other")
                .map(
                  ([name, value]) =>
                    value || i18n.t(name === "source" ? "Unidentified source" : "Unknown"),
                );
              if (series.labels.is_other === "true") displayLabels = [i18n.t("Other users")];
            }
            // Grafana's sum reducer returns zero for an all-null numeric field.
            // Keep coverage on an empty frame instead, so missing data cannot
            // become a fabricated zero or a table containing only timestamps.
            const hasValues = series.points.some((point) => point.value !== null);
            return {
              name: series.metric,
              refId: series.refId,
              length: hasValues ? series.points.length : 0,
              fields: hasValues
                ? [
                    {
                      name: "Time",
                      type: FieldType.time,
                      config: { displayNameFromDS: i18n.t("Time") },
                      values: series.points.map((point) => point.ts),
                    },
                    {
                      name: series.metric,
                      type: FieldType.number,
                      labels: series.labels,
                      config: {
                        unit: coverage?.unit === "count:tokens/request" ? "short" : coverage?.unit,
                        ...(isConsumedMetric(series.metric) &&
                        coverage?.unit.startsWith("currency:")
                          ? { decimals: amountDecimals }
                          : {}),
                        displayNameFromDS: [
                          i18n.t(metricLabels[series.metric]),
                          ...displayLabels,
                        ].join(" · "),
                      },
                      values: series.points.map((point) => point.value),
                    },
                  ]
                : [],
              meta: { notices, custom: { coverage } },
            };
          });
          if (panel instanceof VizPanel && panel.state.pluginId === "table") {
            if (isChannelKeyReport(queries)) {
              const coverage = update.batch?.coverage ?? [];
              const notices = frames.flatMap((frame) => frame.meta?.notices ?? []);
              const summaries: Parameters<typeof channelKeyReportFrame>[1] = {};
              for (const target of queries) {
                const summary = summarizeKeys(
                  target,
                  seriesWithCoverage.filter((series) => series.refId === target.refId),
                  coverage.filter((item) => item.refId === target.refId),
                );
                if (target.metric === "channel_key_tokens") summaries.tokens = summary;
                if (target.metric === "channel_key_official_cost") summaries.cost = summary;
                if (target.metric === "channel_account_balance_decrease")
                  summaries.balance = summary;
              }
              const report = channelKeyReportFrame(queries[0].refId, summaries, coverage, [
                ...new Map(
                  notices.map((notice) => [`${notice.severity}:${notice.text}`, notice]),
                ).values(),
              ]);
              if (report) frames = [report];
            } else {
              for (const target of queries) {
                if (
                  !target.instant ||
                  (!isChannelKeyMetric(target.metric) && !isConsumedMetric(target.metric))
                )
                  continue;
                const notices = frames
                  .filter((frame) => frame.refId === target.refId)
                  .flatMap((frame) => frame.meta?.notices ?? []);
                const summarize = isChannelKeyMetric(target.metric)
                  ? channelKeySummaryFrame
                  : consumedSummaryFrame;
                const summary = summarize(
                  target,
                  seriesWithCoverage.filter((series) => series.refId === target.refId),
                  update.batch?.coverage.filter((coverage) => coverage.refId === target.refId) ??
                    [],
                  [
                    ...new Map(
                      notices.map((notice) => [`${notice.severity}:${notice.text}`, notice]),
                    ).values(),
                  ],
                );
                if (summary)
                  frames = [...frames.filter((frame) => frame.refId !== target.refId), summary];
              }
            }
          }
          return {
            key: "new-api-dashboard-batch",
            data: frames,
            error,
            state: error
              ? LoadingState.Error
              : update.streaming
                ? LoadingState.Streaming
                : LoadingState.Done,
          };
        }),
      );
  }
}
