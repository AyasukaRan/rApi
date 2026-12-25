// @vitest-environment jsdom
import { describe, expect, it, vi } from "vitest";
import { Observable, Subject, firstValueFrom, of } from "rxjs";
import i18n from "i18next";
import {
  BusEventWithPayload,
  createDataFrame,
  createTheme,
  dateTime,
  rangeUtil,
  getValueFormat,
  getDisplayProcessor,
  getFieldDisplayValues,
  LoadingState,
  type DataQueryRequest,
  type DataQueryResponse,
  type DataSourceApi,
  type Field,
  type PanelData,
} from "@grafana/data";
import { getAppEvents } from "@grafana/runtime";
import { runRequest } from "../../vendor/grafana/public/app/features/query/state/runRequest";
import { initializeNativeRuntime } from "../runtime";
import { locationService } from "../adapters/location-service";
import { NewApiDataSource } from "../metric-datasource";
import { SharedMetrics, type MetricUpdate } from "../shared-metrics";
import {
  CustomVariable,
  EmbeddedScene,
  SafeSerializableSceneObject,
  SceneFlexItem,
  SceneFlexLayout,
  SceneQueryRunner,
  SceneGridItem,
  SceneTimeRange,
  SceneVariableSet,
  VizPanel,
} from "@grafana/scenes";
import {
  channelKeyMetricNames,
  createDashboard,
  type MetricName,
  type MetricTarget,
} from "../dashboard-config";
import type { MetricBatch } from "../metrics";
import { HostDashboard } from "../host-dashboard";
import { getPanelQueryRunner } from "../adapters/serialization";
import { ROLE } from "@/lib/roles";
import { useAuthStore } from "@/stores/auth-store";
import { formatTimestamp } from "@/lib/format";

vi.mock("../adapters/plugin-loader", () => ({
  initializeNativePanelPlugins: vi.fn(async () => {}),
  refreshNativePanelPluginTranslations: vi.fn(async () => {}),
}));

// jsdom has no media-query API; uPlot reads device pixel ratio during module initialization.
vi.hoisted(() => {
  vi.stubGlobal(
    "IntersectionObserver",
    class {
      observe() {}
      unobserve() {}
      disconnect() {}
      takeRecords() {
        return [];
      }
    },
  );
  window.matchMedia = (query: string): MediaQueryList => ({
    matches: false,
    media: query,
    onchange: null,
    addListener() {},
    removeListener() {},
    addEventListener() {},
    removeEventListener() {},
    dispatchEvent: () => false,
  });
});

function request(): DataQueryRequest {
  return {
    app: "dashboard",
    requestId: "native-request-test",
    interval: "1m",
    intervalMs: 60_000,
    scopedVars: {},
    timezone: "UTC",
    startTime: 0,
    range: {
      from: dateTime(0),
      to: dateTime(60_000),
      raw: { from: dateTime(0), to: dateTime(60_000) },
    },
    targets: [{ refId: "A" }, { refId: "B" }, { refId: "hidden", hide: true }],
  };
}

function frame(refId: string, value: number) {
  return createDataFrame({ refId, fields: [{ name: "value", values: [value] }] });
}

function keyPanelRequest(
  metric: MetricName,
  pluginId = "table",
  instant = true,
  channels = ["$__all"],
): DataQueryRequest<MetricTarget> {
  const targets = [{ refId: "A", metric, instant }];
  const runner = new SceneQueryRunner({ queries: targets, runQueriesMode: "manual" });
  const panel = new VizPanel({ pluginId, title: "Key usage", $data: runner });
  new EmbeddedScene({
    body: new SceneFlexLayout({ children: [new SceneFlexItem({ body: panel })] }),
    $variables: new SceneVariableSet({
      variables: [
        new CustomVariable({
          name: "channels",
          query: "2,17",
          value: channels,
          text: channels,
          isMulti: true,
          includeAll: true,
        }),
      ],
    }),
  });
  return {
    ...request(),
    targets,
    scopedVars: { __sceneObject: new SafeSerializableSceneObject(runner) },
  };
}

describe("retained Grafana runRequest", () => {
  it.each([
    {
      metric: "monitor_cache_hit_p95_percent" as const,
      reason: "monitoring_cache_hit_distribution",
      status: "ok" as const,
      severity: "info",
    },
    {
      metric: "monitor_cache_hit_p99_percent" as const,
      reason: "monitoring_cache_hit_partial",
      status: "partial" as const,
      severity: "warning",
    },
  ])(
    "renders $metric as a percentage with gaps and truthful $status coverage",
    async ({ metric, reason, status, severity }) => {
      const transport = vi.spyOn(SharedMetrics.prototype, "observe").mockReturnValue(
        of({
          streaming: true,
          batch: {
            from: 0,
            to: 60_000,
            coverage: [
              {
                refId: "A",
                metric,
                source: "prometheus",
                status,
                reason,
                unit: "percent",
                effective_interval_ms: 1000,
              },
            ],
            series: [
              {
                refId: "A",
                metric,
                labels: {},
                points: [
                  { ts: 0, value: 0 },
                  { ts: 1000, value: null },
                  { ts: 2000, value: 97.5 },
                ],
              },
            ],
          },
        }),
      );
      try {
        const result = await firstValueFrom(
          new NewApiDataSource().query({ ...request(), targets: [{ refId: "A", metric }] }),
        );
        const value = result.data[0].fields[1];
        expect(value.values).toEqual([0, null, 97.5]);
        expect(value.config.unit).toBe("percent");
        expect(value.config.displayNameFromDS).toContain(i18n.t("Overall"));
        expect(result.data[0].meta?.notices?.[0].severity).toBe(severity);
        expect(result.data[0].meta?.notices?.[0].text).not.toBe(i18n.t("Data is incomplete."));
      } finally {
        transport.mockRestore();
      }
    },
  );

  it("queries an inbound absolute URL and all five native variable filters instead of the saved live scope", async () => {
    const previous = useAuthStore.getState().auth.user;
    const transport = vi
      .spyOn(SharedMetrics.prototype, "observe")
      .mockReturnValue(of({ streaming: false }));
    try {
      useAuthStore
        .getState()
        .auth.setUser({ id: 1, username: "root", email: "", role: ROLE.SUPER_ADMIN });
      const document = createDashboard("Dashboard", true, true);
      document.panels = document.panels.slice(0, 1);
      document.panels[0].targets = [{ refId: "A", metric: "requests", filters: { channels: [2] } }];
      const model = new HostDashboard(
        { revision: 1, dashboard: document },
        { save: vi.fn(), load: vi.fn() },
      );
      const search = {
        from: Date.parse("2026-12-03T00:00:00Z"),
        to: Date.parse("2026-12-03T06:00:00Z"),
        "var-users": ["alice", "bob"],
        "var-models": "deepseek-chat",
        "var-groups": "default",
        "var-channels": [2, 17],
        "var-nodes": "ran-us2",
      };
      model.applyScopeSearch(search);
      const panel = (model.state.body.state.children[0] as SceneGridItem).state.body as VizPanel;
      const runner = getPanelQueryRunner(panel);
      const input = {
        ...request(),
        targets: document.panels[0].targets,
        range: model.state.$timeRange!.state.value,
        scopedVars: { __sceneObject: new SafeSerializableSceneObject(runner) },
      };
      await firstValueFrom(new NewApiDataSource().query(input));
      expect(transport.mock.calls[0][1]).toBe(false);
      expect(transport.mock.calls[0][0]).toMatchObject({
        from: search.from,
        to: search.to,
        queries: [
          {
            refId: "A",
            filters: {
              users: ["alice", "bob"],
              models: ["deepseek-chat"],
              groups: ["default"],
              channels: [2],
              nodes: ["ran-us2"],
            },
          },
        ],
      });
      model.applyScopeSearch({
        ...search,
        "var-users": ["$__all"],
        "var-models": "$__all",
        "var-groups": "$__all",
        "var-channels": "$__all",
        "var-nodes": "$__all",
      });
      await firstValueFrom(new NewApiDataSource().query(input));
      expect(transport.mock.calls[1][0].queries[0].filters).toEqual({ channels: [2] });
      expect(transport.mock.calls[1][1]).toBe(false);
    } finally {
      transport.mockRestore();
      useAuthStore.getState().auth.setUser(previous);
    }
  });

  it.each(["source", "user", "model"] as const)(
    "labels an empty %s without changing the report identity",
    async (dimension) => {
      const metric = "consumed_requests";
      const batch: MetricBatch = {
        from: 0,
        to: 60_000,
        series: [
          { refId: "A", metric, labels: { [dimension]: "" }, points: [{ ts: 0, value: 1 }] },
        ],
        coverage: [
          {
            refId: "A",
            metric,
            source: "quota_data",
            status: "ok",
            reason: "consumed_report_hourly",
            unit: "short",
            effective_interval_ms: 3600_000,
          },
        ],
      };
      const transport = vi
        .spyOn(SharedMetrics.prototype, "observe")
        .mockReturnValue(of({ streaming: false, batch }));
      try {
        const expected = i18n.t(dimension === "source" ? "Unidentified source" : "Unknown");
        const input = keyPanelRequest(metric);
        input.targets[0] = { ...input.targets[0], groupBy: dimension };
        const response = await firstValueFrom(new NewApiDataSource().query(input));
        expect(
          response.data[0].fields.find((field: Field) => field.name === "Name")?.values,
        ).toEqual([expected]);
        expect(response.data[0].meta?.custom?.identities).toEqual([{ [dimension]: "" }]);
        const trend = await firstValueFrom(
          new NewApiDataSource().query({
            ...keyPanelRequest(metric, "timeseries", false),
            targets: input.targets.map((target) => ({ ...target, instant: false })),
          }),
        );
        const value = trend.data[0].fields.find((field: Field) => field.type === "number");
        expect(value?.config.displayNameFromDS).toContain(expected);
        expect(value?.labels).toEqual({ [dimension]: "" });
      } finally {
        transport.mockRestore();
      }
    },
  );

  it.each([
    {
      metric: "consumed_requests",
      values: [90, 0, 10],
      reason: "consumed_report_hourly",
      shares: [90, 0, 10],
    },
    {
      metric: "consumed_requests",
      values: [90, null, 10],
      reason: "consumed_report_hourly",
      shares: [null, null, null],
    },
    {
      metric: "consumed_requests",
      values: [0, 0, 0],
      reason: "consumed_report_hourly",
      shares: [null, null, null],
    },
    {
      metric: "consumed_upstream_cost_cny",
      values: [0.00004, 0, 0.00001],
      reason: "consumed_report_cost_partial",
      shares: [null, null, null],
    },
    {
      metric: "consumed_gross_profit_cny",
      values: [-3, 2, 1],
      reason: "consumed_report_hourly",
      shares: [null, null, null],
    },
    {
      metric: "consumed_mean_tokens",
      values: [2, 3, 4],
      reason: "consumed_report_hourly",
      shares: [null, null, null],
    },
    {
      metric: "consumed_cost_coverage_percent",
      values: [50, 80, 60],
      reason: "consumed_report_cost_partial",
      shares: [null, null, null],
    },
  ] as const)(
    "shows $metric report values with whole-range shares and unknown coverage",
    async ({ metric, values, reason, shares }) => {
      const batch: MetricBatch = {
        from: 0,
        to: 60_000,
        series: values.map((value, index) => ({
          refId: "A",
          metric,
          labels: (index === 2
            ? { user: "Other", is_other: "true" }
            : { user: index === 0 ? "alice" : "Other" }) as Record<string, string>,
          points: [{ ts: 0, value }],
        })),
        coverage: [
          {
            refId: "A",
            metric,
            source: "quota_data",
            status: "partial",
            reason,
            unit: metric.endsWith("_cny") ? "currency:financial:¥" : "short",
            effective_interval_ms: 3600_000,
          },
        ],
      };
      const transport = vi
        .spyOn(SharedMetrics.prototype, "observe")
        .mockReturnValue(of({ streaming: false, batch }));
      try {
        const input = keyPanelRequest(metric);
        input.targets[0] = { ...input.targets[0], groupBy: "user", topN: 5 };
        const response = await firstValueFrom(new NewApiDataSource().query(input));
        expect(transport.mock.calls[0][0].queries[0]).toMatchObject({
          metric,
          groupBy: "user",
          topN: 5,
          instant: true,
        });
        const frame = response.data[0];
        expect(frame.fields.find((field: Field) => field.name === "Usage")?.values).toEqual(values);
        expect(frame.fields.find((field: Field) => field.name === "Name")?.values).toEqual([
          "alice",
          "Other",
          i18n.t("Other users"),
        ]);
        expect(frame.fields.find((field: Field) => field.name === "Share")?.values).toEqual(shares);
        const notes = frame.fields.find((field: Field) => field.name === "Note");
        if (reason === "consumed_report_cost_partial") {
          expect(notes?.values).toEqual(
            values.map(() => i18n.t("Cost and profit include only requests with recorded costs.")),
          );
        } else if (values.some((value) => value === null)) {
          expect(notes?.values).toEqual(["", i18n.t("Data is incomplete."), ""]);
        } else {
          expect(notes).toBeUndefined();
        }
        expect(frame.fields.some((field: Field) => field.name === "Status")).toBe(false);
        expect(frame.meta?.custom?.identities).toEqual(batch.series.map((series) => series.labels));
        if (metric.endsWith("_cny")) {
          const field = frame.fields.find((field: Field) => field.name === "Usage");
          expect(field?.config).toMatchObject({ unit: "currency:financial:¥", decimals: 2 });
        }
        if (reason === "consumed_report_cost_partial")
          expect(frame.meta?.notices).toContainEqual(
            expect.objectContaining({ severity: "warning" }),
          );
        const trend = await firstValueFrom(
          new NewApiDataSource().query({
            ...keyPanelRequest(metric, "timeseries", false),
            targets: input.targets.map((target) => ({ ...target, instant: false })),
          }),
        );
        expect(
          trend.data.every((item) => item.fields.some((field: Field) => field.name === "Share")),
        ).toBe(false);
      } finally {
        transport.mockRestore();
      }
    },
  );

  it.each([
    { from: "now/d", to: "now", zone: "Asia/Shanghai", live: true, calendar: "Asia/Shanghai" },
    { from: "now/d", to: "now", zone: "utc", live: true, calendar: "UTC" },
    { from: "now-1d/d", to: "now-1d/d", zone: "Asia/Shanghai", live: false, calendar: undefined },
    { from: "now-6h", to: "now", zone: "Asia/Shanghai", live: true, calendar: undefined },
  ])(
    "preserves the live and calendar semantics of $from to $to in $zone",
    async ({ from, to, zone, live, calendar }) => {
      vi.useFakeTimers();
      vi.setSystemTime(new Date("2026-12-04T06:00:00Z"));
      const transport = vi
        .spyOn(SharedMetrics.prototype, "observe")
        .mockReturnValue(of({ streaming: live }));
      try {
        const targets: MetricTarget[] = [{ refId: "A", metric: "avg_latency_ms" }];
        const runner = new SceneQueryRunner({ queries: targets, runQueriesMode: "manual" });
        const timeRange = new SceneTimeRange({ from, to, timeZone: zone });
        new EmbeddedScene({
          body: new SceneFlexLayout({ children: [] }),
          $timeRange: timeRange,
          $data: runner,
          $variables: new SceneVariableSet({ variables: [] }),
        });
        await firstValueFrom(
          new NewApiDataSource().query({
            ...request(),
            targets,
            range: timeRange.state.value,
            scopedVars: { __sceneObject: new SafeSerializableSceneObject(runner) },
          }),
        );
        const [input, isLive] = transport.mock.calls[0];
        expect(isLive).toBe(live);
        expect(input).toMatchObject({
          from: timeRange.state.value.from.valueOf(),
          to: timeRange.state.value.to.valueOf(),
        });
        if (calendar) expect(input).toHaveProperty("calendar_day_timezone", calendar);
        else expect(input).not.toHaveProperty("calendar_day_timezone");
        if (from === "now-1d/d")
          expect([input.from, input.to]).toEqual([
            Date.parse("2026-12-02T16:00:00Z"),
            Date.parse("2026-12-03T15:59:59.999Z"),
          ]);
      } finally {
        transport.mockRestore();
        vi.useRealTimers();
      }
    },
  );

  it("resolves a browser calendar day to the browser's IANA time zone", async () => {
    const zone = Intl.DateTimeFormat().resolvedOptions().timeZone;
    const transport = vi
      .spyOn(SharedMetrics.prototype, "observe")
      .mockReturnValue(of({ streaming: true }));
    try {
      await firstValueFrom(
        new NewApiDataSource().query({
          ...request(),
          targets: [{ refId: "A", metric: "avg_latency_ms" }],
          timezone: "browser",
          range: rangeUtil.convertRawToRange({ from: "now/d", to: "now" }, "browser"),
        }),
      );
      expect(transport.mock.calls[0][0]).toHaveProperty("calendar_day_timezone", zone);
      expect(transport.mock.calls[0][1]).toBe(true);
    } finally {
      transport.mockRestore();
    }
  });

  it("does not query ordinary metrics for a flow panel's retained runner", async () => {
    const transport = vi.spyOn(SharedMetrics.prototype, "observe").mockImplementation(() => {
      throw new Error("Flow must not query ordinary metrics");
    });
    try {
      const result = await firstValueFrom(
        new NewApiDataSource().query(keyPanelRequest("avg_latency_ms", "sankey")),
      );
      expect(result).toEqual({ data: [], state: LoadingState.Done });
      expect(transport).not.toHaveBeenCalled();
    } finally {
      transport.mockRestore();
    }
  });
  it("merges overlapping balance observations without duplicating Key amounts or showing previews", async () => {
    const [tokens, cost, balance] = channelKeyMetricNames;
    const input = keyPanelRequest(tokens);
    input.targets = channelKeyMetricNames.map((metric, i) => ({
      refId: ["A", "B", "C"][i],
      metric,
      instant: true,
    }));
    const base = { channel: "DeepSeek", channel_id: "2" };
    const key = (n: number) => ({
      ...base,
      key: "Key #" + n + " · sk-***mask",
      key_identity: "k" + n,
      shared_account: "1",
    });
    const batch: MetricBatch = {
      from: 0,
      to: 60000,
      coverage: input.targets.map(({ refId, metric }) => ({
        refId,
        metric,
        channel_id: 2,
        channel: "DeepSeek",
        source: "channel_history",
        status: "ok",
        unit: metric === tokens ? "short" : "currency:financial:¥",
        effective_interval_ms: 60000,
      })),
      series: [
        { refId: "A", metric: tokens, labels: key(10), points: [{ ts: 0, value: 9 }] },
        { refId: "A", metric: tokens, labels: key(5), points: [{ ts: 0, value: 11 }] },
        { refId: "A", metric: tokens, labels: key(6), points: [{ ts: 0, value: 20 }] },
        { refId: "B", metric: cost, labels: key(6), points: [{ ts: 0, value: 3.457 }] },
        { refId: "B", metric: cost, labels: key(5), points: [{ ts: 0, value: 1.001 }] },
        { refId: "B", metric: cost, labels: key(10), points: [{ ts: 0, value: 0 }] },
        {
          refId: "C",
          metric: balance,
          labels: {
            ...base,
            account: "Key #5,6,10",
            account_keys: "k10,k6,k5",
            account_identity: "shared",
          },
          points: [{ ts: 0, value: 7 }],
        },
        {
          refId: "C",
          metric: balance,
          labels: {
            ...base,
            account: "Key #5,6",
            account_keys: "k5,k6",
            account_identity: "temporary",
          },
          points: [{ ts: 0, value: 2 }],
        },
      ],
    };
    const pending: MetricBatch = {
      ...batch,
      series: [],
      coverage: batch.coverage.map((c) => ({
        ...c,
        status: "unavailable",
        reason: "channel_key_aggregation_pending",
      })),
    };
    const transport = vi
      .spyOn(SharedMetrics.prototype, "observe")
      .mockReturnValueOnce(of({ streaming: true, batch: pending }))
      .mockReturnValueOnce(of({ streaming: false, batch }))
      .mockReturnValueOnce(
        of({
          streaming: false,
          batch: {
            ...batch,
            series: batch.series.filter((s) => s.metric !== balance),
            coverage: batch.coverage.map((c) =>
              c.metric === balance
                ? {
                    ...c,
                    status: "unavailable" as const,
                    reason: "channel_balance_observations_missing",
                  }
                : c,
            ),
          },
        }),
      );
    try {
      const source = new NewApiDataSource();
      const initial = (await firstValueFrom(source.query(input))).data[0];
      expect(initial.length).toBe(1);
      expect(initial.fields.find((field: Field) => field.name === "Tokens")?.values).toEqual([
        null,
      ]);
      expect(initial.fields.find((field: Field) => field.name === "Note")?.values).toEqual([
        i18n.t("Key consumption is being prepared."),
      ]);
      const table = (await firstValueFrom(source.query(input))).data[0];
      expect(table.length).toBe(2);
      const values = (name: string) =>
        table.fields.find((field: Field) => field.name === name)?.values;
      expect(values("Key")).toEqual(["DeepSeek · " + i18n.t("Total"), "Key #5,6,10"]);
      expect(values("Tokens")).toEqual([40, 40]);
      expect(values("Official cost")[1]).toBeCloseTo(4.458, 8);
      expect(values("Balance decrease")).toEqual([9, 9]);
      expect(values("Balance share")).toEqual([100, 100]);
      expect(values("Note")).toBeUndefined();
      expect(JSON.stringify(table)).not.toContain("sk-");
      const short = (await firstValueFrom(source.query(input))).data[0];
      const shortValues = (name: string) =>
        short.fields.find((field: Field) => field.name === name)?.values;
      expect(shortValues("Key")).toEqual(values("Key"));
      expect(shortValues("Tokens")).toEqual(values("Tokens"));
      expect(shortValues("Official cost")).toEqual(values("Official cost"));
      expect(shortValues("Balance decrease")).toEqual([null, null]);
      expect(shortValues("Balance share")).toEqual([null, null]);
    } finally {
      transport.mockRestore();
    }
  });

  it.each([
    ["consumed_revenue_cny", 2],
    ["consumed_mean_billed_cny", 4],
  ] as const)(
    "shortens %s display precision without changing the numeric data",
    async (metric, decimals) => {
      const batch: MetricBatch = {
        from: 0,
        to: 60000,
        coverage: [
          {
            refId: "A",
            metric,
            source: "logs",
            status: "ok",
            unit: "currency:financial:¥",
            effective_interval_ms: 60000,
          },
        ],
        series: [{ refId: "A", metric, labels: {}, points: [{ ts: 0, value: 0.012389 }] }],
      };
      const transport = vi
        .spyOn(SharedMetrics.prototype, "observe")
        .mockReturnValue(of({ streaming: false, batch }));
      try {
        const response = await firstValueFrom(
          new NewApiDataSource().query(keyPanelRequest(metric, "timeseries", false)),
        );
        const field = response.data[0].fields[1];
        expect(field.config.decimals).toBe(decimals);
        expect(field.values).toEqual([0.012389]);
      } finally {
        transport.mockRestore();
      }
    },
  );

  it("joins channel Key usage by identity while counting a shared balance only once", async () => {
    await i18n.init({ lng: "en", resources: { en: { translation: {} } } });
    const [tokens, official, balance] = channelKeyMetricNames;
    const input = keyPanelRequest(tokens);
    input.targets = channelKeyMetricNames.map((metric, i) => ({
      refId: ["T", "C", "B"][i],
      metric,
      instant: true,
      filters: { channels: [2, 7] },
    }));
    const labels = { channel_id: "2", channel: "DeepSeek" };
    // In-range readings override a previous daily grouping.
    const first = {
      ...labels,
      key: "Key #1 · sk-********masked",
      key_identity: "a",
      shared_account: "2",
    };
    const second = {
      ...labels,
      key: "Key #2 · sk-********1234",
      key_identity: "b",
      shared_account: "2",
    };
    const third = { ...labels, key: "Key #3", key_identity: "c" };
    const elsewhere = { ...first, channel: "Other", channel_id: "7" };
    const batch: MetricBatch = {
      from: 0,
      to: 60_000,
      coverage: input.targets.flatMap(({ refId, metric }) =>
        [2, 7].map((channel_id) => ({
          refId,
          metric,
          channel_id,
          channel: channel_id === 2 ? "DeepSeek" : "Other",
          source: "channel_history" as const,
          status: "partial" as const,
          effective_interval_ms: 60_000,
          unit: metric === tokens ? "short" : "currency:financial:¥",
        })),
      ),
      series: [
        { refId: "T", metric: tokens, labels: first, points: [{ ts: 0, value: 45 }] },
        { refId: "T", metric: tokens, labels: second, points: [{ ts: 0, value: 40 }] },
        { refId: "T", metric: tokens, labels: third, points: [{ ts: 0, value: 15 }] },
        {
          refId: "C",
          metric: official,
          labels: { ...third, target_weight: "200" },
          window_costs: [
            [1000, 20],
            [3000, 1],
          ],
          actual_history: [[1000, 2000, 10]],
          target_history: [
            [1000, 16],
            [2000, 15],
            [3000, 20],
          ],
          points: [{ ts: 0, value: null, unconfirmed_count: 1 }],
        },
        {
          refId: "C",
          metric: official,
          labels: { ...second, target_weight: "700" },
          actual_history: [
            [1000, 2000, 65],
            [3000, 4000, 85],
          ],
          target_history: [
            [1000, 72],
            [3000, 70],
          ],
          points: [{ ts: 0, value: 1.87654 }],
        },
        {
          refId: "C",
          metric: official,
          labels: { ...first, target_weight: "100" },
          actual_history: [
            [1000, 2000, 25],
            [3000, 4000, 15],
          ],
          target_history: [
            [1000, 12],
            [3000, 10],
          ],
          points: [{ ts: 0, value: null, partial_value: 0.12346, unconfirmed_count: 2 }],
        },
        {
          refId: "B",
          metric: balance,
          labels: { ...labels, account: "Key #2", account_identity: "solo", account_keys: "b" },
          points: [{ ts: 0, value: 2, external_usage: 1 }],
        },
        {
          refId: "B",
          metric: balance,
          labels: {
            ...labels,
            account: "Key #1,3",
            account_identity: "pair",
            account_keys: "c,a",
          },
          points: [{ ts: 0, value: 6, external_usage: 4, external_upper_bound: true }],
        },
        { refId: "T", metric: tokens, labels: elsewhere, points: [{ ts: 0, value: 500 }] },
        {
          refId: "B",
          metric: balance,
          labels: { ...labels, channel_id: "7", account: "Key #1", account_identity: "old" },
          points: [{ ts: 0, value: 5 }],
        },
      ],
    };
    const transport = vi
      .spyOn(SharedMetrics.prototype, "observe")
      .mockReturnValue(of({ streaming: false, batch }));
    try {
      const result = await firstValueFrom(new NewApiDataSource().query(input));
      expect(result.data).toHaveLength(1);
      const table = result.data[0];
      const field = (name: string): Field => table.fields.find((f: Field) => f.name === name);
      expect(field("Key").values).toEqual([
        "Total",
        "Key #1,3",
        "Key #2",
        "Total",
        "Key #1",
        "Key #1",
      ]);
      expect(field("Tokens").values).toEqual([100, 60, 40, 500, 500, null]);
      expect(field("Token share").values).toEqual([100, 60, 40, 100, 100, null]);
      expect(field("Official cost").values).toEqual([2, 0.12346, 1.87654, null, null, null]);
      expect(field("Cost share").values[1]).toBeCloseTo(6.173);
      expect(field("Cost share").values[3]).toBeNull();
      expect(field("Balance decrease").values).toEqual([8, 6, 2, 5, null, 5]);
      expect(field("Balance share").values).toEqual([100, 75, 25, 100, null, 100]);
      expect(field("Note").values.slice(0, 2)).toEqual([
        "Unconfirmed: 3 · External usage is an upper bound",
        "Unconfirmed: 3 · External usage is an upper bound",
      ]);
      expect(field("Note").values[2]).toBe("");
      expect(field("Note").config.custom?.hideFrom?.viz).toBe(true);
      expect(field("Key").config.custom?.tooltip?.field).toBe("Note");
      expect(field("Key").config.custom?.wrapText).not.toBe(true);
      // The pair has a 30% target. Its interval share is 6.173% of
      // confirmed official cost, independent of the 75% balance decrease.
      const comparison = table.meta?.custom?.routingComparison;
      expect(comparison).toHaveLength(1);
      expect(comparison[0].unconfirmed).toBe(3);
      expect(comparison[0].windowCosts).toEqual([
        [1000, 20],
        [3000, 1],
      ]);
      expect(comparison[0].upperBound).toBe(true);
      expect(field("Estimated external usage").values).toEqual([5, 4, 1, null, null, null]);
      expect(field("Estimated external share").values).toEqual([100, 80, 20, null, null, null]);
      expect(comparison[0].items).toHaveLength(2);
      expect(comparison[0].items).toEqual(
        expect.arrayContaining([
          expect.objectContaining({
            name: "Key #1,3",
            target: 30,
            decrease: 75,
            external: 80,
            actualHistory: [
              [1000, 2000, 35],
              [3000, 4000, 15],
            ],
            history: [
              [1000, 28],
              [3000, 30],
            ],
            actual: expect.closeTo(6.173, 3),
            delta: expect.closeTo(-23.827, 3),
          }),
          expect.objectContaining({
            name: "Key #2",
            target: 70,
            external: 20,
            actualHistory: [
              [1000, 2000, 65],
              [3000, 4000, 85],
            ],
            actual: expect.closeTo(93.827, 3),
            delta: expect.closeTo(23.827, 3),
          }),
        ]),
      );
      expect(JSON.stringify(table)).not.toContain("sk-");
      expect(field("Official cost").config.decimals).toBe(2);
      expect(field("Balance decrease").config.decimals).toBe(2);
      expect(field("Cost share").config.decimals).toBe(1);
      expect(table.meta?.custom?.coverage).toEqual(batch.coverage);
    } finally {
      transport.mockRestore();
    }
  });

  it.each([
    "channel_key_tokens",
    "channel_key_official_cost",
    "channel_account_balance_decrease",
  ] as const)(
    "shows %s channel totals and shares without hiding unknown, zero, or pending channels",
    async (metric) => {
      await i18n.init({ lng: "en", resources: { en: { translation: {} } } });
      const balance = metric === "channel_account_balance_decrease";
      const amounts: Array<[number, string, number | null]> = [
        [2, balance ? "Key #1 / Key #3" : "Key #1 · sk-***abcd", 30],
        [2, "Key #2 · sk-***efgh", 60],
        [2, "Unknown key", 10],
        [17, "Key #1 · sk-***zero", 0],
        [18, "Key #1 · sk-***known", 5],
        [18, "Key #2 · sk-***missing", null],
      ];
      const batch: MetricBatch = {
        from: 0,
        to: 60_000,
        coverage: [2, 17, 18, 19, 20].map((channel_id) => {
          let reason = "channel_key_recorded_usage";
          if (channel_id === 19) reason = "channel_key_aggregation_pending";
          if (channel_id === 20 || (channel_id === 18 && metric === "channel_key_official_cost")) {
            reason = "channel_key_official_price_unavailable";
          }
          return {
            refId: "A",
            metric,
            source: "channel_history",
            channel_id,
            channel: `Channel ${channel_id}`,
            status: channel_id === 20 ? "unavailable" : "partial",
            reason,
            effective_interval_ms: 60_000,
            unit: metric === "channel_key_tokens" ? "short" : "currency:financial:¥",
          };
        }),
        series: amounts.map(([channel, key, value], index) => ({
          refId: "A",
          metric,
          labels: {
            channel_id: String(channel),
            channel: `Channel ${channel}`,
            [balance ? "account" : "key"]: key,
            [balance ? "account_identity" : "key_identity"]: `opaque-${index}`,
          },
          points: [{ ts: 0, value }],
        })),
      };
      const transport = vi
        .spyOn(SharedMetrics.prototype, "observe")
        .mockReturnValue(of({ streaming: true, batch }));
      try {
        const result = await firstValueFrom(new NewApiDataSource().query(keyPanelRequest(metric)));
        expect(result.data).toHaveLength(1);
        const table = result.data[0];
        expect(table.fields.map((field: Field) => field.name)).toEqual([
          "Channel",
          "Key",
          "Usage",
          "Share",
          "Note",
        ]);
        const column = (name: string) => table.fields.find((field: Field) => field.name === name)!;
        expect(column("Channel").values).toEqual([
          "Channel 2",
          "Channel 2",
          "Channel 2",
          "Channel 2",
          "Channel 17",
          "Channel 17",
          "Channel 18",
          "Channel 18",
          "Channel 18",
          "Channel 19",
          "Channel 20",
        ]);
        expect(column("Usage").values).toEqual([100, 30, 60, 10, 0, 0, null, 5, null, null, null]);
        expect(column("Share").values).toEqual([
          100,
          30,
          60,
          10,
          null,
          null,
          null,
          null,
          null,
          null,
          null,
        ]);
        expect(column("Key").values[0]).toBe(i18n.t("Total"));
        expect(column("Key").values[1]).toBe(amounts[0][1]);
        expect(
          column("Key").values.filter((value: string) => value === amounts[0][1]),
        ).toHaveLength(1);
        expect(column("Key").values.join(" ")).not.toContain("opaque-");
        // A native sort/filter can move or hide total rows. Every member remains
        // attributable to its channel without relying on the preceding row.
        const members = Array.from({ length: table.length }, (_, row) => ({
          channel: column("Channel").values[row],
          key: column("Key").values[row],
          usage: column("Usage").values[row] as number | null,
        }))
          .filter((row) => row.key !== i18n.t("Total"))
          .sort((a, b) => (b.usage ?? -1) - (a.usage ?? -1));
        expect(members.map((row) => row.channel)).toEqual([
          "Channel 2",
          "Channel 2",
          "Channel 2",
          "Channel 18",
          "Channel 17",
          "Channel 18",
        ]);
        expect(members).toHaveLength(amounts.length);
        expect(column("Note").config.displayNameFromDS).toBe(i18n.t("Note"));
        expect(column("Note").values[7]).toBe("");
        expect(column("Note").values[8]).toBe(
          i18n.t(
            metric === "channel_key_official_cost"
              ? "Official-price consumption is unavailable for this channel or usage."
              : "Data is incomplete.",
          ),
        );
        expect(column("Note").values[9]).toBe(i18n.t("Key consumption is being prepared."));
        expect(column("Note").values[10]).toBe(
          i18n.t("Official-price consumption is unavailable for this channel or usage."),
        );
        const usageField = column("Usage");
        expect(usageField.config.unit).toBe(
          metric === "channel_key_tokens" ? "sishort" : "currency:financial:¥",
        );
        const display = getDisplayProcessor({ field: usageField, theme: createTheme() });
        if (metric === "channel_key_tokens") {
          expect(display(1_000_000).suffix?.trim()).toBe("M");
          expect(display(1_000_000_000).suffix?.trim()).toBe("G");
        } else {
          expect(display(1.2356)).toMatchObject({ prefix: "¥", text: "1.24" });
          // Flash off-peak cached input: RMB 0.02 per million tokens.
          expect(display(0.00000002).text).toBe("<¥0.01");
          expect(display(0)).toMatchObject({ prefix: "¥", text: "0.00" });
          expect(display(null).text).toBe("—");
        }
        expect(column("Share").config).toMatchObject({
          unit: "percent",
          min: 0,
          max: 100,
          noValue: "—",
          custom: { cellOptions: { type: "gauge" } },
        });
        expect(table.meta?.custom?.coverage).toEqual(batch.coverage);
        expect(table.meta?.notices).toEqual(
          expect.arrayContaining([
            expect.objectContaining({
              severity: "warning",
              text: expect.stringContaining("Channel 20"),
            }),
          ]),
        );
        expect(transport).toHaveBeenCalledOnce();
      } finally {
        transport.mockRestore();
      }
    },
  );

  it.each([
    "channel_key_tokens",
    "channel_key_official_cost",
    "channel_account_balance_decrease",
  ] as const)(
    "omits empty notes from complete %s key summaries, including zero usage",
    async (metric) => {
      const batch: MetricBatch = {
        from: 0,
        to: 60_000,
        coverage: [
          {
            refId: "A",
            metric,
            source: "channel_history",
            status: "partial",
            channel_id: 2,
            channel: "Channel 2",
            reason: "channel_key_recorded_usage",
            effective_interval_ms: 60_000,
            unit: "short",
          },
        ],
        series: [0, 3].map((value, index) => ({
          refId: "A",
          metric,
          labels: { channel_id: "2", channel: "Channel 2", key: `Key #${index + 1}` },
          points: [{ ts: 0, value }],
        })),
      };
      const transport = vi
        .spyOn(SharedMetrics.prototype, "observe")
        .mockReturnValue(of({ streaming: false, batch }));
      try {
        const response = await firstValueFrom(
          new NewApiDataSource().query(keyPanelRequest(metric)),
        );
        const fields = response.data[0].fields;
        expect(fields.map((field: Field) => field.name)).toEqual([
          "Channel",
          "Key",
          "Usage",
          "Share",
        ]);
        expect(fields.find((field: Field) => field.name === "Usage")?.values).toEqual([3, 0, 3]);
        expect(fields.find((field: Field) => field.name === "Share")?.values).toEqual([
          100, 0, 100,
        ]);
      } finally {
        transport.mockRestore();
      }
    },
  );

  it("shows each key's share of the confirmed subtotal and leaves unknown amounts out", async () => {
    const metric = "channel_key_official_cost";
    const points = [
      { ts: 0, value: 4.5 },
      { ts: 0, value: null, partial_value: 2.5, unconfirmed_count: 2 },
      { ts: 0, value: null, partial_value: 0, unconfirmed_count: 1 },
      { ts: 0, value: null, unconfirmed_count: 3 },
      { ts: 0, value: null, unconfirmed_count: 6 },
    ];
    const batch: MetricBatch = {
      from: 0,
      to: 60_000,
      coverage: [2, 17].map((channel_id) => ({
        refId: "A",
        metric,
        channel_id,
        channel: `Channel ${channel_id}`,
        source: "channel_history",
        status: "partial",
        reason: "channel_key_official_price_unavailable",
        effective_interval_ms: 60_000,
        unit: "currency:financial:¥",
      })),
      series: points.map((point, index) => ({
        refId: "A",
        metric,
        labels: { channel_id: index === 4 ? "17" : "2", key: `Key #${index + 1}` },
        points: [point],
      })),
    };
    const transport = vi
      .spyOn(SharedMetrics.prototype, "observe")
      .mockReturnValue(of({ streaming: false, batch }));
    try {
      const response = await firstValueFrom(new NewApiDataSource().query(keyPanelRequest(metric)));
      const fields = response.data[0].fields;
      const usage = fields.find((field: Field) => field.name === "Usage")!;
      expect(usage.config.displayNameFromDS).toBe(i18n.t("Confirmed amount"));
      expect(usage.values).toEqual([7, 4.5, 2.5, 0, null, null, null]);
      const share = fields.find((field: Field) => field.name === "Share")!;
      expect(share.values).toEqual([
        100,
        expect.closeTo(64.285714, 5),
        expect.closeTo(35.714286, 5),
        0,
        null,
        null,
        null,
      ]);
      expect(share.config.displayNameFromDS).toBe(i18n.t("Confirmed share"));
      expect(fields.find((field: Field) => field.name === "Note")?.values).toEqual([
        i18n.t("Confirmed amount; unconfirmed records: {{count}}", { count: 6 }),
        "",
        i18n.t("Confirmed amount; unconfirmed records: {{count}}", { count: 2 }),
        i18n.t("Confirmed amount; unconfirmed records: {{count}}", { count: 1 }),
        i18n.t("Unconfirmed usage records: {{count}}", { count: 3 }),
        i18n.t("Unconfirmed usage records: {{count}}", { count: 6 }),
        i18n.t("Unconfirmed usage records: {{count}}", { count: 6 }),
      ]);
      expect(batch.series[1].points[0].value).toBeNull();
      const display = getDisplayProcessor({ field: usage, theme: createTheme() });
      expect(display(usage.values[3])).toMatchObject({ prefix: "¥", text: "0.00" });
      expect(display(usage.values[4]).text).toBe("—");
    } finally {
      transport.mockRestore();
    }
  });

  it.each([
    { selection: ["$__all"], expected: undefined },
    { selection: ["2"], expected: [2] },
    { selection: ["2", "17"], expected: [2, 17] },
  ])(
    "requests key summaries for channel selection $selection in one batch",
    async ({ selection, expected }) => {
      const transport = vi
        .spyOn(SharedMetrics.prototype, "observe")
        .mockReturnValue(of({ streaming: false }));
      try {
        await firstValueFrom(
          new NewApiDataSource().query(
            keyPanelRequest("channel_key_tokens", "table", true, selection),
          ),
        );
        expect(transport).toHaveBeenCalledOnce();
        expect(transport.mock.calls[0][0].queries).toHaveLength(1);
        expect(transport.mock.calls[0][0].queries[0].instant).toBe(true);
        expect(transport.mock.calls[0][0].queries[0].filters?.channels).toEqual(expected);
      } finally {
        transport.mockRestore();
      }
    },
  );

  it.each([
    { pluginId: "timeseries", instant: true },
    { pluginId: "table", instant: false },
  ])(
    "preserves custom $pluginId numeric frames in instant=$instant mode with channel-specific coverage",
    async ({ pluginId, instant }) => {
      const metric = "channel_key_official_cost" as const;
      const coverage: MetricBatch["coverage"] = [
        {
          refId: "A",
          metric,
          channel_id: 2,
          channel: "DeepSeek",
          source: "channel_history",
          status: "partial",
          reason: "channel_key_official_reference",
          unit: "currency:financial:¥",
          effective_interval_ms: 60_000,
        },
        {
          refId: "A",
          metric,
          channel_id: 17,
          channel: "GLM",
          source: "channel_history",
          status: "unavailable",
          reason: "channel_key_official_price_unavailable",
          unit: "currency:financial:¥",
          effective_interval_ms: 60_000,
        },
      ];
      const transport = vi.spyOn(SharedMetrics.prototype, "observe").mockReturnValue(
        of({
          streaming: false,
          batch: {
            from: 0,
            to: 60_000,
            coverage,
            series: [
              {
                refId: "A",
                metric,
                labels: {
                  channel_id: "2",
                  channel: "DeepSeek",
                  key: "Key #1 · sk-***abcd",
                  key_identity: "opaque-id",
                },
                points: [{ ts: 0, value: 0 }],
              },
            ],
          },
        }),
      );
      try {
        const result = await firstValueFrom(
          new NewApiDataSource().query(keyPanelRequest(metric, pluginId, instant)),
        );
        expect(result.data).toHaveLength(2);
        expect(result.data[0].fields[1].values).toEqual([0]);
        expect(result.data[0].fields[1].config.displayNameFromDS).toContain("DeepSeek · Key #1");
        expect(result.data[0].fields[1].config.displayNameFromDS).not.toContain("opaque-id");
        expect(result.data[0].meta?.custom?.coverage).toEqual(coverage[0]);
        expect(result.data[1].fields).toEqual([]);
        expect(result.data[1].meta?.custom?.coverage).toEqual(coverage[1]);
        expect(result.data[1].meta?.notices?.[0]).toMatchObject({
          severity: "warning",
          text: expect.stringContaining("GLM"),
        });
      } finally {
        transport.mockRestore();
      }
    },
  );

  it.each([
    { values: [] as Array<number | null>, expected: [] },
    { values: [null, null], expected: [] },
    { values: [0, null], expected: [0, null] },
    { values: [null, 7], expected: [null, 7] },
  ])(
    "keeps missing data out of numeric reducers without hiding actual zero: $values",
    async ({ values, expected }) => {
      const coverage = {
        refId: "A",
        metric: "requests" as const,
        source: "logs" as const,
        status: "partial" as const,
        reason: "completed_log_records_include_retry_attempts",
        effective_interval_ms: 1000,
        unit: "short",
      };
      const transport = vi.spyOn(SharedMetrics.prototype, "observe").mockReturnValue(
        of({
          streaming: true,
          batch: {
            from: 0,
            to: 60_000,
            coverage: [coverage],
            series: [
              {
                refId: "A",
                metric: "requests",
                labels: {},
                points: values.map((value, index) => ({ ts: index * 1000, value })),
              },
            ],
          },
        }),
      );
      try {
        const result = await firstValueFrom(
          new NewApiDataSource().query({
            ...request(),
            targets: [{ refId: "A", metric: "requests" }],
          }),
        );
        expect(
          result.data[0].fields.find((field: Field) => field.type === "number")?.values ?? [],
        ).toEqual(expected);
        expect(result.data[0].length).toBe(expected.length);
        if (!expected.length) expect(result.data[0].fields).toEqual([]);
        const displayed = getFieldDisplayValues({
          fieldConfig: { defaults: { noValue: "—" }, overrides: [] },
          reduceOptions: { calcs: ["sum"], values: false },
          replaceVariables: (value) => value,
          theme: createTheme(),
          data: result.data,
        });
        expect(displayed[0].display.text).toBe(
          expected.length
            ? String(
                expected.filter((value) => value !== null).reduce((sum, value) => sum + value, 0),
              )
            : "—",
        );
        expect(result.data[0].meta?.custom?.coverage).toEqual(coverage);
        expect(result.data[0].meta?.notices?.[0].severity).toBe("info");
        expect(result.state).toBe(LoadingState.Streaming);
      } finally {
        transport.mockRestore();
      }
    },
  );

  it("keeps healthy metrics visible when another data source is unavailable", async () => {
    const transport = vi.spyOn(SharedMetrics.prototype, "observe").mockReturnValue(
      of({
        streaming: true,
        batch: {
          from: 0,
          to: 60_000,
          series: [
            {
              refId: "A",
              metric: "input_tokens_mean",
              labels: {},
              points: [{ ts: 0, value: null }],
            },
            {
              refId: "B",
              metric: "monitor_active_requests",
              labels: {},
              points: [
                { ts: 0, value: 0 },
                { ts: 1000, value: 3 },
              ],
            },
          ],
          coverage: [
            {
              refId: "A",
              metric: "input_tokens_mean",
              source: "request_observations",
              status: "unavailable",
              reason: "dashboard_source_unavailable",
              effective_interval_ms: 1000,
              unit: "count:tokens/request",
            },
            {
              refId: "B",
              metric: "monitor_active_requests",
              source: "prometheus",
              status: "ok",
              reason: "prometheus_sampled",
              effective_interval_ms: 1000,
              unit: "short",
            },
          ],
        },
      }),
    );
    try {
      const result = await firstValueFrom(
        new NewApiDataSource().query({
          ...request(),
          targets: [
            { refId: "A", metric: "input_tokens_mean" },
            { refId: "B", metric: "monitor_active_requests" },
          ],
        }),
      );
      expect(result.error).toBeUndefined();
      expect(result.state).toBe(LoadingState.Streaming);
      const unavailable = result.data.find((frame) => frame.refId === "A")!;
      expect(unavailable.fields).toEqual([]);
      expect(unavailable.meta?.notices).toEqual([
        { severity: "warning", text: i18n.t("Monitoring data is temporarily unavailable.") },
      ]);
      const displayed = getFieldDisplayValues({
        fieldConfig: { defaults: { noValue: "—" }, overrides: [] },
        reduceOptions: { calcs: ["sum"], values: false },
        replaceVariables: (value) => value,
        theme: createTheme(),
        data: [unavailable],
      });
      expect(displayed[0].display.text).toBe("—");
      const healthy = result.data.find((frame) => frame.refId === "B")!;
      expect(healthy.fields.find((field: Field) => field.type === "number")?.values).toEqual([
        0, 3,
      ]);
      expect(healthy.meta?.notices?.[0].severity).toBe("info");
    } finally {
      transport.mockRestore();
    }
  });

  it.each([
    ["ledger_snapshot", "info"],
    ["ledger_snapshot_pending", "info"],
    ["ledger_snapshot_stale", "warning"],
    ["ledger_scope_unavailable", "warning"],
    ["ledger_snapshot_unavailable", "warning"],
    ["prometheus_sampled", "info"],
    ["monitoring_peak_envelope", "info"],
    ["monitoring_history_preparing", "info"],
    ["monitoring_history_snapshot", "info"],
    ["reported_request_token_usage", "info"],
    ["observed_since_collection_started", "info"],
    ["channel_key_aggregation_pending", "info"],
    ["business_nodes_unavailable", "warning"],
    ["business_sources_invalid", "warning"],
    ["observation_queue_dropped", "warning"],
    ["node_observations_incomplete", "warning"],
  ] as const)(
    "distinguishes coverage context from failed collection: %s",
    async (reason, severity) => {
      const transport = vi.spyOn(SharedMetrics.prototype, "observe").mockReturnValue(
        of({
          streaming: false,
          batch: {
            from: 0,
            to: 60_000,
            series: [],
            coverage: [
              {
                refId: "A",
                metric: "requests",
                source: "logs",
                status: "partial",
                reason,
                effective_interval_ms: 1000,
                unit: "short",
              },
            ],
          },
        }),
      );
      try {
        const result = await firstValueFrom(
          new NewApiDataSource().query({
            ...request(),
            targets: [{ refId: "A", metric: "requests" }],
          }),
        );
        expect(result.data).toHaveLength(1);
        expect(result.data[0].fields).toEqual([]);
        expect(result.data[0].meta?.notices?.[0].severity).toBe(severity);
      } finally {
        transport.mockRestore();
      }
    },
  );

  it.each(["stat", "table", "timeseries"])(
    "queries cumulative billing from the ledger in an unsaved %s preview",
    async (type) => {
      const transport = vi
        .spyOn(SharedMetrics.prototype, "observe")
        .mockReturnValue(of({ streaming: false }));
      try {
        await firstValueFrom(
          new NewApiDataSource().query(keyPanelRequest("monitor_billed_cny", type, false)),
        );
        expect(transport.mock.calls[0][0].queries).toEqual([
          {
            refId: "A",
            metric: "ledger_billed_cny",
            instant: type === "stat",
            filters: {},
            hide: false,
          },
        ]);
      } finally {
        transport.mockRestore();
      }
    },
  );

  it("keeps billing rate queries sampled and explains that totals use the ledger", async () => {
    const transport = vi.spyOn(SharedMetrics.prototype, "observe").mockReturnValue(
      of({
        streaming: false,
        batch: {
          from: 0,
          to: 60_000,
          series: [
            {
              refId: "A",
              metric: "monitor_billing_cny_per_minute",
              labels: {},
              points: [{ ts: 0, value: 1.2 }],
            },
          ],
          coverage: [
            {
              refId: "A",
              metric: "monitor_billing_cny_per_minute",
              source: "prometheus",
              status: "ok",
              reason: "prometheus_sampled",
              effective_interval_ms: 1000,
              unit: "suffix:¥/min",
            },
          ],
        },
      }),
    );
    try {
      const result = await firstValueFrom(
        new NewApiDataSource().query(
          keyPanelRequest("monitor_billing_cny_per_minute", "timeseries", false),
        ),
      );
      expect(transport.mock.calls[0][0].queries[0]).toMatchObject({
        metric: "monitor_billing_cny_per_minute",
        instant: false,
      });
      expect(result.data[0].meta?.notices).toContainEqual({
        severity: "info",
        text: i18n.t(
          "Billing rates are estimated from monitoring samples; cumulative billing uses ledger records.",
        ),
      });
    } finally {
      transport.mockRestore();
    }
  });

  it.each([
    ["ledger_snapshot_pending", "unavailable", null],
    ["ledger_snapshot_stale", "partial", 12.34],
    ["ledger_snapshot", "ok", 0],
  ] as const)(
    "renders %s honestly without replacing missing billing with zero",
    async (reason, status, value) => {
      const transport = vi.spyOn(SharedMetrics.prototype, "observe").mockReturnValue(
        of({
          streaming: true,
          batch: {
            from: 1_000,
            to: 60_000,
            coverage: [
              {
                refId: "A",
                metric: "ledger_billed_cny",
                source: "logs",
                status,
                reason,
                unit: "currency:financial:¥",
                effective_interval_ms: 0,
                ...(value !== null
                  ? { snapshot_from: 1_000, snapshot_to: 50_000, snapshot_computed_at: 55_000 }
                  : {}),
              },
            ],
            series: [
              {
                refId: "A",
                metric: "ledger_billed_cny",
                labels: {},
                points: [{ ts: 50_000, value }],
              },
            ],
          },
        }),
      );
      try {
        const result = await firstValueFrom(
          new NewApiDataSource().query({
            ...request(),
            targets: [{ refId: "A", metric: "ledger_billed_cny", instant: true }],
          }),
        );
        const frame = result.data[0];
        expect(frame.meta?.notices?.[0].severity).toBe(status === "partial" ? "warning" : "info");
        expect(frame.meta?.custom?.coverage?.reason).toBe(reason);
        if (value === null) {
          expect(frame.fields).toEqual([]);
          const displayed = getFieldDisplayValues({
            fieldConfig: { defaults: { noValue: "—" }, overrides: [] },
            reduceOptions: { calcs: ["last"], values: false },
            replaceVariables: (text) => text,
            theme: createTheme(),
            data: [frame],
          });
          expect(displayed[0].display.text).toBe("—");
        } else {
          expect(frame.fields.find((field: Field) => field.type === "number")?.values).toEqual([
            value,
          ]);
          expect(frame.fields.find((field: Field) => field.type === "number")?.config.unit).toBe(
            "currency:financial:¥",
          );
          expect(frame.meta?.notices?.[1].text).toBe(
            i18n.t("Snapshot: {{from}} – {{to}}; computed at {{computed}}.", {
              from: formatTimestamp(1),
              to: formatTimestamp(50),
              computed: formatTimestamp(55),
            }),
          );
        }
      } finally {
        transport.mockRestore();
      }
    },
  );

  it("shows the real historical snapshot window and completion time alongside partial coverage", async () => {
    const coverage = {
      refId: "A",
      metric: "monitor_latency_p95_ms" as const,
      source: "prometheus" as const,
      status: "partial" as const,
      reason: "monitoring_partial_range",
      unit: "ms",
      effective_interval_ms: 60_000,
      snapshot_from: 1_000,
      snapshot_to: 3_000,
      snapshot_computed_at: 5_000,
    };
    const transport = vi.spyOn(SharedMetrics.prototype, "observe").mockReturnValue(
      of({
        streaming: true,
        batch: {
          from: 2_000,
          to: 4_000,
          coverage: [coverage],
          series: [
            {
              refId: "A",
              metric: "monitor_latency_p95_ms",
              labels: {},
              points: [{ ts: 2_000, value: 12 }],
            },
          ],
        },
      }),
    );
    try {
      const result = await firstValueFrom(
        new NewApiDataSource().query({
          ...request(),
          targets: [{ refId: "A", metric: "monitor_latency_p95_ms" }],
        }),
      );
      expect(result.data[0].meta?.notices).toEqual([
        {
          severity: "warning",
          text: i18n.t("Monitoring covers only part of the selected time range."),
        },
        {
          severity: "info",
          text: i18n.t("Snapshot: {{from}} – {{to}}; computed at {{computed}}.", {
            from: formatTimestamp(1),
            to: formatTimestamp(3),
            computed: formatTimestamp(5),
          }),
        },
      ]);
      expect(result.data[0].meta?.custom?.coverage).toEqual(coverage);
      expect(result.data[0].fields.find((field: Field) => field.type === "number")?.values).toEqual(
        [12],
      );
    } finally {
      transport.mockRestore();
    }
  });

  it.each([
    ["monitor_success_rate", "%", 99.8],
    ["monitor_latency_p95_ms", "ms", 450],
  ] as const)(
    "renders the server's %s aggregate without averaging node values or filling gaps",
    async (metric, unit, total) => {
      const previous = useAuthStore.getState().auth.user;
      const transport = vi.spyOn(SharedMetrics.prototype, "observe").mockReturnValue(
        of<MetricUpdate>({
          streaming: false,
          batch: {
            from: 0,
            to: 60_000,
            series: [
              {
                refId: "A",
                metric,
                labels: { node: "home" },
                points: [
                  { ts: 0, value: 100 },
                  { ts: 10_000, value: 100 },
                ],
              },
              {
                refId: "A",
                metric,
                labels: { node: "us" },
                points: [
                  { ts: 0, value: 50 },
                  { ts: 10_000, value: 50 },
                ],
              },
              {
                refId: "TOTAL1",
                metric,
                labels: {},
                points: [
                  { ts: 0, value: total },
                  { ts: 10_000, value: null },
                ],
              },
            ],
            coverage: ["A", "TOTAL1"].map((refId) => ({
              refId,
              metric,
              source: "prometheus" as const,
              status: "ok" as const,
              reason: "prometheus_sampled",
              unit,
              effective_interval_ms: 10_000,
            })),
          },
        }),
      );
      try {
        useAuthStore
          .getState()
          .auth.setUser({ id: 1, username: "root", email: "", role: ROLE.SUPER_ADMIN });
        const input = keyPanelRequest(metric, "timeseries", false, ["2"]);
        input.targets = [
          { refId: "A", metric, groupBy: "node", filters: { nodes: ["home", "us"] } },
          { refId: "TOTAL1", metric, filters: { nodes: ["home", "us"] } },
        ];
        const response = await firstValueFrom(new NewApiDataSource().query(input));
        const queries = transport.mock.calls[0][0].queries;
        expect(queries[1].filters).toEqual(queries[0].filters);
        expect(queries[1].filters).toMatchObject({ channels: [2], nodes: ["home", "us"] });
        expect(queries[1].groupBy).toBeUndefined();
        const value = response.data[2].fields[1];
        expect(value.config.displayNameFromDS).toContain(i18n.t("Overall"));
        expect(response.data[0].fields[1].config.displayNameFromDS).toContain("home");
        expect(value.values).toEqual([total, null]);
      } finally {
        transport.mockRestore();
        useAuthStore.getState().auth.setUser(previous);
      }
    },
  );

  it.each([
    ["monitor_container_cpu_cores", "cores"],
    ["monitor_container_memory_working_set_bytes", "bytes"],
  ] as const)(
    "renders %s totals and distinct node/container identities without making missing samples zero",
    async (metric, unit) => {
      const previous = useAuthStore.getState().auth.user;
      const batch: MetricBatch = {
        from: 0,
        to: 60_000,
        series: [
          { refId: "A", metric, labels: {}, points: [{ ts: 0, value: 3 }] },
          { refId: "B", metric, labels: { node: "home" }, points: [{ ts: 0, value: 1 }] },
          {
            refId: "C",
            metric,
            labels: { container: "gateway", node: "home" },
            points: [{ ts: 0, value: 0 }],
          },
          {
            refId: "C",
            metric,
            labels: { container: "gateway", node: "us" },
            points: [{ ts: 0, value: 2 }],
          },
          {
            refId: "C",
            metric,
            labels: { container: "redis", node: "us" },
            points: [{ ts: 0, value: null }],
          },
        ],
        coverage: ["A", "B", "C"].map((refId) => ({
          refId,
          metric,
          source: "prometheus" as const,
          status: "ok" as const,
          reason: "prometheus_sampled",
          unit,
          effective_interval_ms: 10_000,
        })),
      };
      const transport = vi
        .spyOn(SharedMetrics.prototype, "observe")
        .mockReturnValue(of({ streaming: false, batch }));
      try {
        useAuthStore
          .getState()
          .auth.setUser({ id: 1, username: "root", email: "", role: ROLE.SUPER_ADMIN });
        const input = keyPanelRequest(metric, "timeseries", false, ["2"]);
        input.targets = [
          { refId: "A", metric },
          { refId: "B", metric, groupBy: "node" },
          { refId: "C", metric, groupBy: "container" },
        ];
        const response = await firstValueFrom(new NewApiDataSource().query(input));
        expect(
          transport.mock.calls[0][0].queries.map(({ groupBy, filters }) => ({ groupBy, filters })),
        ).toEqual([
          { groupBy: undefined, filters: {} },
          { groupBy: "node", filters: {} },
          { groupBy: "container", filters: {} },
        ]);
        const values = response.data
          .slice(0, 4)
          .map((frame) => frame.fields.find((field: Field) => field.type === "number")!);
        expect(values.map((field: Field) => field.config.unit)).toEqual([unit, unit, unit, unit]);
        expect(values[0].config.displayNameFromDS).toContain(i18n.t("Overall"));
        expect(values[1].config.displayNameFromDS).toContain(`home · ${i18n.t("Total")}`);
        expect(values[2].config.displayNameFromDS).toContain("home · gateway");
        expect(values[3].config.displayNameFromDS).toContain("us · gateway");
        expect(values[2].values).toEqual([0]);
        expect(response.data[4].fields).toEqual([]);
        useAuthStore
          .getState()
          .auth.setUser({ id: 2, username: "admin", email: "", role: ROLE.ADMIN });
        const denied = await firstValueFrom(
          new NewApiDataSource().query({ ...input, targets: [input.targets[2]] }),
        );
        expect(denied.state).toBe(LoadingState.Error);
        expect(transport).toHaveBeenCalledTimes(1);
        transport.mockReturnValue(of({ streaming: false }));
        const total = await firstValueFrom(
          new NewApiDataSource().query({ ...input, targets: [input.targets[0]] }),
        );
        expect(total.error).toBeUndefined();
        expect(transport).toHaveBeenCalledTimes(2);
      } finally {
        transport.mockRestore();
        useAuthStore.getState().auth.setUser(previous);
      }
    },
  );

  it("uses node-wide scope without silently removing user filters and forwards summary mode", async () => {
    const scene = new EmbeddedScene({
      body: new SceneFlexLayout({ children: [] }),
      $variables: new SceneVariableSet({
        variables: [
          new CustomVariable({
            name: "models",
            query: "model-a",
            value: ["model-a"],
            text: ["model-a"],
            isMulti: true,
          }),
          new CustomVariable({
            name: "channels",
            query: "2",
            value: ["2"],
            text: ["2"],
            isMulti: true,
          }),
          new CustomVariable({
            name: "users",
            query: "alice",
            value: ["alice"],
            text: ["alice"],
            isMulti: true,
          }),
        ],
      }),
    });
    const transport = vi
      .spyOn(SharedMetrics.prototype, "observe")
      .mockReturnValue(of({ streaming: false }));
    try {
      await firstValueFrom(
        new NewApiDataSource().query({
          ...request(),
          scopedVars: { __sceneObject: new SafeSerializableSceneObject(scene) },
          targets: [
            { refId: "A", metric: "monitor_active_requests", instant: true },
            { refId: "B", metric: "monitor_network_receive_bytes", instant: true },
            { refId: "C", metric: "monitor_latency_p95_ms", instant: true },
            { refId: "D", metric: "monitor_container_cpu_cores", instant: true },
            { refId: "E", metric: "monitor_container_memory_working_set_bytes", instant: true },
          ],
        }),
      );
      expect(transport.mock.calls[0][0].queries).toEqual([
        {
          refId: "A",
          metric: "monitor_active_requests",
          instant: true,
          filters: { users: ["alice"] },
          hide: false,
        },
        {
          refId: "B",
          metric: "monitor_network_receive_bytes",
          instant: true,
          filters: { users: ["alice"] },
          hide: false,
        },
        {
          refId: "C",
          metric: "monitor_latency_p95_ms",
          instant: true,
          filters: { users: ["alice"], models: ["model-a"], channels: [2] },
          hide: false,
        },
        {
          refId: "D",
          metric: "monitor_container_cpu_cores",
          instant: true,
          filters: { users: ["alice"] },
          hide: false,
        },
        {
          refId: "E",
          metric: "monitor_container_memory_working_set_bytes",
          instant: true,
          filters: { users: ["alice"] },
          hide: false,
        },
      ]);
    } finally {
      transport.mockRestore();
    }
  });

  it.each([
    {
      metric: "channel_key_tokens" as MetricName,
      labels: { key: "Key #1 · sk-***abcd", key_identity: "opaque-key-identity" } as Record<
        string,
        string
      >,
      readable: "Key #1 · sk-***abcd",
    },
    {
      metric: "channel_account_balance_decrease" as MetricName,
      labels: {
        account: "Key #1 / Key #3",
        account_identity: "opaque-account-identity",
        currency: "CNY",
      } as Record<string, string>,
      readable: "Key #1 / Key #3",
    },
    {
      metric: "channel_key_tokens" as MetricName,
      labels: { key: "Unknown key", key_identity: "unknown" } as Record<string, string>,
      readable: "未知 Key",
    },
  ])(
    "keeps $metric stable identities out of the legend while retaining them in series metadata",
    async ({ metric, labels, readable }) => {
      const previousLanguage = i18n.language;
      await i18n.init({
        lng: "zh",
        resources: { zh: { translation: { "Unknown key": "未知 Key" } } },
      });
      const transport = vi.spyOn(SharedMetrics.prototype, "observe").mockReturnValue(
        of({
          streaming: false,
          batch: {
            from: 0,
            to: 60_000,
            series: [
              {
                refId: "A",
                metric,
                labels,
                points: [
                  { ts: 1000, value: 0 },
                  { ts: 2000, value: null },
                ],
              },
            ],
            coverage: [
              {
                refId: "A",
                metric,
                source: "channel_history",
                status: "partial",
                effective_interval_ms: 1000,
                unit: "short",
              },
            ],
          },
        }),
      );
      try {
        const result = await firstValueFrom(
          new NewApiDataSource().query({
            ...request(),
            targets: [{ refId: "A", metric }],
          }),
        );
        const field = result.data[0].fields[1];
        expect(field.config.displayNameFromDS).toContain(readable);
        expect(field.config.displayNameFromDS).not.toContain("opaque-");
        expect(field.labels).toEqual(labels);
        expect(field.values).toEqual([0, null]);
      } finally {
        transport.mockRestore();
        if (previousLanguage) await i18n.changeLanguage(previousLanguage);
      }
    },
  );

  it("formats per-request Token axes compactly while preserving the coverage unit", async () => {
    const coverage = {
      refId: "A",
      metric: "input_tokens_mean" as const,
      source: "request_observations" as const,
      status: "partial" as const,
      effective_interval_ms: 1000,
      unit: "count:tokens/request",
    };
    const transport = vi.spyOn(SharedMetrics.prototype, "observe").mockReturnValue(
      of({
        streaming: false,
        batch: {
          from: 0,
          to: 60_000,
          coverage: [coverage],
          series: [
            {
              refId: "A",
              metric: "input_tokens_mean",
              labels: {},
              points: [
                { ts: 1000, value: 125000 },
                { ts: 2000, value: 0 },
                { ts: 3000, value: null },
              ],
            },
          ],
        },
      }),
    );
    try {
      const result = await firstValueFrom(
        new NewApiDataSource().query({
          ...request(),
          targets: [{ refId: "A", metric: "input_tokens_mean" }],
        }),
      );
      const field = result.data[0].fields[1];
      expect(field.config.unit).toBe("short");
      const formatted = getValueFormat(field.config.unit!)(125000, 0);
      expect(formatted.text).toBe("125");
      expect(formatted.suffix?.trim().toUpperCase()).toBe("K");
      expect(field.values).toEqual([125000, 0, null]);
      expect(result.data[0].meta?.custom?.coverage).toEqual(coverage);
    } finally {
      transport.mockRestore();
    }
  });

  it("keeps native panel navigation inside the dashboard without changing the host browser route", () => {
    const url = window.location.href;
    const entries = window.history.length;
    const changed = vi.fn();
    const unlisten = locationService.getHistory().listen(changed);
    try {
      locationService.partial({ editPanel: "panel-1", tab: "queries" });
      expect(locationService.getSearchObject()).toMatchObject({
        editPanel: "panel-1",
        tab: "queries",
      });
      expect(changed).toHaveBeenCalledOnce();
      expect(window.location.href).toBe(url);
      expect(window.history.length).toBe(entries);
      locationService.partial({ editPanel: null, tab: null });
      expect(locationService.getSearchObject()).not.toHaveProperty("editPanel");
      expect(changed).toHaveBeenCalledTimes(2);
      expect(window.location.href).toBe(url);
    } finally {
      unlisten();
      locationService.partial({ editPanel: null, tab: null }, true);
    }
  });

  it("provides the native application event bus for panel interactions and retains subscribers across initialization", async () => {
    class PanelInteraction extends BusEventWithPayload<{ panelId: string }> {
      static type = "panel-interaction";
    }
    await initializeNativeRuntime();
    const bus = getAppEvents();
    expect(bus).toBeDefined();
    const received = vi.fn();
    const subscription = bus.subscribe(PanelInteraction, received);
    try {
      await initializeNativeRuntime();
      getAppEvents().publish(new PanelInteraction({ panelId: "panel-1" }));
      expect(received).toHaveBeenCalledOnce();
      expect(received.mock.calls[0][0].payload).toEqual({ panelId: "panel-1" });
    } finally {
      subscription.unsubscribe();
    }
  });

  it("formats yuan as currency with the requested precision rather than printing an unknown unit identifier", () => {
    expect(getValueFormat("currency:financial:¥")(1234.567, 4)).toMatchObject({
      prefix: "¥",
      text: "1,234.5670",
    });
    expect(getValueFormat("currency:financial:¥")(0.000032, 6)).toMatchObject({
      prefix: "¥",
      text: "0.000032",
    });
  });

  it("formats billing rates with the yuan-per-minute unit after the amount", () => {
    for (const [value, decimals, text] of [
      [4, 0, "4"],
      [0, 0, "0"],
      [-0.25, 2, "-0.25"],
      [0.000032, 6, "0.000032"],
    ] as const) {
      const formatted = getValueFormat("suffix:¥/min")(value, decimals);
      expect(formatted).toMatchObject({ text, suffix: " ¥/min" });
      expect(formatted.prefix).toBeUndefined();
    }
  });

  it("replaces a stable multi-query snapshot even when its first frame is removed or it becomes empty", () => {
    const packets = new Subject<DataQueryResponse>();
    const datasource = { query: () => packets } as unknown as DataSourceApi;
    const results: PanelData[] = [];
    const subscription = runRequest(datasource, request()).subscribe((value) =>
      results.push(value),
    );
    const key = "new-api-dashboard-batch";
    packets.next({ key, data: [frame("A", 1), frame("B", 2)], state: LoadingState.Streaming });
    packets.next({ key, data: [frame("B", 3)], state: LoadingState.Streaming });
    packets.next({ key, data: [], state: LoadingState.Streaming });
    expect(results[1].series.map((item) => item.refId)).toEqual(["B"]);
    expect(results[1].series[0].fields[0].values).toEqual([3]);
    expect(results[2].series).toEqual([]);
    subscription.unsubscribe();
  });

  it("merges packets, replaces the same key, and removes hidden query frames", () => {
    const packets = new Subject<DataQueryResponse>();
    const datasource = { query: () => packets } as unknown as DataSourceApi;
    const results: PanelData[] = [];
    const subscription = runRequest(datasource, request()).subscribe((value) =>
      results.push(value),
    );

    packets.next({
      key: "A",
      data: [frame("A", 1), frame("hidden", 9)],
      state: LoadingState.Streaming,
    });
    packets.next({ key: "B", data: [frame("B", 2)], state: LoadingState.Streaming });
    packets.next({ key: "A", data: [frame("A", 3)], state: LoadingState.Streaming });

    expect(results).toHaveLength(3);
    expect(results[2].state).toBe(LoadingState.Streaming);
    expect(results[2].series.map((item) => [item.refId, item.fields[0].values[0]])).toEqual([
      ["A", 3],
      ["B", 2],
    ]);
    subscription.unsubscribe();
  });

  it("reports malformed packets as an error rather than treating objects as data arrays", () => {
    const packets = new Subject<DataQueryResponse>();
    const datasource = { query: () => packets } as unknown as DataSourceApi;
    const results: PanelData[] = [];
    const errorLog = vi.spyOn(console, "error").mockImplementation(() => undefined);
    const subscription = runRequest(datasource, request()).subscribe((value) =>
      results.push(value),
    );
    try {
      packets.next({ data: {} } as unknown as DataQueryResponse);
      expect(results).toHaveLength(1);
      expect(results[0].state).toBe(LoadingState.Error);
      expect(results[0].error?.message).toContain("Expected response data to be array");
    } finally {
      subscription.unsubscribe();
      errorLog.mockRestore();
    }
  });

  it("releases its datasource subscription when the panel stops listening", () => {
    const dispose = vi.fn();
    const opened = vi.fn();
    const source = new Observable<DataQueryResponse>(() => {
      opened();
      return dispose;
    });
    const datasource = { query: () => source } as unknown as DataSourceApi;
    const subscription = runRequest(datasource, request()).subscribe();
    expect(opened).toHaveBeenCalledTimes(1);
    subscription.unsubscribe();
    expect(dispose).toHaveBeenCalledTimes(1);
  });

  it("returns an empty completed result without querying when there are no targets", async () => {
    const query = vi.fn();
    const datasource = { query } as unknown as DataSourceApi;
    const input = request();
    input.targets = [];
    const result = await firstValueFrom(runRequest(datasource, input));
    expect(result.state).toBe(LoadingState.Done);
    expect(result.series).toEqual([]);
    expect(query).not.toHaveBeenCalled();
  });
});
