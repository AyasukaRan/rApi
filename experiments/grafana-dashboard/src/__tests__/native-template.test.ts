// @vitest-environment jsdom
import { describe, expect, it, vi } from "vitest";
import { dateTime } from "@grafana/data";
import { act, createElement } from "react";
import { createRoot } from "react-dom/client";
import { I18nextProvider } from "react-i18next";
import {
  CustomVariable,
  EmbeddedScene,
  QueryVariable,
  SafeSerializableSceneObject,
  SceneFlexLayout,
  SceneGridItem,
  SceneQueryRunner,
  SceneTimePicker,
  SceneTimeRange,
  SceneVariableSet,
  VizPanel,
} from "@grafana/scenes";
import { SceneTemplateService } from "../adapters/scene-template";
import { getPanelQueryRunner } from "../adapters/serialization";
import {
  channelKeyMetricNames,
  monitoringMetricNames,
  metricNames,
  createAnalyticsPanels,
  createDashboard,
  createPanel,
  withCacheHitPercentiles,
  withMonitoringTotals,
  withNetThroughputPanels,
  withLedgerHealthPanels,
  withChannelKeyReport,
  type DashboardConfig,
} from "../dashboard-config";
import { HostDashboard } from "../host-dashboard";
import { migrateLedgerBillingTotals } from "../ledger-billing-migration";
import { subscribeAnalyticsScope } from "../analytics-scope";
import { PanelDataQueriesTab } from "../adapters/query-tab";
import { ROLE } from "@/lib/roles";
import { useAuthStore } from "@/stores/auth-store";
import i18n from "i18next";

vi.hoisted(() => {
  vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true);
  // jsdom lacks viewport APIs used by Scenes at module load; no Scene or interpolation code is mocked.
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

function scene(value = ["alice", "bob"]) {
  return new EmbeddedScene({
    body: new SceneFlexLayout({ children: [] }),
    $variables: new SceneVariableSet({
      variables: [
        new CustomVariable({
          name: "users",
          query: "alice,bob",
          value,
          text: value,
          isMulti: true,
        }),
      ],
    }),
    $timeRange: new SceneTimeRange({ from: "2026-12-01T00:00:00Z", to: "2026-12-01T01:00:00Z" }),
  });
}

describe("native editor template adapter", () => {
  it("requests cache-hit percentiles for each node and the merged overall distribution", () => {
    const panel = createDashboard("Dashboard", true, true).panels.find((candidate) =>
      candidate.targets.some((target) => target.metric === "monitor_cache_hit_percent"),
    )!;
    expect(panel.targets.map(({ metric, groupBy }) => [metric, groupBy])).toEqual([
      ["monitor_cache_hit_percent", "node"],
      ["monitor_cache_hit_p95_percent", "node"],
      ["monitor_cache_hit_p99_percent", "node"],
      ["monitor_cache_hit_percent", undefined],
      ["monitor_cache_hit_p95_percent", undefined],
      ["monitor_cache_hit_p99_percent", undefined],
    ]);
    expect(panel.fieldConfig.defaults.custom).toMatchObject({ spanNulls: false });
  });

  it("extends saved cache-hit panels once while retaining scopes, custom layout and hidden percentile choices", () => {
    const panel = createPanel(901, "timeseries", "Custom cache");
    panel.gridPos = { x: 3, y: 24, w: 21, h: 9 };
    panel.description = "My custom note";
    panel.fieldConfig.defaults.custom = { stacking: { mode: "normal", group: "A" } };
    panel.targets = [
      {
        refId: "CACHE1",
        metric: "monitor_cache_hit_percent",
        groupBy: "node",
        filters: { nodes: ["us", "home"] },
      },
      {
        refId: "B",
        metric: "monitor_cache_hit_p95_percent",
        groupBy: "node",
        filters: { nodes: ["home", "us"] },
        hide: true,
      },
      { refId: "C", metric: "monitor_cache_hit_percent", filters: { models: ["deepseek-flash"] } },
      {
        refId: "D",
        metric: "monitor_cache_hit_percent",
        filters: { nodes: ["hidden"] },
        hide: true,
      },
    ];
    const document = { ...createDashboard("Custom"), panels: [panel] };
    const before = structuredClone(document);
    const result = withCacheHitPercentiles(document);
    expect(document).toEqual(before);
    expect(result.panels[0]).toEqual({
      ...panel,
      targets: [
        ...panel.targets,
        { ...panel.targets[0], refId: "CACHE2", metric: "monitor_cache_hit_p99_percent" },
        { ...panel.targets[2], refId: "CACHE3", metric: "monitor_cache_hit_p95_percent" },
        { ...panel.targets[2], refId: "CACHE4", metric: "monitor_cache_hit_p99_percent" },
      ],
      fieldConfig: {
        ...panel.fieldConfig,
        overrides: ["CACHE2", "CACHE3", "CACHE4"].map((refId) => ({
          matcher: { id: "byFrameRefID", options: refId },
          properties: [{ id: "custom.stacking", value: { mode: "none", group: "A" } }],
        })),
      },
    });
    expect(withCacheHitPercentiles(result)).toBe(result);
    const totalled = withCacheHitPercentiles(withMonitoringTotals(document));
    expect(totalled.panels[0].targets).toContainEqual(
      expect.objectContaining({
        metric: "monitor_cache_hit_p99_percent",
        groupBy: undefined,
        filters: { nodes: ["us", "home"] },
      }),
    );
    expect(withCacheHitPercentiles(withMonitoringTotals(totalled))).toBe(totalled);
  });

  it("does not overflow a saved query limit or reinterpret non-timeseries cache panels", () => {
    const panel = createPanel(901, "timeseries", "Full panel");
    panel.targets = Array.from({ length: 14 }, (_, index) => ({
      refId: `Q${index}`,
      metric: "monitor_requests_rate",
    }));
    panel.targets.push({ refId: "CACHE", metric: "monitor_cache_hit_percent" });
    const table = {
      ...createPanel(902, "table", "Cache table"),
      targets: [{ refId: "A", metric: "monitor_cache_hit_percent" as const }],
    };
    const document = { ...createDashboard("Custom"), panels: [panel, table] };
    expect(withCacheHitPercentiles(document)).toBe(document);
    panel.targets.pop();
    panel.targets[0] = { refId: "CACHE", metric: "monitor_cache_hit_percent" };
    expect(withCacheHitPercentiles(document).panels[0].targets).toHaveLength(16);
  });

  it("places net throughput below the original pair with overall, model and authorized node series", () => {
    for (const canReadNodes of [false, true]) {
      const dashboard = createDashboard("Dashboard", true, canReadNodes);
      for (const [direction, x] of [
        ["output", 0],
        ["input", 12],
      ] as const) {
        const metric = `monitor_net_${direction}_tps`;
        const panel = dashboard.panels.find((item) => item.targets[0].metric === metric)!;
        expect(panel.type).toBe("timeseries");
        expect(panel.title).toBe(i18n.t(`Net ${direction} throughput`));
        expect(panel.gridPos).toEqual({ x, y: 40, w: 12, h: 8 });
        expect(panel.targets.map((target) => target.groupBy)).toEqual(
          canReadNodes ? [undefined, "model", "node"] : [undefined, "model"],
        );
        expect(panel.targets.every((target) => target.metric === metric && !target.instant)).toBe(
          true,
        );
        expect(panel.options.legend).toMatchObject({
          displayMode: "table",
          calcs: ["lastNotNull"],
        });
        expect(withNetThroughputPanels(dashboard)).toBe(dashboard);
      }
    }
  });

  it("adds net throughput once to saved charts without moving panels or losing local filters", () => {
    const source = createPanel(1_000_000, "timeseries", "My input");
    source.gridPos = { x: 2, y: 35, h: 6, w: 8 };
    source.targets = [
      { refId: "A", metric: "monitor_input_tps", filters: { models: ["deepseek"] } },
      {
        refId: "B",
        metric: "monitor_input_tps",
        filters: { models: ["deepseek"] },
        groupBy: "model",
      },
      { refId: "C", metric: "monitor_output_tps", hide: true },
    ];
    const summary = createPanel(1, "stat", "My output");
    summary.targets = [{ refId: "A", metric: "monitor_output_tps", instant: true }];
    const saved = { ...createDashboard("Saved"), panels: [summary, source] };
    const previous = structuredClone(saved);
    const result = withNetThroughputPanels(saved);
    expect(saved).toEqual(previous);
    expect(result.panels.slice(0, 2)).toEqual(previous.panels);
    expect(result.panels).toHaveLength(3);
    const appended = result.panels[2];
    expect(appended.gridPos.y).toBe(41);
    expect(appended.id).toBeLessThanOrEqual(1_000_000);
    expect([1, 1_000_000]).not.toContain(appended.id);
    expect(appended.targets).toEqual(
      source.targets.slice(0, 2).map((target) => ({ ...target, metric: "monitor_net_input_tps" })),
    );
    expect(withNetThroughputPanels(result)).toBe(result);
    const full = {
      ...saved,
      panels: [
        source,
        ...Array.from({ length: 47 }, (_, index) => ({ ...summary, id: index + 1 })),
      ],
    };
    expect(withNetThroughputPanels(full)).toBe(full);
  });

  it("includes an overall query beside every node or model monitoring breakdown", () => {
    const dashboard = createDashboard("Dashboard", true, true);
    for (const panel of dashboard.panels) {
      for (const target of panel.targets) {
        if (
          !target.groupBy ||
          !target.metric.startsWith("monitor_") ||
          target.metric === "monitor_collector_up"
        )
          continue;
        expect(
          panel.targets.some(
            (candidate) =>
              candidate.metric === target.metric &&
              !candidate.groupBy &&
              Boolean(candidate.instant) === Boolean(target.instant),
          ),
          `${panel.title}: ${target.metric}`,
        ).toBe(true);
      }
    }
  });

  it("adds backend totals to saved breakdowns once, retaining filters, hidden totals and custom layouts", () => {
    const document = createDashboard("Custom");
    const panel = createPanel(900, "timeseries", "Custom CPU and latency");
    panel.gridPos = { x: 8, y: 37, w: 16, h: 9 };
    panel.fieldConfig.defaults.custom = { stacking: { mode: "normal", group: "A" } };
    panel.targets = [
      {
        refId: "TOTAL1",
        metric: "monitor_container_cpu_cores",
        groupBy: "node",
        filters: { nodes: ["us", "home"] },
      },
      {
        refId: "B",
        metric: "monitor_container_cpu_cores",
        groupBy: "container",
        filters: { models: [], nodes: ["home", "us"] },
      },
      {
        refId: "C",
        metric: "monitor_container_cpu_cores",
        groupBy: "node",
        filters: { nodes: ["us"] },
      },
      { refId: "D", metric: "monitor_latency_p95_ms", groupBy: "node" },
      { refId: "E", metric: "monitor_latency_p95_ms", hide: true },
      { refId: "F", metric: "monitor_collector_up", groupBy: "node" },
      { refId: "G", metric: "ledger_billed_cny", groupBy: "node" },
      { refId: "H", metric: "monitor_requests_rate", groupBy: "model", hide: true },
      {
        refId: "I",
        metric: "monitor_container_cpu_cores",
        groupBy: "node",
        filters: { nodes: ["us"] },
        instant: true,
      },
    ];
    document.panels = [panel];
    const before = structuredClone(document);
    const result = withMonitoringTotals(document);
    expect(document).toEqual(before);
    expect(result.panels[0]).toEqual({
      ...panel,
      targets: [
        ...panel.targets,
        { ...panel.targets[0], refId: "TOTAL2", groupBy: undefined },
        { ...panel.targets[2], refId: "TOTAL3", groupBy: undefined },
        { ...panel.targets[8], refId: "TOTAL4", groupBy: undefined },
      ],
      fieldConfig: {
        ...panel.fieldConfig,
        overrides: ["TOTAL2", "TOTAL3", "TOTAL4"].map((refId) => ({
          matcher: { id: "byFrameRefID", options: refId },
          properties: [{ id: "custom.stacking", value: { mode: "none", group: "A" } }],
        })),
      },
    });
    expect(withMonitoringTotals(result)).toBe(result);
  });

  it("keeps saved panels and filter combinations within server query limits", () => {
    const fullPanel = createPanel(1, "timeseries", "Full panel");
    fullPanel.targets = Array.from({ length: 16 }, (_, index) => ({
      refId: `Q${index}`,
      metric: "monitor_requests_rate",
      groupBy: "node",
    }));
    const document = { ...createDashboard("Custom"), panels: [fullPanel] };
    expect(withMonitoringTotals(document)).toBe(document);
    document.panels = Array.from({ length: 32 }, (_, index) => ({
      ...createPanel(index + 1, "timeseries", `Model ${index}`),
      targets: [
        {
          refId: "A",
          metric: "monitor_requests_rate",
          groupBy: "node",
          filters: { models: [`model-${index}`] },
        },
      ],
    }));
    expect(withMonitoringTotals(document)).toBe(document);
    document.panels.pop();
    const result = withMonitoringTotals(document);
    expect(result.panels[0].targets).toHaveLength(2);
    expect(result.panels.slice(1).every((panel) => panel.targets.length === 1)).toBe(true);
    expect(withMonitoringTotals(result)).toBe(result);
  });

  it("opens older valid layouts without a field override list", () => {
    const document = createDashboard("Custom");
    const panel = createPanel(1, "timeseries", "Concurrency");
    panel.targets = [{ refId: "A", metric: "monitor_active_requests", groupBy: "node" }];
    document.panels = [panel];
    const saved = JSON.parse(JSON.stringify(document));
    saved.panels[0].fieldConfig = {};
    const result = withMonitoringTotals(saved);
    expect(result.panels[0].targets).toHaveLength(2);
    expect(result.panels[0].fieldConfig.overrides).toHaveLength(1);
    expect(withMonitoringTotals(result)).toBe(result);
  });

  it("offers bounded monitoring ranges and restores legacy whole-today selections as today so far", () => {
    const document = createDashboard("Dashboard", true, true);
    document.time = { from: "now/d", to: "now/d" };
    const model = new HostDashboard(
      { revision: 1, dashboard: document },
      { save: vi.fn(), load: vi.fn() },
    );
    expect(model.serialize().time).toEqual({ from: "now/d", to: "now" });
    const picker = model.state.controls.state.items.find(
      (item): item is SceneTimePicker => item instanceof SceneTimePicker,
    );
    expect(picker?.state.quickRanges?.map(({ from, to }) => [from, to])).toEqual([
      ["now-15m", "now"],
      ["now-1h", "now"],
      ["now-6h", "now"],
      ["now-24h", "now"],
      ["now/d", "now"],
      ["now-1d/d", "now-1d/d"],
      ["now-7d", "now"],
      ["now-30d", "now"],
    ]);
    model.startEditing();
    model.state.$timeRange!.setState({ from: "now-15m", to: "now" });
    model.cancel();
    expect(model.serialize().time).toEqual({ from: "now-15m", to: "now" });
    model.applyScopeSearch({ from: "2026-12-03T00:00:00Z", to: "2026-12-04T00:00:00Z" });
    model.applyScopeSearch({});
    expect(model.serialize().time).toEqual({ from: "now/d", to: "now" });
  });

  it("applies changed URL ranges as a pair without replaying them over a manual viewing scope", async () => {
    const document = createDashboard("Dashboard", false, false);
    const model = new HostDashboard(
      { revision: 1, dashboard: document },
      {
        save: vi.fn(async (revision: number, dashboard: DashboardConfig) => ({
          revision: revision + 1,
          dashboard,
        })),
        load: vi.fn(async () => ({ revision: 3, dashboard: document })),
      },
    );
    const search = {
      from: "2026-12-03T00:00:00Z",
      to: "2026-12-03T06:00:00Z",
      "var-users": "alice",
    };
    const report = vi.fn();
    const stop = subscribeAnalyticsScope(model, report);
    try {
      model.applyScopeSearch(search);
      expect(report.mock.lastCall?.[0]).toMatchObject({
        from: Date.parse(search.from),
        to: Date.parse(search.to),
        users: ["alice"],
      });
      model.state.$timeRange!.updateFromUrl({ from: "now-15m", to: "now" });
      (model.state.$variables!.getByName("users") as QueryVariable).changeValueTo(["bob"]);
      model.applyScopeSearch({ ...search, editPanel: "1" });
      expect(model.serialize().time).toEqual({ from: "now-15m", to: "now" });
      expect(report.mock.lastCall?.[0].users).toEqual(["bob"]);
      const changed = { ...search, from: "2026-12-03T02:00:00Z" };
      model.applyScopeSearch(changed);
      expect(report.mock.lastCall?.[0]).toMatchObject({
        from: Date.parse(changed.from),
        to: Date.parse(search.to),
        users: ["bob"],
      });
      model.applyScopeSearch({ ...changed, from: "not-a-time", to: "also-invalid" });
      expect(report.mock.lastCall?.[0]).toMatchObject({
        from: Date.parse(changed.from),
        to: Date.parse(search.to),
      });
      model.applyScopeSearch(changed);
      model.state.$timeRange!.updateFromUrl({ from: "now-1h", to: "now" });
      model.startEditing();
      model.cancel();
      await model.save();
      await model.reload();
      model.applyScopeSearch(changed);
      expect(model.serialize().time).toEqual({ from: "now-1h", to: "now" });
      expect(report.mock.lastCall?.[0]).toMatchObject({ users: ["bob"], editing: false });
    } finally {
      stop();
    }
  });

  it("shares the scene time and selection with reports and rebinds after cancelling edits", () => {
    const document = createDashboard("Dashboard", true, true);
    document.time = { from: "2026-12-04T00:00:00Z", to: "2026-12-04T06:00:00Z" };
    const model = new HostDashboard(
      { revision: 1, dashboard: document },
      { save: vi.fn(), load: vi.fn() },
    );
    const originalPanels = model.serialize().panels;
    const report = vi.fn();
    const stop = subscribeAnalyticsScope(model, report);
    expect(report).toHaveBeenLastCalledWith({
      from: Date.parse(document.time.from),
      to: Date.parse(document.time.to),
      users: [],
      models: [],
      groups: [],
      channels: [],
      nodes: [],
      editing: false,
    });
    (model.state.$variables!.getByName("users") as QueryVariable).setState({
      value: ["alice"],
      text: ["Alice"],
    });
    expect(report.mock.lastCall?.[0].users).toEqual(["alice"]);
    (model.state.$variables!.getByName("channels") as QueryVariable).setState({
      value: ["2", "17"],
      text: ["DS", "GLM"],
    });
    expect(report.mock.lastCall?.[0].channels).toEqual([2, 17]);
    model.startEditing();
    expect(report.mock.lastCall?.[0].editing).toBe(true);
    model.cancel();
    expect(report.mock.lastCall?.[0]).toMatchObject({
      users: ["alice"],
      channels: [2, 17],
      editing: false,
    });
    (model.state.$variables!.getByName("users") as QueryVariable).setState({
      value: ["bob"],
      text: ["Bob"],
    });
    expect(report.mock.lastCall?.[0].users).toEqual(["bob"]);
    expect(model.serialize().panels).toEqual(originalPanels);
    stop();
    report.mockClear();
    model.startEditing();
    expect(report).not.toHaveBeenCalled();
  });

  it("limits automatic report range updates to once a minute but applies explicit time changes immediately", () => {
    vi.useFakeTimers();
    try {
      vi.setSystemTime(new Date("2026-12-04T06:00:00Z"));
      const document = createDashboard("Dashboard", false, false);
      document.time = { from: "now-6h", to: "now" };
      const model = new HostDashboard(
        { revision: 1, dashboard: document },
        { save: vi.fn(), load: vi.fn() },
      );
      const report = vi.fn();
      const stop = subscribeAnalyticsScope(model, report);
      const range = model.state.$timeRange!;
      vi.advanceTimersByTime(5_000);
      range.onRefresh();
      expect(report).toHaveBeenCalledTimes(1);
      vi.advanceTimersByTime(55_000);
      expect(report).toHaveBeenCalledTimes(2);
      expect(report.mock.lastCall?.[0].to).toBe(Date.parse("2026-12-04T06:01:00Z"));
      range.setState({ from: "2026-12-03T00:00:00Z", to: "2026-12-04T00:00:00Z" });
      expect(report).toHaveBeenCalledTimes(3);
      expect(report.mock.lastCall?.[0].to).toBe(Date.parse("2026-12-04T00:00:00Z"));
      stop();
      vi.advanceTimersByTime(60_000);
      expect(report).toHaveBeenCalledTimes(3);
    } finally {
      vi.useRealTimers();
    }
  });

  it("shares calendar midnight with the scene and applies explicit timezone changes immediately", () => {
    vi.useFakeTimers();
    vi.setSystemTime(new Date("2026-12-04T06:00:00Z"));
    try {
      const document = createDashboard("Dashboard", false, false);
      document.time = { from: "now/d", to: "now" };
      const model = new HostDashboard(
        { revision: 1, dashboard: document },
        { save: vi.fn(), load: vi.fn() },
      );
      const range = model.state.$timeRange!;
      range.onTimeZoneChange("Asia/Shanghai");
      const report = vi.fn();
      const stop = subscribeAnalyticsScope(model, report);
      expect(report.mock.lastCall?.[0]).toMatchObject({
        from: Date.parse("2026-12-03T16:00:00Z"),
        to: Date.parse("2026-12-04T06:00:00Z"),
      });
      expect(report.mock.lastCall?.[0].from).toBe(range.state.value.from.valueOf());
      range.onTimeZoneChange("UTC");
      expect(report).toHaveBeenCalledTimes(2);
      expect(report.mock.lastCall?.[0].from).toBe(Date.parse("2026-12-04T00:00:00Z"));
      expect(report.mock.lastCall?.[0].from).toBe(range.state.value.from.valueOf());
      range.onTimeZoneChange("Asia/Shanghai");
      expect(report).toHaveBeenCalledTimes(3);
      vi.advanceTimersByTime(60_000);
      expect(report).toHaveBeenCalledTimes(4);
      expect(report.mock.lastCall?.[0]).toMatchObject({
        from: Date.parse("2026-12-03T16:00:00Z"),
        to: Date.parse("2026-12-04T06:01:00Z"),
      });
      stop();
      vi.advanceTimersByTime(60_000);
      expect(report).toHaveBeenCalledTimes(4);
    } finally {
      vi.useRealTimers();
    }
  });

  it("keeps a flow panel's stages and ordinary query when saving and changing visualization", () => {
    const document = createDashboard("Dashboard", false, false);
    const flow = createPanel(1, "sankey", "Key flow");
    document.panels = [flow];
    const model = new HostDashboard(
      { revision: 1, dashboard: document },
      { save: vi.fn(), load: vi.fn() },
    );
    expect(model.serialize().panels[0]).toMatchObject({
      type: "sankey",
      options: { metric: "quota", dimensions: ["channel", "channel_key"] },
      targets: [{ refId: "A", metric: "avg_latency_ms" }],
    });
    const item = model.state.body.state.children[0] as SceneGridItem;
    const panel = item.state.body as VizPanel;
    const runner = getPanelQueryRunner(panel);
    runner.setState({ runQueriesMode: "manual" });
    const rerun = vi.spyOn(runner, "runQueries").mockImplementation(() => {});
    const deactivate = runner.activate();
    try {
      rerun.mockClear();
      panel.setState({ pluginId: "table" });
      expect(rerun).toHaveBeenCalledTimes(1);
      expect(model.serialize().panels[0]).toMatchObject({ type: "table", targets: flow.targets });
      panel.setState({ pluginId: "sankey" });
      expect(rerun).toHaveBeenCalledTimes(2);
      expect(model.serialize().panels[0].options).toEqual(flow.options);
    } finally {
      deactivate();
    }
    panel.setState({ pluginId: "table" });
    expect(rerun).toHaveBeenCalledTimes(2);
  });
  it.each(["monitor_latency_p95_ms", "channel_key_tokens", "consumed_requests"] as const)(
    "edits %s summary mode and clears it when switching to an ordinary metric",
    async (metricName) => {
      const translations = i18n.createInstance();
      await translations.init({ lng: "en", resources: { en: { translation: {} } } });
      const runner = new SceneQueryRunner({
        datasource: { type: "new-api", uid: "new-api" },
        queries: [{ refId: "A", metric: metricName, instant: true }],
        runQueriesMode: "manual",
      });
      const refresh = vi.spyOn(runner, "runQueries").mockImplementation(() => {});
      const panel = new VizPanel({ pluginId: "stat", title: "P95", $data: runner });
      const model = new PanelDataQueriesTab({ panelRef: panel.getRef() });
      const element = document.createElement("div");
      document.body.append(element);
      const root = createRoot(element);
      try {
        await act(async () =>
          root.render(
            createElement(
              I18nextProvider,
              { i18n: translations },
              createElement(PanelDataQueriesTab.Component, { model }),
            ),
          ),
        );
        const mode = element.querySelector<HTMLSelectElement>('select[aria-label="A Query mode"]')!;
        expect(mode.value).toBe("instant");
        await act(async () => {
          mode.value = "range";
          mode.dispatchEvent(new Event("change", { bubbles: true }));
        });
        expect(runner.state.queries[0]).toMatchObject({
          metric: metricName,
          instant: false,
        });
        const metric = element.querySelector<HTMLSelectElement>('select[aria-label="A Metric"]')!;
        await act(async () => {
          metric.value = "requests";
          metric.dispatchEvent(new Event("change", { bubbles: true }));
        });
        expect(runner.state.queries[0].instant).toBeUndefined();
        expect(element.querySelector('select[aria-label="A Query mode"]')).toBeNull();
        expect(refresh).toHaveBeenCalledTimes(2);
      } finally {
        await act(async () => root.unmount());
        element.remove();
        refresh.mockRestore();
      }
    },
  );

  it("edits user report Top N and persists it without applying it to ordinary metrics", async () => {
    const translations = i18n.createInstance();
    await translations.init({ lng: "en", resources: { en: { translation: {} } } });
    const documentConfig = createDashboard("Dashboard");
    const report = documentConfig.panels.find(
      (panel) => panel.type === "table" && panel.targets[0].groupBy === "user",
    )!;
    documentConfig.panels = [report];
    const host = new HostDashboard(
      { revision: 1, dashboard: documentConfig },
      { save: vi.fn(), load: vi.fn() },
    );
    const panel = (host.state.body.state.children[0] as SceneGridItem).state.body as VizPanel;
    const runner = getPanelQueryRunner(panel);
    const refresh = vi.spyOn(runner, "runQueries").mockImplementation(() => {});
    const model = new PanelDataQueriesTab({ panelRef: panel.getRef() });
    const element = document.createElement("div");
    document.body.append(element);
    const root = createRoot(element);
    try {
      await act(async () =>
        root.render(
          createElement(
            I18nextProvider,
            { i18n: translations },
            createElement(PanelDataQueriesTab.Component, { model }),
          ),
        ),
      );
      const limit = element.querySelector<HTMLSelectElement>('select[aria-label="A Top N"]')!;
      expect([...limit.options].map((option) => option.value)).toEqual(["", "5", "10", "20", "50"]);
      await act(async () => {
        limit.value = "50";
        limit.dispatchEvent(new Event("change", { bubbles: true }));
      });
      expect(host.serialize().panels[0].targets[0]).toMatchObject({
        metric: "consumed_revenue_cny",
        groupBy: "user",
        topN: 50,
        instant: true,
      });
      const group = element.querySelector<HTMLSelectElement>('select[aria-label="A Group by"]')!;
      await act(async () => {
        group.value = "source";
        group.dispatchEvent(new Event("change", { bubbles: true }));
      });
      expect(runner.state.queries[0].topN).toBeUndefined();
      expect(element.querySelector('select[aria-label="A Top N"]')).toBeNull();
      const metric = element.querySelector<HTMLSelectElement>('select[aria-label="A Metric"]')!;
      await act(async () => {
        metric.value = "requests";
        metric.dispatchEvent(new Event("change", { bubbles: true }));
      });
      expect(runner.state.queries[0].groupBy).toBeUndefined();
      expect(runner.state.queries[0].instant).toBeUndefined();
      expect(host.serialize().panels[0].targets[0].topN).toBeUndefined();
    } finally {
      await act(async () => root.unmount());
      element.remove();
      refresh.mockRestore();
    }
  });

  it("preserves a saved custom key timeseries instead of converting it to a summary table", () => {
    const document = createDashboard("Dashboard", true, true);
    document.panels = [
      {
        ...document.panels.find((panel) => panel.targets[0].metric === "channel_key_tokens")!,
        type: "timeseries",
        title: "Custom key trend",
        targets: [
          {
            refId: "A",
            metric: "channel_key_tokens",
            groupBy: "channel",
            filters: { channels: [2, 17] },
          },
        ],
        options: { legend: { displayMode: "table", calcs: ["sum"] } },
        fieldConfig: {
          defaults: { custom: { drawStyle: "bars", stacking: { mode: "normal", group: "A" } } },
          overrides: [],
        },
      },
    ];
    const model = new HostDashboard(
      { revision: 8, dashboard: document },
      { save: vi.fn(), load: vi.fn() },
    );
    expect(model.serialize().panels[0]).toMatchObject(document.panels[0]);
  });

  it("migrates saved billing totals without resetting layout, filters, rate charts, or mixed-target reducers", () => {
    const document = createDashboard("My dashboard", true, true);
    const total = document.panels[8];
    total.title = "My billing total";
    total.gridPos = { x: 3, y: 42, w: 9, h: 7 };
    total.targets = [
      {
        refId: "cost",
        metric: "monitor_billed_cny",
        filters: { models: ["deepseek-flash"], nodes: ["ran-us2"] },
      },
    ];
    total.options = {
      graphMode: "area",
      reduceOptions: { calcs: ["sum"], values: true, fields: "/cost/" },
    };
    const mixed = createPanel(501, "stat", "Mixed totals");
    mixed.targets = [
      { refId: "A", metric: "monitor_billed_cny" },
      { refId: "B", metric: "tokens" },
    ];
    mixed.options = { reduceOptions: { calcs: ["sum"], values: false } };
    document.panels.push(mixed);
    const before = structuredClone(document);
    const migrated = migrateLedgerBillingTotals(document);
    const expected = structuredClone(before);
    expected.panels[8].targets[0] = {
      ...total.targets[0],
      metric: "ledger_billed_cny",
      instant: true,
    };
    expected.panels[8].options = {
      graphMode: "area",
      reduceOptions: { calcs: ["last"], values: false, fields: "/cost/" },
    };
    expected.panels.at(-1)!.targets[0] = { refId: "A", metric: "ledger_billed_cny", instant: true };
    expect(migrated).toEqual(expected);
    expect(document).toEqual(before);
    expect(migrateLedgerBillingTotals(migrated)).toBe(migrated);
    expect(
      migrated.panels.find((panel) => panel.targets[0].metric === "monitor_billing_cny_per_minute"),
    ).toEqual(
      before.panels.find((panel) => panel.targets[0].metric === "monitor_billing_cny_per_minute"),
    );
  });

  it.each([
    ["table", false],
    ["table", true],
    ["timeseries", false],
  ] as const)(
    "migrates saved %s billing with instant=%s without changing its layout or query mode",
    (type, instant) => {
      const document = createDashboard("Custom billing");
      const trend = createPanel(501, type, "Billing total");
      trend.targets = [{ refId: "A", metric: "monitor_billed_cny", groupBy: "node", instant }];
      document.panels.push(trend);
      const before = structuredClone(document);
      const migrated = migrateLedgerBillingTotals(document);
      expect(migrated.panels.at(-1)).toEqual({
        ...trend,
        targets: [{ refId: "A", metric: "ledger_billed_cny", groupBy: "node", instant }],
      });
      expect(migrated.panels.slice(0, -1)).toEqual(before.panels.slice(0, -1));
      expect(document).toEqual(before);
      expect(migrateLedgerBillingTotals(migrated)).toBe(migrated);
      expect(
        document.panels.some((panel) => panel.targets[0].metric === "consumed_revenue_cny"),
      ).toBe(true);
    },
  );

  it("opens the complete monitoring layout with server-side summaries and preserves the saved layout", () => {
    const document = createDashboard("Dashboard", true, true);
    expect(document.panels.slice(0, 6).map((panel) => panel.targets[0].metric)).toEqual([
      "monitor_active_requests",
      "monitor_requests_rate",
      "monitor_success_rate",
      "monitor_latency_p95_ms",
      "monitor_ttft_p95_ms",
      "monitor_output_tps",
    ]);
    expect(document.panels.slice(6, 9).map((panel) => panel.targets[0].metric)).toEqual([
      "monitor_input_tokens",
      "monitor_output_tokens",
      "ledger_billed_cny",
    ]);
    for (const panel of document.panels.filter((item) => item.type === "stat")) {
      expect(panel.options).toMatchObject({ reduceOptions: { calcs: ["last"], values: false } });
      expect(panel.targets.every((target) => target.instant)).toBe(true);
    }
    const requested = document.panels.flatMap((panel) =>
      panel.targets.map((target) => target.metric),
    );
    expect(requested).toEqual(
      expect.arrayContaining(
        monitoringMetricNames.filter(
          (metric) => !metric.startsWith("monitor_process_") && metric !== "monitor_billed_cny",
        ),
      ),
    );
    expect(metricNames).toEqual(
      expect.arrayContaining([
        "monitor_process_cpu_cores",
        "monitor_process_resident_memory_bytes",
        "monitor_process_heap_bytes",
      ]),
    );
    expect(document.panels.filter((panel) => panel.type === "table")).toHaveLength(4);
    expect(document.panels).toHaveLength(46);
    const existing = { ...document, panels: document.panels.slice(0, -4) };
    const added = withLedgerHealthPanels(existing);
    expect(added.panels.slice(0, -4)).toEqual(existing.panels);
    expect(added.panels.slice(-4).map((p) => p.targets[0].metric)).toEqual([
      "monitor_ledger_queue_p95_ms",
      "monitor_ledger_transaction_p95_ms",
      "monitor_ledger_account_lock_p95_ms",
      "monitor_cpu_steal_percent",
    ]);
    for (const p of added.panels.slice(-4)) {
      expect(p.targets.map((t) => t.groupBy)).toEqual(["node", undefined]);
    }
    expect(withLedgerHealthPanels(added)).toBe(added);
    const summaryOnly = createDashboard("Dashboard", false, false);
    expect(
      summaryOnly.panels.slice(-4).every((p) => p.targets.length === 1 && !p.targets[0].groupBy),
    ).toBe(true);
    const throughputPanels = [
      { id: 16, title: "Output throughput", metrics: ["monitor_output_tps"] },
      { id: 17, title: "Input throughput", metrics: ["monitor_input_tps"] },
      {
        id: 22,
        title: "Cache throughput",
        metrics: ["monitor_cache_read_tps", "monitor_cache_write_tps"],
      },
    ];
    for (const expected of throughputPanels) {
      const panel = document.panels.find((item) => item.id === expected.id)!;
      expect(panel.title).toBe(i18n.t(expected.title));
      expect(panel.type).toBe("timeseries");
      expect(panel.targets.map(({ metric, groupBy }) => [metric, groupBy])).toEqual(
        expected.metrics.flatMap((metric) => [
          [metric, undefined],
          [metric, "model"],
        ]),
      );
      expect(panel.targets.every((target) => !target.instant)).toBe(true);
      expect(panel.options).toMatchObject({
        legend: { displayMode: "table", placement: "bottom", calcs: ["lastNotNull"] },
      });
      expect(panel.fieldConfig.defaults.custom).toMatchObject({ spanNulls: false });
    }
    for (const [id, metric] of [
      [20, "monitor_container_cpu_cores"],
      [21, "monitor_container_memory_working_set_bytes"],
    ] as const) {
      const panel = document.panels.find((item) => item.id === id)!;
      expect(panel.type).toBe("timeseries");
      expect(panel.gridPos).toEqual({ x: id === 20 ? 0 : 12, y: 56, w: 12, h: 8 });
      expect(panel.targets).toEqual([
        { refId: "A", metric, groupBy: "node" },
        { refId: "B", metric, groupBy: "container" },
        { refId: "TOTAL1", metric, groupBy: undefined },
      ]);
      expect(panel.options).toMatchObject({
        legend: { displayMode: "table", calcs: ["lastNotNull"] },
      });
      expect(panel.fieldConfig.defaults.custom).toMatchObject({ spanNulls: false });
      expect(createDashboard("Dashboard").panels.find((item) => item.id === id)?.targets).toEqual([
        { refId: "A", metric },
      ]);
    }
    expect(document.panels.flatMap((panel) => panel.targets)).toHaveLength(106);
    expect(
      document.panels.find((panel) => panel.targets[0].metric === "monitor_billing_cny_per_minute")
        ?.fieldConfig.defaults.min,
    ).toBeUndefined();
    for (const [index, panel] of document.panels.entries()) {
      for (const other of document.panels.slice(index + 1)) {
        const a = panel.gridPos,
          b = other.gridPos;
        expect(a.x + a.w <= b.x || b.x + b.w <= a.x || a.y + a.h <= b.y || b.y + b.h <= a.y).toBe(
          true,
        );
      }
    }
    const distributions = document.panels.filter((panel) =>
      panel.targets[0].metric.endsWith("_tokens_mean"),
    );
    expect(distributions).toHaveLength(4);
    for (const panel of distributions) {
      expect(panel.fieldConfig.defaults.unit).toBe("short");
      expect(panel.targets.map((target) => target.metric.split("_").at(-1))).toEqual([
        "mean",
        "p95",
        "p99",
      ]);
      expect(panel.targets.every((target) => !target.instant)).toBe(true);
    }
    document.panels[0].title = "Custom title";
    document.panels[0].gridPos.h = 5;
    const model = new HostDashboard(
      { revision: 7, dashboard: document },
      { save: vi.fn(), load: vi.fn() },
    );
    expect(
      model
        .serialize()
        .panels.map(({ title, type, targets, gridPos }) => ({ title, type, targets, gridPos })),
    ).toEqual(
      document.panels.map(({ title, type, targets, gridPos }) => ({
        title,
        type,
        targets,
        gridPos,
      })),
    );
    expect(
      createDashboard("Dashboard")
        .panels.flatMap((panel) => panel.targets)
        .some((target) => target.groupBy === "node"),
    ).toBe(false);
  });

  it("appends nine native reports without rewriting the saved panels or local DeepSeek filters", () => {
    const document = createDashboard("Dashboard", true, true);
    document.panels = document.panels.filter((panel) => panel.id <= 31);
    for (const panel of document.panels.filter((item) => item.id >= 31))
      for (const target of panel.targets) target.filters = { channels: [2] };
    document.panels[0].title = "Custom live panel";
    const saved = structuredClone(document);
    const lastY = Math.max(...document.panels.map((panel) => panel.gridPos.y + panel.gridPos.h));
    document.panels.push(...createAnalyticsPanels(34, lastY));
    const model = new HostDashboard(
      { revision: 1, dashboard: document },
      { save: vi.fn(), load: vi.fn() },
    );
    const roundTrip = model.serialize();
    expect(roundTrip.panels.slice(0, saved.panels.length)).toMatchObject(saved.panels);
    expect(saved.panels).toHaveLength(31);
    expect(roundTrip.panels.slice(saved.panels.length).map((panel) => panel.type)).toEqual([
      "stat",
      "stat",
      "table",
      "table",
      "timeseries",
      "table",
      "timeseries",
      "stat",
      "timeseries",
    ]);
    expect(
      roundTrip.panels.slice(saved.panels.length).every((panel) => panel.gridPos.y >= lastY),
    ).toBe(true);
    expect(
      roundTrip.panels
        .filter((panel) => panel.targets[0].groupBy === "user")
        .map((panel) => panel.targets[0].topN),
    ).toEqual([10, 10]);
    expect(
      roundTrip.panels
        .filter((panel) => panel.targets[0].groupBy === "user")
        .map((panel) => panel.targets[0].metric),
    ).toEqual(["consumed_revenue_cny", "consumed_revenue_cny"]);
    expect(roundTrip.panels.at(-1)?.targets).toMatchObject([
      { metric: "consumed_mean_billed_cny", groupBy: "model", instant: false },
    ]);
    expect(
      roundTrip.panels
        .slice(saved.panels.length)
        .every(
          (panel) =>
            panel.fieldConfig.defaults.min === undefined &&
            panel.fieldConfig.defaults.unit === undefined,
        ),
    ).toBe(true);
  });

  it("merges the saved Key tables without overlapping the neighboring reports or losing their channel filter", () => {
    const dashboard = createDashboard("Dashboard", true, true);
    const original = dashboard.panels.find((item) => item.id === 31)!;
    const keys = channelKeyMetricNames.map((metric, i) => ({
      ...original,
      id: 31 + i,
      gridPos: [
        { x: 0, y: 88, w: 4, h: 8 },
        { x: 4, y: 88, w: 5, h: 8 },
        { x: 0, y: 96, w: 4, h: 8 },
      ][i],
      targets: [{ metric, instant: true, refId: "A", filters: { channels: [2] } }],
    }));
    const byId = (id: number, x: number, y: number, w: number) => ({
      ...dashboard.panels.find((p) => p.id === id)!,
      gridPos: { x, y, w, h: 8 },
    });
    const reports = [byId(36, 9, 88, 3), byId(37, 4, 96, 4), byId(39, 8, 96, 4)];
    const network = byId(25, 12, 88, 12);
    const saved = { ...dashboard, panels: [...keys, network, ...reports, byId(38, 0, 104, 12)] };
    const merged = withChannelKeyReport(saved);
    expect(merged.panels).toHaveLength(saved.panels.length - 2);
    const panel = merged.panels.find((p) => p.id === 31)!;
    expect(panel.options).toMatchObject({ frozenColumns: { left: 1 } });
    expect(panel.gridPos).toEqual({ x: 0, y: 88, w: 12, h: 8 });
    expect(panel.targets.map((t) => t.filters)).toEqual([
      { channels: [2] },
      { channels: [2] },
      { channels: [2] },
    ]);
    expect(merged.panels.find((p) => p.id === 25)).toEqual(network);
    for (const neighbor of reports)
      expect(merged.panels.find((p) => p.id === neighbor.id)?.targets).toEqual(neighbor.targets);
    for (const { id, gridPos: p } of merged.panels) {
      expect(
        merged.panels.some(
          ({ id: other, gridPos: q }) =>
            id !== other &&
            p.x < q.x + q.w &&
            q.x < p.x + p.w &&
            p.y < q.y + q.h &&
            q.y < p.y + p.h,
        ),
      ).toBe(false);
    }
    expect(withChannelKeyReport(merged)).toBe(merged);
    keys[1].targets[0].filters.channels = [7];
    expect(withChannelKeyReport(saved)).toBe(saved);
  });

  it("adds compact channel key summary tables only with channel read permission and preserves All selection", () => {
    const withoutPermission = createDashboard("Dashboard");
    const metrics = withoutPermission.panels
      .flatMap((panel) => panel.targets)
      .map((target) => target.metric);
    for (const metric of channelKeyMetricNames) expect(metrics).not.toContain(metric);
    const panels = createDashboard("Dashboard", true).panels.filter((panel) =>
      channelKeyMetricNames.some((metric) => metric === panel.targets[0].metric),
    );
    expect(panels).toHaveLength(1);
    expect(panels[0]).toMatchObject({ type: "table", gridPos: { x: 0, y: 100, w: 24, h: 8 } });
    expect(panels[0].targets.map((t) => t.metric)).toEqual(channelKeyMetricNames);
    expect(panels[0].targets.every((t) => t.instant)).toBe(true);
    expect(new Set(panels[0].targets.map((t) => t.refId)).size).toBe(3);
    for (const panel of panels) {
      expect(panel.targets[0].groupBy).toBeUndefined();
      expect(panel.targets[0].filters).toBeUndefined();
      expect(panel.targets[0].instant).toBe(true);
      expect(panel.fieldConfig.defaults.unit).toBeUndefined();
      expect(panel.fieldConfig.defaults.noValue).toBe("—");
      expect(panel.options).toMatchObject({ cellHeight: "sm", showHeader: true });
      expect(panel.options.legend).toBeUndefined();
    }
  });

  it("edits container grouping only for resource metrics and preserves the existing node permission boundary", async () => {
    const translations = i18n.createInstance();
    await translations.init({ lng: "en", resources: { en: { translation: {} } } });
    const previous = useAuthStore.getState().auth.user;
    const user = { id: 1, username: "root", email: "", role: ROLE.SUPER_ADMIN };
    useAuthStore.getState().auth.setUser(user);
    const config = createDashboard("Dashboard", true, true);
    config.panels = [config.panels.find((panel) => panel.id === 20)!];
    const host = new HostDashboard(
      { revision: 1, dashboard: config },
      { save: vi.fn(), load: vi.fn() },
    );
    const panel = (host.state.body.state.children[0] as SceneGridItem).state.body as VizPanel;
    const runner = getPanelQueryRunner(panel);
    const refresh = vi.spyOn(runner, "runQueries").mockImplementation(() => {});
    const model = new PanelDataQueriesTab({ panelRef: panel.getRef() });
    const element = document.createElement("div");
    document.body.append(element);
    const root = createRoot(element);
    try {
      await act(async () =>
        root.render(
          createElement(
            I18nextProvider,
            { i18n: translations },
            createElement(PanelDataQueriesTab.Component, { model }),
          ),
        ),
      );
      const group = element.querySelector<HTMLSelectElement>('select[aria-label="A Group by"]')!;
      expect([...group.options].map((option) => option.value)).toEqual(["", "node", "container"]);
      await act(async () => {
        group.value = "container";
        group.dispatchEvent(new Event("change", { bubbles: true }));
      });
      const saved = host.serialize();
      expect(saved.panels[0].targets[0]).toMatchObject({
        metric: "monitor_container_cpu_cores",
        groupBy: "container",
      });
      const restored = new HostDashboard(
        { revision: 2, dashboard: saved },
        { save: vi.fn(), load: vi.fn() },
      );
      expect(restored.serialize().panels[0].targets).toEqual(saved.panels[0].targets);
      await act(async () => useAuthStore.getState().auth.setUser({ ...user, role: ROLE.ADMIN }));
      expect(group.querySelector<HTMLOptionElement>('option[value="container"]')?.disabled).toBe(
        true,
      );
      expect(group.querySelector('option[value="node"]')).toBeNull();
      await act(async () => useAuthStore.getState().auth.setUser(user));
      const metric = element.querySelector<HTMLSelectElement>('select[aria-label="A Metric"]')!;
      await act(async () => {
        metric.value = "monitor_container_memory_working_set_bytes";
        metric.dispatchEvent(new Event("change", { bubbles: true }));
      });
      expect(runner.state.queries[0].groupBy).toBe("container");
      await act(async () => {
        metric.value = "monitor_process_cpu_cores";
        metric.dispatchEvent(new Event("change", { bubbles: true }));
      });
      expect(runner.state.queries[0].groupBy).toBeUndefined();
      expect(group.querySelector('option[value="container"]')).toBeNull();
    } finally {
      await act(async () => root.unmount());
      element.remove();
      refresh.mockRestore();
      useAuthStore.getState().auth.setUser(previous);
    }
  });

  it.each(["stat", "timeseries"])(
    "selects ledger billing with the appropriate %s query mode",
    async (type) => {
      const translations = i18n.createInstance();
      await translations.init({ lng: "en", resources: { en: { translation: {} } } });
      const panel = new VizPanel({
        pluginId: type,
        title: "Billing",
        $data: new SceneQueryRunner({
          datasource: { type: "new-api", uid: "new-api" },
          queries: [{ refId: "A", metric: "quota", instant: false }],
          runQueriesMode: "manual",
        }),
      });
      const runner = getPanelQueryRunner(panel);
      const refresh = vi.spyOn(runner, "runQueries").mockImplementation(() => {});
      const model = new PanelDataQueriesTab({ panelRef: panel.getRef() });
      const element = document.createElement("div");
      document.body.append(element);
      const root = createRoot(element);
      try {
        await act(async () =>
          root.render(
            createElement(
              I18nextProvider,
              { i18n: translations },
              createElement(PanelDataQueriesTab.Component, { model }),
            ),
          ),
        );
        const metric = element.querySelector<HTMLSelectElement>('select[aria-label="A Metric"]')!;
        expect(metric.querySelector('option[value="monitor_billed_cny"]')).toBeNull();
        expect(
          metric.querySelector('option[value="monitor_billing_cny_per_minute"]'),
        ).not.toBeNull();
        await act(async () => {
          metric.value = "ledger_billed_cny";
          metric.dispatchEvent(new Event("change", { bubbles: true }));
        });
        expect(runner.state.queries[0]).toMatchObject({
          metric: "ledger_billed_cny",
          instant: type === "stat",
        });
        expect(
          element.querySelector<HTMLSelectElement>('select[aria-label="A Query mode"]')!.value,
        ).toBe(type === "stat" ? "instant" : "range");
        expect(
          element.querySelector<HTMLSelectElement>('select[aria-label="A Query mode"]')!.disabled,
        ).toBe(type === "stat");
      } finally {
        await act(async () => root.unmount());
        element.remove();
        refresh.mockRestore();
      }
    },
  );

  it("hides unavailable channel metrics in the editor but preserves a saved selection as disabled", async () => {
    const translations = i18n.createInstance();
    await translations.init({ lng: "en", resources: { en: { translation: {} } } });
    const previous = useAuthStore.getState().auth.user;
    const user = { id: 2, username: "admin", email: "", role: ROLE.ADMIN };
    const panel = new VizPanel({
      pluginId: "timeseries",
      title: "Key usage",
      $data: new SceneQueryRunner({
        datasource: { type: "new-api", uid: "new-api" },
        queries: [{ refId: "A", metric: "channel_key_tokens" }],
        runQueriesMode: "manual",
      }),
    });
    const model = new PanelDataQueriesTab({ panelRef: panel.getRef() });
    const element = document.createElement("div");
    document.body.append(element);
    const root = createRoot(element);
    try {
      useAuthStore
        .getState()
        .auth.setUser({ ...user, permissions: { admin_permissions: { channel: { read: true } } } });
      await act(async () =>
        root.render(
          createElement(
            I18nextProvider,
            { i18n: translations },
            createElement(PanelDataQueriesTab.Component, { model }),
          ),
        ),
      );
      for (const metric of channelKeyMetricNames) {
        expect(
          element.querySelector<HTMLOptionElement>(`option[value="${metric}"]`)?.disabled,
        ).toBe(false);
      }
      expect(
        element.querySelector<HTMLSelectElement>('select[aria-label="A Group by"]')?.disabled,
      ).toBe(true);
      await act(async () => useAuthStore.getState().auth.setUser(user));
      expect(
        element.querySelector<HTMLOptionElement>('option[value="channel_key_tokens"]')?.disabled,
      ).toBe(true);
      expect(element.querySelector('option[value="channel_key_official_cost"]')).toBeNull();
      expect(element.querySelector('option[value="channel_account_balance_decrease"]')).toBeNull();
    } finally {
      await act(async () => root.unmount());
      element.remove();
      useAuthStore.getState().auth.setUser(previous);
    }
  });

  it("adopts a saved Table through native migration and persists the result without migrating it twice", async () => {
    const { initializeNativeRuntime } = await import("../runtime");
    const { loadNativePanelPlugin } = await import("../adapters/plugin-loader");
    await initializeNativeRuntime();
    const plugin = await loadNativePanelPlugin("table");
    // A real older Table option schema proves field changes through VizPanel activation.
    // This is not a claim that Grafana 13.3.1 -> 13.3.2 itself introduced these changes.
    const legacy = createPanel(1, "table", "Saved table");
    legacy.pluginVersion = "12.0.0";
    legacy.options = {
      footer: { show: true, reducer: ["count"], countRows: true, enablePagination: true },
    };
    legacy.fieldConfig = {
      defaults: { unit: "short", custom: { cellOptions: { type: "auto", wrapText: true } } },
      overrides: [
        {
          matcher: { id: "byName", options: "requests" },
          properties: [
            { id: "custom.cellOptions", value: { type: "auto", wrapText: false } },
            { id: "custom.hidden", value: true },
          ],
        },
      ],
    };
    const document = createDashboard("Migration fixture");
    document.templating.list = [];
    document.panels = [legacy];
    const model = new HostDashboard(
      { revision: 1, dashboard: document },
      { save: vi.fn(), load: vi.fn() },
    );
    const item = model.state.body.state.children[0];
    if (!(item instanceof SceneGridItem) || !(item.state.body instanceof VizPanel))
      throw new Error("Expected a native VizPanel");
    const panel = item.state.body;
    // The query lifecycle is real but manual: this configuration test must not issue network requests.
    getPanelQueryRunner(panel).setState({ runQueriesMode: "manual" });
    const migrate = vi.spyOn(plugin, "onPanelMigration");
    const deactivate = panel.activate();
    let deactivateRestored: (() => void) | undefined;
    try {
      await vi.waitFor(() => expect(panel.state.pluginVersion).toBe(plugin.meta.info.version));
      expect(migrate).toHaveBeenCalledTimes(1);
      const saved = model.serialize();
      expect(saved.panels[0].options).not.toHaveProperty("footer");
      expect(saved.panels[0].options).toHaveProperty("enablePagination", true);
      expect(saved.panels[0].fieldConfig.defaults).toMatchObject({
        unit: "short",
        custom: {
          wrapText: true,
          cellOptions: { type: "auto" },
          footer: { reducers: ["countAll"] },
        },
      });
      expect(saved.panels[0].fieldConfig.defaults.custom.cellOptions).not.toHaveProperty(
        "wrapText",
      );
      expect(saved.panels[0].fieldConfig.overrides).toEqual([
        {
          matcher: { id: "byName", options: "requests" },
          properties: [
            { id: "custom.cellOptions", value: { type: "auto" } },
            { id: "custom.wrapText", value: false },
            { id: "custom.hideFrom.viz", value: true },
          ],
        },
      ]);

      const restored = new HostDashboard(
        { revision: 2, dashboard: saved },
        { save: vi.fn(), load: vi.fn() },
      );
      const restoredItem = restored.state.body.state.children[0];
      if (
        !(restoredItem instanceof SceneGridItem) ||
        !(restoredItem.state.body instanceof VizPanel)
      )
        throw new Error("Expected a restored native VizPanel");
      const restoredPanel = restoredItem.state.body;
      getPanelQueryRunner(restoredPanel).setState({ runQueriesMode: "manual" });
      deactivateRestored = restoredPanel.activate();
      await vi.waitFor(() => expect(restoredPanel.getPlugin()).toBe(plugin));
      expect(migrate).toHaveBeenCalledTimes(1);
      expect(restored.serialize().panels[0]).toEqual(saved.panels[0]);
    } finally {
      deactivateRestored?.();
      deactivate();
      migrate.mockRestore();
    }
  }, 30_000);

  it("refreshes historical frame labels on language changes without changing the draft or fixed time range", async () => {
    await i18n.init({
      lng: "en",
      fallbackLng: "en",
      resources: {
        en: { translation: { User: "User" } },
        fr: { translation: { User: "Utilisateur" } },
      },
    });
    const document = createDashboard("Dashboard");
    document.panels = [];
    document.time = { from: "2026-12-01T00:00:00Z", to: "2026-12-01T01:00:00Z" };
    document.templating.list = [
      {
        name: "users",
        label: "User",
        type: "custom",
        query: "alice,bob",
        multi: true,
        current: { value: ["alice"], text: ["alice"] },
      },
    ];
    const model = new HostDashboard(
      { revision: 0, dashboard: document },
      { save: vi.fn(), load: vi.fn() },
    );
    const deactivate = model.activate();
    const refresh = vi.fn();
    const subscription = model.state.$timeRange!.subscribeToState(refresh);
    try {
      model.startEditing();
      model.setState({ title: "Unsaved draft" });
      await i18n.changeLanguage("fr");
      expect(model.state.$variables!.getByName("users")!.state.label).toBe("Utilisateur");
      expect(refresh).toHaveBeenCalled();
      expect(model.serialize()).toMatchObject({
        title: "Unsaved draft",
        time: document.time,
        templating: { list: [{ current: { value: ["alice"] } }] },
      });
    } finally {
      subscription.unsubscribe();
      deactivate();
      await i18n.changeLanguage("en");
    }
  });

  it("preserves the native All selection across saving and restoring instead of freezing the current options", () => {
    const document = createDashboard("Dashboard");
    const model = new HostDashboard(
      { revision: 0, dashboard: document },
      { save: vi.fn(), load: vi.fn() },
    );
    const users = model.state.$variables!.getByName("users");
    if (!(users instanceof QueryVariable)) throw new Error("Expected a native query variable");
    users.setState({
      value: "$__all",
      text: "All",
      options: [
        { label: "Alice", value: "alice" },
        { label: "Bob", value: "bob" },
      ],
    });
    expect(users.getValue()).toEqual(["alice", "bob"]);
    const saved = model.serialize();
    expect(saved.templating.list.find((variable) => variable.name === "users")?.current).toEqual({
      value: "$__all",
      text: "All",
    });
    const restored = new HostDashboard(
      { revision: 1, dashboard: saved },
      { save: vi.fn(), load: vi.fn() },
    );
    const selection = restored.state.$variables!.getByName("users");
    if (!(selection instanceof QueryVariable))
      throw new Error("Expected a restored native query variable");
    selection.setState({
      options: [
        { label: "Alice", value: "alice" },
        { label: "New user", value: "new-user" },
      ],
    });
    expect(selection.getValue()).toEqual(["alice", "new-user"]);
    selection.setState({ value: ["alice"], text: ["Alice"] });
    expect(
      restored.serialize().templating.list.find((variable) => variable.name === "users")?.current,
    ).toEqual({ value: ["alice"], text: ["Alice"] });
  });

  it("interpolates current multi-values using native formatters and retains unknown variables", () => {
    const dashboard = scene();
    const template = new SceneTemplateService(dashboard);
    expect(template.replace("${users:csv} / $missing")).toBe("alice,bob / $missing");
    const variable = dashboard.state.$variables!.state.variables[0];
    if (!(variable instanceof CustomVariable)) throw new Error("Expected a custom variable");
    variable.setState({ value: ["bob"], text: ["bob"] });
    expect(template.replace("${users:csv}")).toBe("bob");
    const snapshot = template.getVariables()[0];
    if (snapshot.type !== "snapshot") throw new Error("Expected a legacy value snapshot");
    expect(snapshot.current).toEqual({ value: ["bob"], text: ["bob"], selected: true });
  });

  it("honors the query scene and scoped values without replacing the dashboard selection", () => {
    const template = new SceneTemplateService(scene());
    expect(
      template.replace("${users:csv}", {
        __sceneObject: new SafeSerializableSceneObject(scene(["other"])),
      }),
    ).toBe("other");
    expect(template.replace("${users:csv}", { users: { value: ["scoped"] } })).toBe("scoped");
    expect(template.replace("${users:csv}")).toBe("alice,bob");
  });

  it("recognizes native variable syntax and uses the requested legacy time range for macros", () => {
    const template = new SceneTemplateService(scene());
    expect(template.containsTemplate("plain")).toBe(false);
    expect(template.containsTemplate("${users:csv}")).toBe(true);
    expect(template.containsTemplate("$unknown")).toBe(true);
    const from = dateTime(1000),
      to = dateTime(2000);
    template.updateTimeRange({ from, to, raw: { from, to } });
    expect(template.replace("$__from / $__to")).toBe("1000 / 2000");
  });
});
