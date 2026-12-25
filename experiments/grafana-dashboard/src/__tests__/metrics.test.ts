import { describe, expect, it } from "vitest";
import { mergeMetricBatch, metricSeriesKey, parseMetricBatch, type MetricBatch } from "../metrics";
import { consumedMetricNames, monitoringMetricNames } from "../dashboard-config";

const initial: MetricBatch = {
  from: 1000,
  to: 4000,
  coverage: [
    {
      refId: "A",
      metric: "requests",
      source: "logs",
      status: "ok",
      unit: "short",
      effective_interval_ms: 1000,
    },
  ],
  series: [
    {
      refId: "A",
      metric: "requests",
      labels: { model: "example", node: "home" },
      points: [
        { ts: 1000, value: 3 },
        { ts: 2000, value: null },
      ],
    },
  ],
};

describe("metric data protocol", () => {
  it("preserves incomplete and final snapshots while accepting a legacy server", () => {
    const pending = parseMetricBatch({ ...initial, complete: false });
    expect(mergeMetricBatch(undefined, pending, true).complete).toBe(false);
    expect(
      mergeMetricBatch(pending, parseMetricBatch({ ...initial, complete: true }), false).complete,
    ).toBe(true);
    expect(mergeMetricBatch(pending, parseMetricBatch(initial), true).complete).toBeUndefined();
    expect(() => parseMetricBatch({ ...initial, complete: "false" })).toThrow(
      "Invalid metric response",
    );
  });
  it.each(consumedMetricNames)(
    "preserves %s hourly report values, unknowns and Other identity",
    (metric) => {
      const labels = { user: "Other", is_other: "true" };
      const points = [
        { ts: 1000, value: metric === "consumed_gross_profit_cny" ? -0.00004 : 4 },
        { ts: 2000, value: 0 },
        { ts: 3000, value: null },
      ];
      const parsed = parseMetricBatch({
        ...initial,
        series: [{ ...initial.series[0], metric, labels, points }],
        coverage: [
          {
            ...initial.coverage[0],
            metric,
            source: "quota_data",
            reason: "consumed_report_hourly",
          },
        ],
      });
      expect(parsed.series[0]).toMatchObject({ labels, points });
      expect(metricSeriesKey(parsed.series[0])).not.toBe(
        metricSeriesKey({ ...parsed.series[0], labels: { user: "Other" } }),
      );
    },
  );
  it.each(monitoringMetricNames)(
    "accepts monitored %s without replacing missing samples",
    (metric) => {
      const points = [
        { ts: 1000, value: 0 },
        { ts: 2000, value: null },
      ];
      const parsed = parseMetricBatch({
        ...initial,
        series: [{ ...initial.series[0], metric, points }],
        coverage: [
          { ...initial.coverage[0], metric, source: "prometheus", reason: "prometheus_sampled" },
        ],
      });
      expect(parsed.series[0].points).toEqual(points);
      expect(parsed.coverage[0].source).toBe("prometheus");
    },
  );
  it.each([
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
  ])(
    "accepts the per-request distribution %s without converting missing buckets to zero",
    (metric) => {
      const points = [
        { ts: 1000, value: 0 },
        { ts: 2000, value: null },
        { ts: 3000, value: 123.5 },
      ];
      for (const source of ["request_observations", "prometheus"] as const) {
        const reason =
          source === "prometheus" ? "prometheus_sampled" : "reported_request_token_usage";
        const parsed = parseMetricBatch({
          ...initial,
          series: [{ ...initial.series[0], metric, points }],
          coverage: [
            {
              ...initial.coverage[0],
              metric,
              source,
              reason,
              unit: "count:tokens/request",
            },
          ],
        });
        expect(parsed.series[0].metric).toBe(metric);
        expect(parsed.series[0].points).toEqual(points);
        expect(parsed.coverage[0]).toMatchObject({ source, reason, unit: "count:tokens/request" });
      }
    },
  );

  it("sorts and deduplicates server points while preserving unknown and zero values", () => {
    const input = structuredClone(initial);
    input.series[0].points = [
      { ts: 2000, value: null },
      { ts: 1000, value: 2 },
      { ts: 1000, value: 0 },
    ];
    expect(parseMetricBatch(input).series[0].points).toEqual([
      { ts: 1000, value: 0 },
      { ts: 2000, value: null },
    ]);
  });

  it.each(["channel_key_tokens", "channel_key_official_cost", "channel_account_balance_decrease"])(
    "preserves opaque identities and unknown values for %s",
    (metric) => {
      const labels = { key: "Key #1 · sk-***abcd", key_identity: "opaque-stable-identity" };
      const points = [
        { ts: 1000, value: 0 },
        { ts: 2000, value: null },
      ];
      const parsed = parseMetricBatch({
        ...initial,
        series: [{ ...initial.series[0], metric, labels, points }],
        coverage: [{ ...initial.coverage[0], metric, source: "channel_history" }],
      });
      expect(parsed.series[0].labels).toEqual(labels);
      expect(parsed.series[0].points).toEqual(points);
    },
  );

  it("keeps measured site shares within their own windows and replaces late corrections", () => {
    const actual_history = [
      [1000, 2000, 0],
      [2300, 4000, 100],
    ];
    const series = { ...initial.series[0], metric: "channel_key_official_cost", actual_history };
    const batch = parseMetricBatch({ ...initial, series: [series] });
    expect(batch.series[0].actual_history).toEqual(actual_history);
    const window_costs = [
      [1000, 0.01],
      [2300, 752],
    ];
    const withCost = parseMetricBatch({ ...initial, series: [{ ...series, window_costs }] });
    expect(withCost.series[0].window_costs).toEqual(window_costs);
    expect(() =>
      parseMetricBatch({ ...initial, series: [{ ...series, window_costs: [[1000, -1]] }] }),
    ).toThrow();
    expect(
      mergeMetricBatch(batch, { ...initial, from: 1500, series: [] }, false).series[0]
        .actual_history,
    ).toEqual([[2300, 4000, 100]]);
    const corrected = parseMetricBatch({
      ...initial,
      series: [{ ...series, actual_history: [[1000, 4000, 32]] }],
    });
    expect(mergeMetricBatch(batch, corrected, false).series[0].actual_history).toEqual([
      [1000, 4000, 32],
    ]);
    for (const bad of [
      [[1, 2, -1]],
      [[1, 2, 101]],
      [[1, 2, "1"]],
      [[2, 2, 10]],
      [
        [1, 3, 10],
        [2, 4, 3],
      ],
      [[1, 4]],
      [[0, NaN, 12]],
    ]) {
      expect(() =>
        parseMetricBatch({ ...initial, series: [{ ...series, actual_history: bad }] }),
      ).toThrow();
    }
    expect(() =>
      parseMetricBatch({ ...initial, series: [{ ...initial.series[0], actual_history }] }),
    ).toThrow();
  });

  it("keeps recorded targets separate from the observation interval and rejects fabricated shares", () => {
    const target_history = [
      [1100, 30],
      [2400, 33],
    ];
    const series = { ...initial.series[0], metric: "channel_key_official_cost", target_history };
    const batch = parseMetricBatch({ ...initial, series: [series] });
    expect(batch.series[0].target_history).toEqual(target_history);
    for (const bad of [
      [[1100, -1]],
      [[1100, 101]],
      [[1100, "3"]],
      [
        [1, 10],
        [1, 10],
      ],
      [
        [3, 5],
        [2, 6],
      ],
    ]) {
      expect(() =>
        parseMetricBatch({ ...initial, series: [{ ...series, target_history: bad }] }),
      ).toThrow();
    }
    const points = [{ ts: 1000, value: 44, external_usage: 21.25, external_upper_bound: true }];
    expect(
      parseMetricBatch({
        ...initial,
        series: [{ ...initial.series[0], metric: "channel_account_balance_decrease", points }],
      }).series[0].points,
    ).toEqual(points);
  });

  it.each([NaN, Infinity, "12", undefined])(
    "rejects an invalid point value %s instead of rendering zero",
    (value) => {
      const input = structuredClone(initial);
      Object.assign(input.series[0].points[0], { value });
      expect(() => parseMetricBatch(input)).toThrow("Invalid metric point");
    },
  );

  it("preserves confirmed subtotals and unconfirmed counts through parsing and stream updates", () => {
    const points = [
      {
        ts: 1000,
        value: null,
        partial_value: 0,
        unconfirmed_count: 2,
        estimated_count: 1,
        confirmed_free_count: 3,
      },
      { ts: 2000, value: null, unconfirmed_count: 3 },
    ];
    const parsed = parseMetricBatch({
      ...initial,
      series: [{ ...initial.series[0], metric: "channel_key_official_cost", points }],
    });
    expect(parsed.series[0].points).toEqual(points);
    const incoming = parseMetricBatch({
      ...parsed,
      series: [{ ...parsed.series[0], points: [{ ...points[0], partial_value: 2.5 }] }],
    });
    const merged = mergeMetricBatch(parsed, incoming, false);
    expect(merged.series[0].points).toEqual([{ ...points[0], partial_value: 2.5 }, points[1]]);
    const corrected = parseMetricBatch({
      ...parsed,
      series: [{ ...parsed.series[0], points: [{ ts: 1000, value: 4 }] }],
    });
    expect(mergeMetricBatch(merged, corrected, false).series[0].points).toEqual([
      { ts: 1000, value: 4 },
      points[1],
    ]);
  });

  it.each([
    { value: null, unconfirmed_count: 1, estimated_count: 2 },
    { value: 0, confirmed_free_count: -1 },
    { value: 0, external_usage: -1 },
    { value: 0, external_upper_bound: true },
    { value: null, partial_value: -1, unconfirmed_count: 1 },
    { value: null, partial_value: Infinity, unconfirmed_count: 1 },
    { value: null, partial_value: "1", unconfirmed_count: 1 },
    { value: null, partial_value: 0 },
    { value: 2, partial_value: 1, unconfirmed_count: 1 },
    { value: null, unconfirmed_count: 0 },
    { value: null, unconfirmed_count: -1 },
    { value: null, unconfirmed_count: 1.5 },
    { value: null, unconfirmed_count: "1" },
    { value: null, unconfirmed_count: Number.MAX_SAFE_INTEGER + 1 },
  ])("rejects invalid confirmed-amount metadata %j", (point) => {
    expect(() =>
      parseMetricBatch({
        ...initial,
        series: [{ ...initial.series[0], points: [{ ts: 1000, ...point }] }],
      }),
    ).toThrow("Invalid metric point");
  });

  it("preserves separate channel coverage for one key query", () => {
    const coverage = [
      { ...initial.coverage[0], channel_id: 2, channel: "DeepSeek", status: "partial" },
      { ...initial.coverage[0], channel_id: 17, channel: "GLM", status: "unavailable" },
    ];
    expect(parseMetricBatch({ ...initial, coverage }).coverage).toEqual(coverage);
  });

  it.each([
    { channel_id: "2", channel: "DeepSeek" },
    { channel_id: 0, channel: "DeepSeek" },
    { channel_id: 2.5, channel: "DeepSeek" },
    { channel_id: 2, channel: 17 },
  ])("rejects malformed channel coverage %j", (channel) => {
    expect(() =>
      parseMetricBatch({
        ...initial,
        coverage: [{ ...initial.coverage[0], ...channel }],
      }),
    ).toThrow("Invalid metric coverage");
  });

  it("merges corrected and out-of-order timestamps and prunes expired buckets", () => {
    const delta = structuredClone(initial);
    delta.from = 2000;
    delta.to = 5000;
    delta.series[0].points = [
      { ts: 4000, value: 4 },
      { ts: 2000, value: 2 },
    ];
    expect(mergeMetricBatch(initial, delta, false).series[0].points).toEqual([
      { ts: 2000, value: 2 },
      { ts: 4000, value: 4 },
    ]);
    expect(initial.series[0].points[1].value).toBeNull();
  });

  it("identifies a series independently of label insertion order and removes it by identity", () => {
    const reversed = { ...initial.series[0], labels: { node: "home", model: "example" } };
    expect(metricSeriesKey(initial.series[0])).toBe(metricSeriesKey(reversed));
    expect(
      mergeMetricBatch(initial, { ...initial, series: [], removed_series: [reversed] }, false)
        .series,
    ).toEqual([]);
  });

  it("removes only reselected timestamps while retaining other peaks and applying new points", () => {
    const current = structuredClone(initial);
    current.series[0].points.push({ ts: 3000, value: 9 });
    const incoming = parseMetricBatch({
      ...initial,
      to: 5000,
      series: [{ ...initial.series[0], points: [{ ts: 4000, value: 4 }] }],
      removed_points: [
        {
          refId: "A",
          metric: "requests",
          labels: { node: "home", model: "example" },
          timestamps: [2000],
        },
      ],
    });
    const merged = mergeMetricBatch(current, incoming, false);
    expect(merged.series[0].points).toEqual([
      { ts: 1000, value: 3 },
      { ts: 3000, value: 9 },
      { ts: 4000, value: 4 },
    ]);
    expect(mergeMetricBatch(merged, incoming, false).series).toEqual(merged.series);
    expect(current.series[0].points).toEqual([
      { ts: 1000, value: 3 },
      { ts: 2000, value: null },
      { ts: 3000, value: 9 },
    ]);
  });

  it("applies deletion-only updates without creating missing series or dropping other identities", () => {
    const current = structuredClone(initial);
    current.series.push({ ...initial.series[0], refId: "B" });
    const incoming = parseMetricBatch({
      ...initial,
      series: [],
      removed_points: [
        { ...initial.series[0], timestamps: [1000] },
        { ...initial.series[0], refId: "absent", timestamps: [2000] },
      ],
    });
    expect(mergeMetricBatch(current, incoming, false).series).toEqual([
      { ...initial.series[0], points: [{ ts: 2000, value: null }] },
      current.series[1],
    ]);
  });

  it("upserts after point deletion while preserving whole-series and reconnect replacement", () => {
    const incoming = parseMetricBatch({
      ...initial,
      series: [{ ...initial.series[0], points: [{ ts: 1000, value: 7 }] }],
      removed_points: [{ ...initial.series[0], timestamps: [1000] }],
    });
    expect(mergeMetricBatch(initial, incoming, false).series[0].points).toEqual([
      { ts: 1000, value: 7 },
      { ts: 2000, value: null },
    ]);
    expect(
      mergeMetricBatch(initial, { ...incoming, removed_series: [initial.series[0]] }, false).series,
    ).toEqual(incoming.series);
    expect(mergeMetricBatch(initial, incoming, true).series).toEqual(incoming.series);
  });

  it.each([
    null,
    {},
    [{ refId: 1, metric: "requests", labels: {}, timestamps: [1000] }],
    [{ refId: "A", metric: "invented", labels: {}, timestamps: [1000] }],
    [{ refId: "A", metric: "requests", labels: { node: 1 }, timestamps: [1000] }],
  ])("rejects malformed point-deletion identities %j", (removed_points) => {
    expect(() => parseMetricBatch({ ...initial, removed_points })).toThrow();
  });

  it.each([
    undefined,
    {},
    [NaN],
    [Infinity],
    ["1000"],
    [-1],
    [1000.5],
    [Number.MAX_SAFE_INTEGER + 1],
    [999],
    [4000],
    [1000, 1000],
    [2000, 1000],
  ])("rejects invalid, out-of-window or unordered deletion timestamps %j", (timestamps) => {
    expect(() =>
      parseMetricBatch({
        ...initial,
        removed_points: [{ ...initial.series[0], timestamps }],
      }),
    ).toThrow("Invalid removed points");
  });

  it("bounds point-deletion identities and per-series and total timestamp counts", () => {
    const removal = { ...initial.series[0], timestamps: [1000] };
    expect(() =>
      parseMetricBatch({ ...initial, removed_points: Array(2049).fill(removal) }),
    ).toThrow("Invalid removed points");
    const timestamps = Array.from({ length: 10000 }, (_, index) => index + 1000);
    const batch = {
      ...initial,
      to: 20000,
      removed_points: Array.from({ length: 5 }, (_, index) => ({
        ...removal,
        refId: String(index),
        timestamps,
      })),
    };
    expect(parseMetricBatch(batch).removed_points).toHaveLength(5);
    expect(() =>
      parseMetricBatch({ ...batch, removed_points: [...batch.removed_points, removal] }),
    ).toThrow("Invalid removed points");
    expect(() =>
      parseMetricBatch({
        ...batch,
        removed_points: [{ ...removal, timestamps: [...timestamps, 11000] }],
      }),
    ).toThrow("Invalid removed points");
  });

  it("drops a point at the exclusive end when the query window moves backwards", () => {
    const current = structuredClone(initial);
    current.series[0].points.push({ ts: 3000, value: 5 });
    const incoming = { ...initial, from: 2000, to: 3000, series: [] };
    expect(mergeMetricBatch(current, incoming, false).series[0].points).toEqual([
      { ts: 2000, value: null },
    ]);
  });

  it("replaces stale state with an empty reconnect snapshot", () => {
    expect(mergeMetricBatch(initial, { ...initial, series: [] }, true).series).toEqual([]);
  });

  it("replaces rolling instant totals and removes retired key identities instead of accumulating them", () => {
    const first: MetricBatch = {
      ...initial,
      series: ["key-a", "key-b"].map((key_identity) => ({
        refId: "A",
        metric: "channel_key_tokens",
        labels: { channel_id: "2", key_identity },
        points: [{ ts: 1000, value: 10 }],
      })),
    };
    const incoming: MetricBatch = {
      ...first,
      from: 2000,
      to: 5000,
      series: [{ ...first.series[0], points: [{ ts: 2000, value: 15 }] }],
      removed_series: [first.series[1]],
    };
    const merged = mergeMetricBatch(first, incoming, false);
    expect(merged.series).toEqual(incoming.series);
    expect(mergeMetricBatch(merged, incoming, false).series).toEqual(incoming.series);
  });

  it("rejects malformed coverage instead of claiming precise or complete samples", () => {
    expect(() =>
      parseMetricBatch({ ...initial, coverage: [{ ...initial.coverage[0], status: "invented" }] }),
    ).toThrow("Invalid metric coverage");
  });

  it("preserves the actual observation window without extending it to the requested range", () => {
    const coverage = {
      ...initial.coverage[0],
      source: "request_observations",
      observed_from: 2000,
      observed_until: 3000,
    };
    expect(parseMetricBatch({ ...initial, coverage: [coverage] }).coverage[0]).toEqual(coverage);
    expect(parseMetricBatch(initial).coverage[0].observed_from).toBeUndefined();
  });

  it("keeps a completed historical snapshot window distinct from the moving query range", () => {
    const coverage = {
      ...initial.coverage[0],
      source: "prometheus",
      reason: "monitoring_history_snapshot",
      snapshot_from: 1,
      snapshot_to: 3000,
      snapshot_computed_at: 5000,
    };
    expect(parseMetricBatch({ ...initial, coverage: [coverage] }).coverage[0]).toEqual(coverage);
    expect(parseMetricBatch(initial).coverage[0].snapshot_from).toBeUndefined();
    expect(
      parseMetricBatch({
        ...initial,
        coverage: [{ ...coverage, reason: "monitoring_partial_range" }],
      }).coverage[0].reason,
    ).toBe("monitoring_partial_range");
    // The API accepts up to 60s of clock skew in an absolute end time.
    // Preserve that exact window and the genuine earlier computation time.
    const computed = Date.parse("2026-12-07T02:00:00Z");
    const futureWindow = {
      ...coverage,
      snapshot_from: computed - 7 * 86400_000,
      snapshot_to: computed + 20000,
      snapshot_computed_at: computed,
    };
    expect(
      parseMetricBatch({
        from: futureWindow.snapshot_from,
        to: futureWindow.snapshot_to,
        series: [],
        coverage: [futureWindow],
      }).coverage[0],
    ).toEqual(futureWindow);
  });

  it.each(["ledger_snapshot_pending", "ledger_snapshot_unavailable", "ledger_scope_unavailable"])(
    "keeps monitoring data when legacy ledger coverage is %s",
    (reason) => {
      const unavailable = {
        ...initial.coverage[0],
        refId: "billing",
        metric: "ledger_billed_cny",
        status: "unavailable",
        reason,
        snapshot_from: initial.from,
        snapshot_to: initial.to,
      };
      const monitoring = {
        ...initial.coverage[0],
        metric: "monitor_requests_rate",
        source: "prometheus",
      };
      const series = [{ ...initial.series[0], metric: "monitor_requests_rate" }];
      const parsed = parseMetricBatch({ ...initial, coverage: [unavailable, monitoring], series });
      expect(parsed.coverage[0]).toMatchObject({ status: "unavailable", reason });
      expect(parsed.coverage[0]).not.toHaveProperty("snapshot_from");
      expect(parsed.coverage[0]).not.toHaveProperty("snapshot_to");
      expect(parsed.coverage[0]).not.toHaveProperty("snapshot_computed_at");
      expect(parsed.coverage[1]).toEqual(monitoring);
      expect(parsed.series).toEqual(series);
      expect(unavailable.snapshot_from).toBe(initial.from);
    },
  );

  it.each([
    { status: "ok", reason: "ledger_snapshot" },
    { status: "partial", reason: "ledger_snapshot_stale" },
    { metric: "monitor_requests_rate" },
    { reason: "monitoring_history_preparing" },
    { snapshot_computed_at: 0 },
    { snapshot_computed_at: "5000" },
    { snapshot_computed_at: 5000, snapshot_from: 3000, snapshot_to: 1000 },
  ])("does not bypass snapshot validation for other coverage or completed metadata %j", (extra) => {
    expect(() =>
      parseMetricBatch({
        ...initial,
        coverage: [
          {
            ...initial.coverage[0],
            metric: "ledger_billed_cny",
            status: "unavailable",
            reason: "ledger_snapshot_pending",
            snapshot_from: initial.from,
            snapshot_to: initial.to,
            ...extra,
          },
        ],
      }),
    ).toThrow("Invalid metric snapshot window");
  });

  it.each([
    { snapshot_from: 1 },
    { snapshot_computed_at: 5000 },
    { snapshot_from: 0, snapshot_to: 3000, snapshot_computed_at: 5000 },
    { snapshot_from: 1000.5, snapshot_to: 3000, snapshot_computed_at: 5000 },
    { snapshot_from: 3000, snapshot_to: 1000, snapshot_computed_at: 5000 },
    { snapshot_from: 1000, snapshot_to: 1000, snapshot_computed_at: 5000 },
    { snapshot_from: 1000, snapshot_to: 3000, snapshot_computed_at: 999 },
    { snapshot_from: 1000, snapshot_to: 3000, snapshot_computed_at: "5000" },
    { snapshot_from: 1, snapshot_to: 31 * 86400_000 + 2, snapshot_computed_at: 31 * 86400_000 + 3 },
    { snapshot_from: 1000, snapshot_to: 3000, snapshot_computed_at: 8640000000000001 },
  ])("rejects malformed or incomplete historical snapshots %j", (snapshot) => {
    expect(() =>
      parseMetricBatch({ ...initial, coverage: [{ ...initial.coverage[0], ...snapshot }] }),
    ).toThrow("Invalid metric snapshot window");
  });

  it.each([
    { observed_from: -1, observed_until: 3000 },
    { observed_from: 2000.5, observed_until: 3000 },
    { observed_from: 2000, observed_until: 1000 },
    { observed_from: 2000, observed_until: 2000 },
    { observed_from: 500, observed_until: 3000 },
    { observed_from: 2000, observed_until: 5000 },
    { observed_from: 2000, observed_until: "3000" },
    { observed_from: 2000 },
    { observed_until: 3000 },
  ])("rejects invalid or incomplete observation windows %j", (window) => {
    expect(() =>
      parseMetricBatch({ ...initial, coverage: [{ ...initial.coverage[0], ...window }] }),
    ).toThrow("Invalid metric observation window");
  });
});
