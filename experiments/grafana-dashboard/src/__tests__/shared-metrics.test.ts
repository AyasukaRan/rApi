import { afterEach, describe, expect, it, vi } from "vitest";
import { queryMetrics, streamMetrics } from "../dashboard-api";
import { SharedMetrics, type MetricUpdate } from "../shared-metrics";
import type { MetricBatch, MetricQueryRequest } from "../metrics";
import { createDashboard } from "../dashboard-config";

vi.mock("../dashboard-api", () => ({ queryMetrics: vi.fn(), streamMetrics: vi.fn() }));

const request: MetricQueryRequest = {
  from: 1000,
  to: 4000,
  interval_ms: 1000,
  queries: [{ refId: "A", metric: "requests" }],
};
const subscriptions: Array<{ unsubscribe(): void }> = [];
afterEach(() => {
  subscriptions.splice(0).forEach((item) => item.unsubscribe());
  vi.useRealTimers();
  vi.clearAllMocks();
});

function snapshot(input: MetricQueryRequest): MetricBatch {
  return {
    from: input.from,
    to: input.to,
    coverage: input.queries.map((query) => ({
      refId: query.refId,
      metric: query.metric,
      source: "logs",
      status: "ok",
      unit: "short",
      effective_interval_ms: input.interval_ms,
    })),
    series: input.queries.map((query) => ({
      refId: query.refId,
      metric: query.metric,
      labels: {},
      points: [{ ts: input.from, value: 3 }],
    })),
  };
}

describe("shared dashboard metric transport", () => {
  it("keeps the last finished live user report during a brief refresh but never crosses midnight or a terminal failure", async () => {
    const received: MetricUpdate[] = [];
    vi.mocked(streamMetrics).mockImplementationOnce(async (input, signal, send) => {
      const initial = snapshot(input);
      for (const [index, reason] of [
        "consumed_report_hourly",
        "consumed_report_pending",
        "consumed_report_pending",
        "consumed_report_hourly",
        "consumed_report_scope_unavailable",
        "consumed_report_pending",
        "consumed_report_hourly",
        "consumed_report_pending",
      ].entries()) {
        const ok = reason === "consumed_report_hourly";
        const to = input.to + [0, 5000, 25000, 30000, 35000, 40000, 45000, 50000][index];
        const from = index === 7 ? input.to + 46000 : input.from;
        const batch: MetricBatch = {
          from,
          to,
          coverage: initial.coverage.map((c) => ({
            ...c,
            reason,
            status: ok ? "ok" : "unavailable",
          })),
          series: initial.series.map((s) => ({
            ...s,
            points: [{ ts: from, value: ok ? 3 + index : null }],
          })),
        };
        send({ event: "snapshot", id: String(index + 1), data: JSON.stringify(batch) });
      }
      await new Promise<void>((resolve) =>
        signal.addEventListener("abort", () => resolve(), { once: true }),
      );
    });
    const transport = new SharedMetrics();
    subscriptions.push(
      transport
        .observe(
          {
            ...request,
            calendar_day_timezone: "Asia/Shanghai",
            queries: [
              {
                refId: "users",
                metric: "consumed_revenue_cny",
                groupBy: "user",
                instant: true,
                topN: 10,
              },
            ],
          },
          true,
        )
        .subscribe((update) => received.push(update)),
    );
    await vi.waitFor(() => expect(received).toHaveLength(8));
    expect(received.map((v) => v.batch?.series[0].points[0].value)).toEqual([
      3,
      3,
      null,
      6,
      null,
      null,
      9,
      null,
    ]);
    expect(received[1].reportAsOf).toBe(received[0].batch?.to);
    expect(received[2].reportAsOf).toBeUndefined();
    expect(streamMetrics).toHaveBeenCalledTimes(1);
  });

  it("shares calendar-day panels without mixing their stream with a rolling window", async () => {
    vi.mocked(streamMetrics).mockImplementation(async (input, signal, onEvent) => {
      onEvent({ event: "snapshot", id: "1", data: JSON.stringify(snapshot(input)) });
      await new Promise<void>((resolve) =>
        signal.addEventListener("abort", () => resolve(), { once: true }),
      );
    });
    const calendar: MetricQueryRequest & { calendar_day_timezone: string } = {
      ...request,
      calendar_day_timezone: "Asia/Shanghai",
    };
    const transport = new SharedMetrics();
    const received = [vi.fn(), vi.fn(), vi.fn()];
    subscriptions.push(transport.observe(calendar, true).subscribe(received[0]));
    subscriptions.push(transport.observe(calendar, true).subscribe(received[1]));
    subscriptions.push(transport.observe(request, true).subscribe(received[2]));
    await vi.waitFor(() =>
      expect(received.every((item) => item.mock.calls.length === 1)).toBe(true),
    );
    expect(streamMetrics).toHaveBeenCalledTimes(2);
    const inputs = vi.mocked(streamMetrics).mock.calls.map(([input]) => input);
    expect(inputs).toContainEqual(
      expect.objectContaining({
        calendar_day_timezone: "Asia/Shanghai",
        queries: expect.any(Array),
      }),
    );
    expect(inputs.map((input) => input.queries.length).sort()).toEqual([1, 2]);
    const signals = vi.mocked(streamMetrics).mock.calls.map(([, signal]) => signal);
    subscriptions.splice(0).forEach((item) => item.unsubscribe());
    await vi.waitFor(() => expect(signals.every((signal) => signal.aborted)).toBe(true));
  });

  it("keeps today's midnight anchor through live updates, midnight rollover and reconnect", async () => {
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "Date"] });
    const midnight = Date.parse("2026-12-03T16:00:00Z");
    const nextMidnight = Date.parse("2026-12-04T16:00:00Z");
    vi.setSystemTime(nextMidnight - 2000);
    let update: Parameters<typeof streamMetrics>[2] | undefined;
    let disconnect: ((error: Error) => void) | undefined;
    vi.mocked(streamMetrics)
      .mockImplementationOnce(async (input, _signal, onEvent) => {
        update = onEvent;
        onEvent({ event: "snapshot", id: "1", data: JSON.stringify(snapshot(input)) });
        await new Promise<void>((_resolve, reject) => {
          disconnect = reject;
        });
      })
      .mockImplementation(async (input, signal, onEvent) => {
        onEvent({ event: "snapshot", id: "1", data: JSON.stringify(snapshot(input)) });
        await new Promise<void>((resolve) =>
          signal.addEventListener("abort", () => resolve(), { once: true }),
        );
      });
    const calendar: MetricQueryRequest & { calendar_day_timezone: string } = {
      ...request,
      from: midnight,
      to: Date.now(),
      calendar_day_timezone: "Asia/Shanghai",
    };
    const values: MetricUpdate[] = [];
    subscriptions.push(
      new SharedMetrics().observe(calendar, true).subscribe((value) => values.push(value)),
    );
    await vi.advanceTimersByTimeAsync(0);
    const input = vi.mocked(streamMetrics).mock.calls[0][0];
    expect(input).toMatchObject({ from: midnight, calendar_day_timezone: "Asia/Shanghai" });
    await vi.advanceTimersByTimeAsync(1000);
    update!({
      event: "update",
      id: "2",
      data: JSON.stringify({ ...snapshot(input), from: midnight, to: Date.now(), series: [] }),
    });
    expect(values.at(-1)?.batch?.from).toBe(midnight);
    expect(values.at(-1)?.batch?.series[0].points).toEqual([{ ts: midnight, value: 3 }]);
    disconnect!(new Error("disconnected"));
    await vi.advanceTimersByTimeAsync(1000);
    expect(Date.now()).toBe(nextMidnight);
    expect(streamMetrics).toHaveBeenCalledTimes(2);
    expect(vi.mocked(streamMetrics).mock.calls[1][0]).toMatchObject({
      from: nextMidnight,
      to: nextMidnight + 1,
      calendar_day_timezone: "Asia/Shanghai",
    });
    expect(values.at(-1)?.batch?.from).toBe(nextMidnight);
    expect(values.at(-1)?.batch?.series[0].points).toEqual([{ ts: nextMidnight, value: 3 }]);
    expect(values.at(-1)?.error).toBeUndefined();
  });

  it("shares one connection across the complete monitoring layout including interval summaries", async () => {
    vi.mocked(streamMetrics).mockImplementation(async (input, signal, onEvent) => {
      onEvent({ event: "snapshot", id: "1", data: JSON.stringify(snapshot(input)) });
      await new Promise<void>((resolve) =>
        signal.addEventListener("abort", () => resolve(), { once: true }),
      );
    });
    const panels = createDashboard("Dashboard", true, true).panels;
    const transport = new SharedMetrics();
    const received = panels.map(() => vi.fn());
    for (const [index, panel] of panels.entries()) {
      subscriptions.push(
        transport.observe({ ...request, queries: panel.targets }, true).subscribe(received[index]),
      );
    }
    await vi.waitFor(() =>
      expect(received.every((listener) => listener.mock.calls.length === 1)).toBe(true),
    );
    expect(streamMetrics).toHaveBeenCalledTimes(1);
    const input = vi.mocked(streamMetrics).mock.calls[0][0];
    expect(input.queries).toHaveLength(panels.flatMap((panel) => panel.targets).length);
    expect(input.queries.filter((query) => query.instant)).toHaveLength(32);
    expect(input.rolling).toBe(true);
    expect(queryMetrics).not.toHaveBeenCalled();
  });
  it("keeps report Top N targets distinct on the same live connection", async () => {
    vi.mocked(streamMetrics).mockImplementation(async (input, signal, onEvent) => {
      onEvent({ event: "snapshot", id: "1", data: JSON.stringify(snapshot(input)) });
      await new Promise<void>((resolve) =>
        signal.addEventListener("abort", () => resolve(), { once: true }),
      );
    });
    const transport = new SharedMetrics();
    const received = [vi.fn(), vi.fn()];
    for (const [index, topN] of ([5, 50] as const).entries()) {
      subscriptions.push(
        transport
          .observe(
            {
              ...request,
              queries: [
                { refId: "A", metric: "consumed_requests", groupBy: "user", topN, instant: true },
              ],
            },
            true,
          )
          .subscribe(received[index]),
      );
    }
    await vi.waitFor(() =>
      expect(received.every((listener) => listener.mock.calls.length === 1)).toBe(true),
    );
    expect(streamMetrics).toHaveBeenCalledTimes(1);
    expect(vi.mocked(streamMetrics).mock.calls[0][0].queries.map((query) => query.topN)).toEqual([
      5, 50,
    ]);
  });
  it("uses one live connection for multiple native panels and restores their local query IDs", async () => {
    vi.mocked(streamMetrics).mockImplementation(async (input, signal, onEvent) => {
      onEvent({ event: "snapshot", id: "1", data: JSON.stringify(snapshot(input)) });
      await new Promise<void>((resolve) =>
        signal.addEventListener("abort", () => resolve(), { once: true }),
      );
    });
    const transport = new SharedMetrics();
    const first: MetricUpdate[] = [];
    const second: MetricUpdate[] = [];
    const longRef = "A".repeat(64);
    subscriptions.push(
      transport
        .observe({ ...request, queries: [{ refId: longRef, metric: "requests" }] }, true)
        .subscribe((value) => first.push(value)),
    );
    subscriptions.push(transport.observe(request, true).subscribe((value) => second.push(value)));
    await vi.waitFor(() => expect(first).toHaveLength(1));
    expect(streamMetrics).toHaveBeenCalledTimes(1);
    expect(second[0].batch?.series[0].refId).toBe("A");
    expect(first[0].batch?.series).toHaveLength(1);
    expect(first[0].batch?.series[0].refId).toBe(longRef);
    expect(first[0].batch?.coverage[0].refId).toBe(longRef);
    expect(
      vi
        .mocked(streamMetrics)
        .mock.calls[0][0].queries.every((query) =>
          /^[A-Za-z_][A-Za-z0-9_]{0,63}$/.test(query.refId),
        ),
    ).toBe(true);
    const signal = vi.mocked(streamMetrics).mock.calls[0][1];
    subscriptions.splice(0).forEach((item) => item.unsubscribe());
    await vi.waitFor(() => expect(signal.aborted).toBe(true));
  });

  it("ignores duplicate and older event IDs without replacing newer values", async () => {
    vi.mocked(streamMetrics).mockImplementation(async (input, signal, onEvent) => {
      const batch = snapshot(input);
      onEvent({ event: "snapshot", id: "1", data: JSON.stringify(batch) });
      batch.series[0].points[0].value = 8;
      onEvent({ event: "update", id: "2", data: JSON.stringify(batch) });
      batch.series[0].points[0].value = 1;
      onEvent({ event: "update", id: "2", data: JSON.stringify(batch) });
      onEvent({ event: "update", id: "1", data: JSON.stringify(batch) });
      await new Promise<void>((resolve) =>
        signal.addEventListener("abort", () => resolve(), { once: true }),
      );
    });
    const values: MetricUpdate[] = [];
    subscriptions.push(
      new SharedMetrics().observe(request, true).subscribe((value) => values.push(value)),
    );
    await vi.waitFor(() => expect(values).toHaveLength(2));
    expect(values.at(-1)?.batch?.series[0].points[0].value).toBe(8);
  });

  it("replaces an incomplete stream with a fresh snapshot when an event sequence is skipped", async () => {
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "Date"] });
    vi.setSystemTime(100000);
    vi.mocked(streamMetrics)
      .mockImplementationOnce(async (input, signal, onEvent) => {
        onEvent({ event: "snapshot", id: "1", data: JSON.stringify(snapshot(input)) });
        const delta = snapshot(input);
        delta.series[0].points = [{ ts: input.from + 2000, value: 9 }];
        onEvent({ event: "update", id: "3", data: JSON.stringify(delta) });
        await new Promise<void>((resolve) =>
          signal.addEventListener("abort", () => resolve(), { once: true }),
        );
      })
      .mockImplementation(async (input, signal, onEvent) => {
        const recovered = snapshot(input);
        recovered.series[0].points = [
          { ts: input.from, value: 7 },
          { ts: input.from + 1000, value: 9 },
        ];
        onEvent({ event: "snapshot", id: "1", data: JSON.stringify(recovered) });
        await new Promise<void>((resolve) =>
          signal.addEventListener("abort", () => resolve(), { once: true }),
        );
      });
    const values: MetricUpdate[] = [];
    subscriptions.push(
      new SharedMetrics().observe(request, true).subscribe((value) => values.push(value)),
    );
    await vi.advanceTimersByTimeAsync(0);
    expect(values.at(-1)?.error).toBeInstanceOf(Error);
    expect(values.at(-1)?.batch?.series[0].points.map((point) => point.value)).toEqual([3]);
    await vi.advanceTimersByTimeAsync(1000);
    expect(streamMetrics).toHaveBeenCalledTimes(2);
    expect(values.at(-1)?.error).toBeUndefined();
    expect(values.at(-1)?.batch?.series[0].points.map((point) => point.value)).toEqual([7, 9]);
  });

  it("counts server heartbeat IDs without emitting data or treating the next update as a gap", async () => {
    vi.mocked(streamMetrics).mockImplementation(async (input, signal, onEvent) => {
      const batch = snapshot(input);
      onEvent({ event: "snapshot", id: "1", data: JSON.stringify(batch) });
      onEvent({ event: "heartbeat", id: "2", data: "{}" });
      batch.series[0].points[0].value = 8;
      onEvent({ event: "update", id: "3", data: JSON.stringify(batch) });
      await new Promise<void>((resolve) =>
        signal.addEventListener("abort", () => resolve(), { once: true }),
      );
    });
    const values: MetricUpdate[] = [];
    subscriptions.push(
      new SharedMetrics().observe(request, true).subscribe((value) => values.push(value)),
    );
    await vi.waitFor(() => expect(values).toHaveLength(2));
    expect(values.at(-1)?.error).toBeUndefined();
    expect(values.at(-1)?.batch?.series[0].points[0].value).toBe(8);
    expect(streamMetrics).toHaveBeenCalledTimes(1);
  });

  it("batches fixed historical panels into one completed stream", async () => {
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
    vi.mocked(streamMetrics).mockImplementation(async (input, signal, onEvent) => {
      onEvent({ event: "snapshot", id: "1", data: JSON.stringify(snapshot(input)) });
      if (!signal.aborted)
        await new Promise<void>((resolve) =>
          signal.addEventListener("abort", () => resolve(), { once: true }),
        );
    });
    const transport = new SharedMetrics();
    const complete = vi.fn();
    // Native SceneQueryRunner schedules each panel's time-range change in its own task.
    for (let panel = 0; panel < 4; panel++) {
      setTimeout(() => {
        subscriptions.push(transport.observe(request, false).subscribe({ complete }));
      }, 0);
    }
    await vi.advanceTimersByTimeAsync(1);
    expect(complete).toHaveBeenCalledTimes(4);
    expect(queryMetrics).not.toHaveBeenCalled();
    expect(streamMetrics).toHaveBeenCalledTimes(1);
  });

  it.each(["ready", "unavailable", "progressive"] as const)(
    "finishes a fixed history subscription when preparation becomes %s",
    async (state) => {
      vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "Date"] });
      const to = Date.now() - 20000;
      const fixed = { ...request, from: to - 7 * 86400000, to };
      const pending = (input: MetricQueryRequest) => {
        const batch = snapshot(input);
        batch.coverage[0].reason = "monitoring_history_preparing";
        batch.coverage[0].status = "unavailable";
        batch.series[0].points[0].value = null;
        return batch;
      };
      vi.mocked(queryMetrics).mockImplementation(async (input) => pending(input));
      let update: Parameters<typeof streamMetrics>[2] | undefined;
      vi.mocked(streamMetrics).mockImplementation(async (input, signal, onEvent) => {
        update = onEvent;
        const initial = pending(input);
        if (state === "progressive") initial.coverage[0].reason = "dashboard_source_preparing";
        onEvent({ event: "snapshot", id: "1", data: JSON.stringify(initial) });
        await new Promise<void>((resolve) =>
          signal.addEventListener("abort", () => resolve(), { once: true }),
        );
      });
      const values: MetricUpdate[] = [];
      const complete = vi.fn();
      subscriptions.push(
        new SharedMetrics()
          .observe(fixed, false)
          .subscribe({ next: (value) => values.push(value), complete }),
      );
      await vi.advanceTimersByTimeAsync(0);
      expect(streamMetrics).toHaveBeenCalledTimes(1);
      expect(complete).not.toHaveBeenCalled();
      const [input, signal] = vi.mocked(streamMetrics).mock.calls[0];
      expect(input).toMatchObject({ from: fixed.from, to: fixed.to, rolling: false });
      await vi.advanceTimersByTimeAsync(5000);
      const result = snapshot(input);
      result.coverage[0].reason =
        state !== "unavailable" ? "monitoring_history_snapshot" : "monitoring_source_unavailable";
      result.coverage[0].status = state !== "unavailable" ? "ok" : "unavailable";
      result.series[0].points[0].value = state !== "unavailable" ? 7 : null;
      if (state === "progressive") {
        update!({ event: "update", id: "2", data: JSON.stringify({ ...result, complete: false }) });
        await vi.advanceTimersByTimeAsync(0);
        expect(complete).not.toHaveBeenCalled();
        expect(signal.aborted).toBe(false);
      }
      update!({
        event: "update",
        id: state === "progressive" ? "3" : "2",
        data: JSON.stringify({ ...result, complete: true }),
      });
      await vi.advanceTimersByTimeAsync(0);
      expect(values.at(-1)?.batch?.series[0].points[0].value).toBe(
        state !== "unavailable" ? 7 : null,
      );
      expect(
        values.every(
          (value) =>
            !value.streaming && value.batch?.from === fixed.from && value.batch?.to === fixed.to,
        ),
      ).toBe(true);
      expect(complete).toHaveBeenCalledTimes(1);
      expect(signal.aborted).toBe(true);
      await vi.advanceTimersByTimeAsync(300000);
      expect(queryMetrics).not.toHaveBeenCalled();
      expect(streamMetrics).toHaveBeenCalledTimes(1);
    },
  );

  it.each(["empty", "failure", "limit"] as const)(
    "finishes a progressive stream with %s",
    async (outcome) => {
      vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "Date"] });
      let finish!: () => void;
      const ready = new Promise<void>((resolve) => {
        finish = resolve;
      });
      vi.mocked(streamMetrics).mockImplementation(async (input, _signal, onEvent) => {
        const partial = snapshot(input);
        onEvent({
          event: "snapshot",
          id: "1",
          data: JSON.stringify({ ...partial, complete: false }),
        });
        await ready;
        if (outcome !== "empty")
          onEvent({
            event: "error",
            id: "2",
            data: outcome === "limit" ? '{"code":"dashboard_query_limit"}' : "{}",
          });
        else
          onEvent({
            event: "update",
            id: "2",
            data: JSON.stringify({
              ...partial,
              series: [],
              removed_series: partial.series.map(({ points: _points, ...identity }) => identity),
              complete: true,
            }),
          });
      });
      const next = vi.fn(),
        complete = vi.fn(),
        error = vi.fn();
      subscriptions.push(
        new SharedMetrics()
          .observe(request, outcome === "limit")
          .subscribe({ next, complete, error }),
      );
      await vi.advanceTimersByTimeAsync(0);
      expect(next).toHaveBeenCalledTimes(1);
      expect(complete).not.toHaveBeenCalled();
      finish();
      await vi.advanceTimersByTimeAsync(0);
      expect(complete).toHaveBeenCalledTimes(outcome === "empty" ? 1 : 0);
      expect(error).toHaveBeenCalledTimes(outcome !== "empty" ? 1 : 0);
      expect(vi.mocked(streamMetrics).mock.calls[0][1].aborted).toBe(true);
      if (outcome === "empty") expect(next.mock.calls.at(-1)?.[0].batch.series).toEqual([]);
      if (outcome === "limit") await vi.advanceTimersByTimeAsync(60000);
      expect(queryMetrics).not.toHaveBeenCalled();
      expect(streamMetrics).toHaveBeenCalledTimes(1);
    },
  );

  it.each(["unmount", "timeout"] as const)("stops pending fixed history on %s", async (stop) => {
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "Date"] });
    vi.mocked(queryMetrics).mockImplementation(async (input) => {
      const batch = snapshot(input);
      batch.coverage[0].reason = "monitoring_history_preparing";
      batch.coverage[0].status = "unavailable";
      batch.series[0].points[0].value = null;
      return batch;
    });
    vi.mocked(streamMetrics).mockImplementation(async (_input, signal) => {
      await new Promise<void>((resolve) =>
        signal.addEventListener("abort", () => resolve(), { once: true }),
      );
    });
    const error = vi.fn();
    const subscription = new SharedMetrics()
      .observe({ ...request, to: 7 * 86400000 }, false)
      .subscribe({ error });
    subscriptions.push(subscription);
    await vi.advanceTimersByTimeAsync(0);
    expect(streamMetrics).toHaveBeenCalledTimes(1);
    if (stop === "unmount") subscription.unsubscribe();
    await vi.advanceTimersByTimeAsync(120001);
    expect(vi.mocked(streamMetrics).mock.calls[0][1].aborted).toBe(true);
    expect(error).toHaveBeenCalledTimes(stop === "timeout" ? 1 : 0);
    await vi.advanceTimersByTimeAsync(300000);
    expect(queryMetrics).not.toHaveBeenCalled();
    expect(streamMetrics).toHaveBeenCalledTimes(1);
  });

  it("keeps a panel subscribed when a superseded historical request resolves after cancellation", async () => {
    const pending: Array<{
      input: MetricQueryRequest;
      signal: AbortSignal;
      resolve(batch: MetricBatch): void;
    }> = [];
    vi.mocked(streamMetrics).mockImplementation(async (input, signal, onEvent) => {
      pending.push({
        input,
        signal,
        resolve: (batch) => onEvent({ event: "snapshot", id: "1", data: JSON.stringify(batch) }),
      });
      if (!signal.aborted)
        await new Promise<void>((resolve) =>
          signal.addEventListener("abort", () => resolve(), { once: true }),
        );
    });
    const transport = new SharedMetrics();
    const first = vi.fn();
    const second = vi.fn();
    const complete = vi.fn();
    subscriptions.push(transport.observe(request, false).subscribe({ next: first, complete }));
    await vi.waitFor(() => expect(pending).toHaveLength(1));
    subscriptions.push(transport.observe(request, false).subscribe({ next: second, complete }));
    await vi.waitFor(() => expect(pending).toHaveLength(2));
    expect(pending[0].signal.aborted).toBe(true);
    pending[0].resolve(snapshot(pending[0].input));
    await new Promise<void>((resolve) => queueMicrotask(resolve));
    expect(complete).not.toHaveBeenCalled();
    pending[1].resolve(snapshot(pending[1].input));
    await vi.waitFor(() => expect(complete).toHaveBeenCalledTimes(2));
    expect(first).toHaveBeenCalledTimes(1);
    expect(second).toHaveBeenCalledTimes(1);
  });

  it("ignores a late live event from a transport replaced when another panel subscribes", async () => {
    const late: Array<() => void> = [];
    vi.mocked(streamMetrics).mockImplementation(async (input, signal, onEvent) => {
      onEvent({ event: "snapshot", id: "1", data: JSON.stringify(snapshot(input)) });
      late.push(() => {
        const old = snapshot(input);
        old.series[0].points[0].value = 999;
        onEvent({ event: "update", id: "2", data: JSON.stringify(old) });
      });
      await new Promise<void>((resolve) =>
        signal.addEventListener("abort", () => resolve(), { once: true }),
      );
    });
    const transport = new SharedMetrics();
    const values: MetricUpdate[] = [];
    subscriptions.push(transport.observe(request, true).subscribe((value) => values.push(value)));
    await vi.waitFor(() => expect(late).toHaveLength(1));
    subscriptions.push(transport.observe(request, true).subscribe());
    await vi.waitFor(() => expect(late).toHaveLength(2));
    late[0]();
    expect(values.at(-1)?.batch?.series[0].points[0].value).toBe(3);
  });

  it("reconnects with a fresh snapshot and a moving relative window, without retaining stale series", async () => {
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "Date"] });
    vi.setSystemTime(100000);
    vi.mocked(streamMetrics)
      .mockImplementationOnce(async (input, _signal, onEvent) => {
        onEvent({ event: "snapshot", id: "7", data: JSON.stringify(snapshot(input)) });
        throw new Error("disconnected");
      })
      .mockImplementation(async (input, signal, onEvent) => {
        onEvent({
          event: "snapshot",
          id: "1",
          data: JSON.stringify({ ...snapshot(input), series: [] }),
        });
        await new Promise<void>((resolve) =>
          signal.addEventListener("abort", () => resolve(), { once: true }),
        );
      });
    const values: MetricUpdate[] = [];
    subscriptions.push(
      new SharedMetrics().observe(request, true).subscribe((value) => values.push(value)),
    );
    await vi.advanceTimersByTimeAsync(0);
    expect(values[0].batch?.series).toHaveLength(1);
    expect(values[1].error?.message).toBe("disconnected");
    await vi.advanceTimersByTimeAsync(1000);
    expect(streamMetrics).toHaveBeenCalledTimes(2);
    expect(vi.mocked(streamMetrics).mock.calls[1][0]).toMatchObject({ from: 98000, to: 101000 });
    expect(values.at(-1)?.batch?.series).toEqual([]);
    expect(values.at(-1)?.error).toBeUndefined();
  });

  it("reports an explicit first-frame failure even when the snapshot could not be encoded", async () => {
    vi.useFakeTimers();
    vi.mocked(streamMetrics).mockImplementation(async (_input, _signal, onEvent) => {
      onEvent({ event: "error", id: "1", data: '{"code":"dashboard_query_unavailable"}' });
    });
    const error = vi.fn();
    subscriptions.push(new SharedMetrics().observe(request, false).subscribe({ error }));
    await vi.advanceTimersByTimeAsync(0);
    expect(error).toHaveBeenCalledWith(new Error("Metric stream failed"));
  });

  it("backs off when every connection ends right after its progressive snapshot and first delta", async () => {
    vi.useFakeTimers();
    vi.mocked(streamMetrics).mockImplementation(async (input, _signal, onEvent) => {
      const data = JSON.stringify({ ...snapshot(input), complete: false });
      onEvent({ event: "snapshot", id: "1", data });
      onEvent({ event: "update", id: "2", data });
    });
    const values: MetricUpdate[] = [];
    subscriptions.push(
      new SharedMetrics().observe(request, true).subscribe((value) => values.push(value)),
    );
    await vi.advanceTimersByTimeAsync(2999);
    expect(streamMetrics).toHaveBeenCalledTimes(2);
    expect(values.at(-1)?.error?.message).toBe("Metric stream disconnected");
    await vi.advanceTimersByTimeAsync(1);
    expect(streamMetrics).toHaveBeenCalledTimes(3);
  });

  it("renews a healthy live stream without flashing errors but reports a stalled replacement", async () => {
    vi.useFakeTimers();
    let resume: (() => void) | undefined;
    vi.mocked(streamMetrics)
      .mockImplementationOnce(async (input, _signal, onEvent) => {
        onEvent({ event: "snapshot", id: "1", data: JSON.stringify(snapshot(input)) });
        onEvent({ event: "heartbeat", id: "2", data: "{}" });
      })
      .mockImplementation(async (input, signal, onEvent) => {
        resume = () =>
          onEvent({ event: "snapshot", id: "1", data: JSON.stringify(snapshot(input)) });
        await new Promise<void>((resolve) =>
          signal.addEventListener("abort", () => resolve(), { once: true }),
        );
      });
    const values: MetricUpdate[] = [];
    subscriptions.push(
      new SharedMetrics().observe(request, true).subscribe((value) => values.push(value)),
    );
    await vi.advanceTimersByTimeAsync(1000);
    expect(streamMetrics).toHaveBeenCalledTimes(2);
    expect(values).toHaveLength(1);
    expect(values[0].error).toBeUndefined();
    await vi.advanceTimersByTimeAsync(5000);
    expect(values.at(-1)?.error?.message).toBe("Metric stream disconnected");
    expect(values.at(-1)?.batch).toEqual(values[0].batch);
    resume!();
    expect(values.at(-1)?.error).toBeUndefined();
  });

  it("keeps one subscription through repeated transient refresh failures and resumes with a new snapshot", async () => {
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "Date"] });
    vi.setSystemTime(100000);
    vi.mocked(streamMetrics)
      .mockRejectedValueOnce(new Error("Please try again later."))
      .mockRejectedValueOnce(new Error("Please try again later."))
      .mockRejectedValueOnce(new Error("Please try again later."))
      .mockImplementation(async (input, signal, onEvent) => {
        onEvent({ event: "snapshot", id: "1", data: JSON.stringify(snapshot(input)) });
        await new Promise<void>((resolve) =>
          signal.addEventListener("abort", () => resolve(), { once: true }),
        );
      });
    const updates = vi.fn();
    const error = vi.fn();
    const subscription = new SharedMetrics()
      .observe(request, true)
      .subscribe({ next: updates, error });
    subscriptions.push(subscription);
    await vi.advanceTimersByTimeAsync(0);
    expect(streamMetrics).toHaveBeenCalledTimes(1);
    await vi.advanceTimersByTimeAsync(1000);
    expect(streamMetrics).toHaveBeenCalledTimes(2);
    await vi.advanceTimersByTimeAsync(2000);
    expect(streamMetrics).toHaveBeenCalledTimes(3);
    await vi.advanceTimersByTimeAsync(4000);
    expect(streamMetrics).toHaveBeenCalledTimes(4);
    expect(error).not.toHaveBeenCalled();
    expect(subscription.closed).toBe(false);
    expect(updates.mock.calls.at(-1)?.[0].batch?.series[0].points[0].value).toBe(3);
    expect(queryMetrics).not.toHaveBeenCalled();
    subscription.unsubscribe();
    await vi.advanceTimersByTimeAsync(0);
    expect(vi.mocked(streamMetrics).mock.calls[3][1].aborted).toBe(true);
    await vi.advanceTimersByTimeAsync(30000);
    expect(streamMetrics).toHaveBeenCalledTimes(4);
  });

  it.each([401, 403])(
    "stops reconnecting after terminal authorization failure %i",
    async (status) => {
      const denied = Object.assign(new Error("Denied"), { status });
      vi.mocked(streamMetrics).mockRejectedValue(denied);
      const error = vi.fn();
      subscriptions.push(new SharedMetrics().observe(request, true).subscribe({ error }));
      await vi.waitFor(() => expect(error).toHaveBeenCalledWith(denied));
      expect(streamMetrics).toHaveBeenCalledTimes(1);
    },
  );
});
