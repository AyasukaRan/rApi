import { Observable, type Subscriber } from "rxjs";
import { dateMath } from "@grafana/data";
import { getServerErrorStatus } from "@/lib/server-error-message";
import { streamMetrics } from "./dashboard-api";
import { isConsumedMetric } from "./dashboard-config";
import {
  mergeMetricBatch,
  parseMetricBatch,
  type MetricBatch,
  type MetricQueryRequest,
} from "./metrics";

export interface MetricUpdate {
  batch?: MetricBatch;
  error?: Error;
  streaming: boolean;
  reportAsOf?: number;
}
interface Listener {
  id: string;
  request: MetricQueryRequest;
  live: boolean;
  observer: Subscriber<MetricUpdate>;
  lastReport?: MetricBatch;
}
interface Job {
  controller: AbortController;
  signature: string;
  result?: MetricBatch;
}

// One live transport for the dashboard, independent of native panel/render lifetimes.
export class SharedMetrics {
  private listeners = new Map<string, Listener>();
  private jobs = new Map<string, Job>();
  private nextId = 0;
  private queued = false;

  observe(request: MetricQueryRequest, live: boolean): Observable<MetricUpdate> {
    return new Observable((observer) => {
      const id = `P${++this.nextId}`;
      this.listeners.set(id, { id, request, live, observer });
      this.schedule();
      return () => {
        this.listeners.delete(id);
        this.schedule();
      };
    });
  }

  private schedule() {
    if (this.queued) return;
    this.queued = true;
    // Native time-range changes enqueue one timer task per panel.
    setTimeout(() => {
      this.queued = false;
      this.reconcile();
    }, 0);
  }

  private reconcile() {
    const groups = new Map<string, Listener[]>();
    for (const listener of this.listeners.values()) {
      let key = "live:rolling";
      if (listener.live && listener.request.calendar_day_timezone)
        key = `live:calendar:${listener.request.calendar_day_timezone}`;
      else if (!listener.live)
        key = JSON.stringify([
          listener.request.from,
          listener.request.to,
          listener.request.interval_ms,
          listener.request.calendar_day_timezone,
        ]);
      groups.set(key, [...(groups.get(key) ?? []), listener]);
    }
    for (const [key, job] of this.jobs) {
      if (!groups.has(key)) {
        job.controller.abort();
        this.jobs.delete(key);
      }
    }
    for (const [key, listeners] of groups) {
      const request: MetricQueryRequest = {
        from: Math.min(...listeners.map((item) => item.request.from)),
        to: Math.max(...listeners.map((item) => item.request.to)),
        interval_ms: Math.min(...listeners.map((item) => item.request.interval_ms)),
        queries: listeners.flatMap((item) =>
          item.request.queries.map((query, index) => ({ ...query, refId: `${item.id}_${index}` })),
        ),
        ...(listeners[0].request.calendar_day_timezone
          ? { calendar_day_timezone: listeners[0].request.calendar_day_timezone }
          : {}),
      };
      const signature = JSON.stringify(request);
      if (this.jobs.get(key)?.signature === signature) continue;
      this.jobs.get(key)?.controller.abort();
      const job = { controller: new AbortController(), signature };
      this.jobs.set(key, job);
      void this.run(job, request, listeners, listeners[0].live);
    }
  }

  private deliver(job: Job, listeners: Listener[], live: boolean, error?: Error) {
    for (const listener of listeners) {
      if (!this.listeners.has(listener.id)) continue;
      // Saved RefIDs may already occupy the API's full identifier length.
      const refs = new Map(
        listener.request.queries.map((query, index) => [`${listener.id}_${index}`, query.refId]),
      );
      let batch: MetricBatch | undefined;
      if (job.result) {
        let from = listener.request.from;
        if (live) {
          from = listener.request.calendar_day_timezone
            ? job.result.from
            : job.result.to - (listener.request.to - listener.request.from);
        }
        batch = {
          ...job.result,
          from,
          series: job.result.series
            .filter((series) => refs.has(series.refId))
            .map((series) => ({
              ...series,
              refId: refs.get(series.refId)!,
              points: series.points.filter(
                (point) => point.ts >= from && point.ts < job.result!.to,
              ),
            })),
          coverage: job.result.coverage
            .filter((item) => refs.has(item.refId))
            .map((item) => ({ ...item, refId: refs.get(item.refId)! })),
        };
      }
      // The writer can be between two ledger batches. Retain a complete
      // report only for this subscription, never in the shared delta base.
      if (live && listener.request.queries.every((q) => isConsumedMetric(q.metric))) {
        const last = listener.lastReport;
        const coverage = batch?.coverage ?? [];
        if (
          !error &&
          batch &&
          last &&
          coverage.length > 0 &&
          coverage.every((item) => item.reason === "consumed_report_pending") &&
          (!listener.request.calendar_day_timezone || last.from === batch.from) &&
          batch.from < last.to &&
          batch.to >= last.to &&
          batch.to - last.to <= 15_000
        ) {
          listener.observer.next({ batch: last, streaming: true, reportAsOf: last.to });
          continue;
        }
        listener.lastReport =
          !error &&
          batch &&
          coverage.length > 0 &&
          coverage.every((item) => item.status !== "unavailable") &&
          batch.series.some((s) => s.points.some((p) => p.value != null))
            ? batch
            : undefined;
      }
      listener.observer.next({ batch, error, streaming: live });
    }
  }

  private async run(job: Job, request: MetricQueryRequest, listeners: Listener[], live: boolean) {
    const signal = job.controller.signal;
    if (!live) {
      // Fixed ranges use the same progressively completed stream. Waiting for
      // a full POST response first would put the old source barrier back.
      const deadline = setTimeout(() => {
        if (!signal.aborted)
          for (const listener of listeners)
            listener.observer.error(new Error("Data is incomplete."));
        job.controller.abort();
      }, 120000);
      signal.addEventListener("abort", () => clearTimeout(deadline), { once: true });
    }
    let retryDelay = 1000;
    let renewalWarning: ReturnType<typeof setTimeout> | undefined;
    signal.addEventListener("abort", () => clearTimeout(renewalWarning), { once: true });
    const window = request.to - request.from;
    while (!signal.aborted) {
      let cursor = 0;
      let hasSnapshot = false;
      let receivedHeartbeat = false;
      try {
        let to = live ? Date.now() : request.to;
        const from = !live
          ? request.from
          : request.calendar_day_timezone
            ? dateMath
                .toDateTime("now/d", {
                  now: to,
                  timezone: request.calendar_day_timezone,
                  roundUp: false,
                })!
                .valueOf()
            : to - window;
        if (request.calendar_day_timezone) to = Math.max(to, from + 1);
        await streamMetrics({ ...request, from, to, rolling: live }, signal, (event) => {
          if (signal.aborted) return;
          if (!event.event || !["snapshot", "update", "heartbeat", "error"].includes(event.event))
            return;
          const sequence = Number(event.id);
          if (!Number.isSafeInteger(sequence) || sequence < 1)
            throw new Error("Invalid metric event sequence");
          if (sequence <= cursor) return;
          const snapshot = event.event === "snapshot";
          // Deltas are not cumulative; a missing event requires a new snapshot.
          if (!snapshot && sequence !== cursor + 1) throw new Error("Data is incomplete.");
          if (!snapshot && !hasSnapshot && event.event !== "error")
            throw new Error("Metric snapshot missing");
          cursor = sequence;
          if (event.event === "heartbeat") {
            // Progressive snapshots and deltas can all precede an immediate EOF.
            receivedHeartbeat = true;
            retryDelay = 1000;
            return;
          }
          if (event.event === "error") {
            let code: unknown;
            try {
              code = JSON.parse(event.data)?.code;
            } catch {
              // Never show an unvalidated server payload in the dashboard.
            }
            if (code === "dashboard_query_limit")
              throw Object.assign(
                new Error(
                  "Dashboard query limit exceeded. Reduce the time range, panels, or distinct filters and groups.",
                ),
                { status: 400 },
              );
            throw new Error("Metric stream failed");
          }
          const batch = parseMetricBatch(JSON.parse(event.data));
          job.result = mergeMetricBatch(job.result, batch, snapshot);
          hasSnapshot = true;
          clearTimeout(renewalWarning);
          this.deliver(job, listeners, live);
          if (
            !live &&
            job.result.complete !== false &&
            !job.result.coverage.some(
              (item) =>
                item.reason === "monitoring_history_preparing" ||
                item.reason === "dashboard_source_preparing",
            )
          ) {
            for (const listener of listeners) listener.observer.complete();
            job.controller.abort();
          }
        });
        if (signal.aborted) return;
        if (!live || !receivedHeartbeat || job.result?.complete === false)
          throw new Error("Metric stream disconnected");
        // The server rotates healthy live streams. Keep the last batch while
        // renewing, but warn if a new snapshot misses the next refresh.
        renewalWarning = setTimeout(() => {
          this.deliver(job, listeners, true, new Error("Metric stream disconnected"));
        }, 5000);
        continue;
      } catch (error) {
        clearTimeout(renewalWarning);
        if (signal.aborted) return;
        if (!live) {
          for (const listener of listeners) listener.observer.error(error);
          job.controller.abort();
          return;
        }
        if ([400, 401, 403].includes(getServerErrorStatus(error) ?? 0)) {
          for (const listener of listeners) listener.observer.error(error);
          job.controller.abort();
          return;
        }
        this.deliver(
          job,
          listeners,
          true,
          error instanceof Error ? error : new Error("Request failed"),
        );
      }
      if (signal.aborted) return;
      await new Promise<void>((resolve) => {
        const finish = () => {
          clearTimeout(timer);
          signal.removeEventListener("abort", finish);
          resolve();
        };
        const timer = setTimeout(finish, retryDelay);
        signal.addEventListener("abort", finish, { once: true });
      });
      retryDelay = Math.min(30000, retryDelay * 2);
    }
  }
}
