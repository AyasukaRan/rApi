// @vitest-environment jsdom
import { act, createElement, type ReactNode } from "react";
import { createRoot } from "react-dom/client";
import { I18nextProvider } from "react-i18next";
import i18n from "i18next";
import type { DataFrame, PanelPlugin, PanelProps } from "@grafana/data";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { channelKeyReportFrame, type RoutingComparison } from "../channel-key-report";
import { ChannelKeyComparisonPanel } from "../panels/channel-key-comparison";

// Drive the native chart's render slot at a shared cursor. Exercise the real
// field transforms, account selection, and tooltip without a canvas in jsdom.
const chart = vi.hoisted(() => ({ frames: [] as DataFrame[], at: 2000 }));
vi.mock("app/core/components/TimeSeries/TimeSeries", () => ({
  TimeSeries: ({
    frames,
    children,
  }: {
    frames: DataFrame[];
    children: (config: object, frame: DataFrame) => ReactNode;
  }) => {
    chart.frames = frames;
    return children({}, frames[0]);
  },
}));
vi.mock("@grafana/ui/internal", () => ({
  KeyboardPlugin: () => null,
  EventBusPlugin: () => null,
  XAxisInteractionAreaPlugin: () => null,
  TooltipHoverMode: { xAll: "xAll" },
  TooltipPlugin2: ({
    render,
  }: {
    render: (config: object, indices: number[], series: number, pinned: boolean) => ReactNode;
  }) => render({}, [chart.frames[0].fields[0].values.indexOf(chart.at)], 1, false),
}));

vi.hoisted(() => {
  vi.stubGlobal("matchMedia", (media: string) => ({
    media,
    matches: false,
    addListener() {},
    removeListener() {},
    addEventListener() {},
    removeEventListener() {},
  }));
  vi.stubGlobal(
    "ResizeObserver",
    class {
      observe() {}
      unobserve() {}
      disconnect() {}
    },
  );
  vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true);
});
beforeAll(async () => {
  await i18n.init({ lng: "en", resources: { en: { translation: {} } } });
});
afterAll(() => {
  vi.unstubAllGlobals();
});

it("plots confirmed spend against the target at the cursor and leaves empty intervals blank", async () => {
  const el = document.createElement("div");
  document.body.append(el);
  const root = createRoot(el);
  const group: RoutingComparison = {
    channel: "DeepSeek",
    unconfirmed: 0,
    windowCosts: [
      [1000, 2],
      [4000, 1],
      [5000, 3],
      [6000, 6],
      [7000, 1],
    ],
    classification: "",
    upperBound: false,
    items: [
      {
        name: "Key #1,3",
        target: 90,
        actual: 47,
        decrease: 30,
        external: 35,
        delta: -43,
        history: [
          [1000, 30],
          [2000, 40],
          [3000, 55],
          [4000, 80],
        ],
        actualHistory: [
          [1000, 3000, 42.5],
          [4000, 5000, 0],
          [5000, 6000, 20],
          [6000, 7000, 50],
          [7000, 8000, 10],
        ],
      },
    ],
  };
  const show = async () =>
    act(async () =>
      root.render(
        createElement(
          I18nextProvider,
          { i18n },
          createElement(ChannelKeyComparisonPanel, {
            groups: [group],
            native: () => null,
            trend: { panel: () => null } as unknown as PanelPlugin,
            options: {
              width: 1122,
              height: 246,
              timeZone: "utc",
              replaceVariables: (s: string) => s,
            } as PanelProps,
          }),
        ),
      ),
    );
  try {
    await show();
    await act(async () =>
      [...el.querySelectorAll("button")].find((n) => n.textContent === "Target history")!.click(),
    );
    const [, actual, target] = chart.frames[0].fields;
    expect(actual.config.color).toEqual(target.config.color);
    expect(target.config.custom.lineStyle.fill).toBe("dash");
    expect(actual.config.custom.lineStyle.fill).toBe("solid");
    expect([...el.querySelectorAll("tbody td")].map((n) => n.textContent)).toEqual([
      "Key #1,3",
      "42.5%",
      "40%",
      "+2.5",
    ]);
    chart.at = 3000;
    await show();
    expect(el.querySelector("tbody")?.textContent).not.toContain("42.5%");
    expect(el.querySelector("tbody")?.textContent).toContain("55%");
    chart.at = 4000;
    await show();
    expect([...el.querySelectorAll("tbody td")].map((n) => n.textContent)).toEqual([
      "Key #1,3",
      "0%",
      "80%",
      "−80",
    ]);
    const switchRoll = () =>
      act(async () =>
        el.querySelector<HTMLButtonElement>('button[aria-label="Last 3 intervals"]')!.click(),
      );
    await switchRoll();
    // No carry over the gap. Weight intervals by confirmed money, not mean share.
    expect(el.querySelector("tbody tr td:nth-child(2)")?.textContent).toBe("0%");
    chart.at = 6000;
    await show();
    expect(el.querySelector("tbody tr td:nth-child(2)")?.textContent).toBe("36%");
    chart.at = 7000;
    await show();
    expect(el.querySelector("tbody tr td:nth-child(2)")?.textContent).toBe("37%");
    await switchRoll();
    expect(el.querySelector("tbody tr td:nth-child(2)")?.textContent).toBe("10%");
    await act(async () =>
      el.querySelector<HTMLButtonElement>('button[aria-label="Site share"]')!.click(),
    );
    expect(chart.frames[0].fields).toHaveLength(2);
    expect(chart.frames[0].fields[1].values).toEqual([30, 40, 55, 80]);
  } finally {
    await act(async () => root.unmount());
    el.remove();
  }
});

it("keeps four accounts and their total in the compact detail view without wrapping notes or tall gauges", () => {
  const labels = { channel_id: "2" };
  const base = { channel: "DeepSeek", note: "", usage: 1000, share: 100 };
  const total = { ...base, labels, key: "Total", estimated: 8, unconfirmed: 12 };
  const keys = Array.from({ length: 14 }, (_, index) => {
    const id = String(index + 1);
    return {
      ...base,
      key: "Key #" + id,
      labels: { ...labels, key: "Key #" + id, key_identity: id, target_weight: "1" },
      usage: 10,
      share: 1,
    };
  });
  const channels = [[1, 3], [2], [4], [5, 6, 7, 8, 9, 10, 11, 12, 13, 14]].map((ids) => ({
    ...base,
    key: "Key #" + ids.join(","),
    labels: { ...labels, account: "Key #" + ids.join(","), account_keys: ids.join(",") },
    external: 5,
    upperBound: true,
  }));
  const frame = channelKeyReportFrame(
    "A",
    {
      cost: { rows: [total, ...keys], hasUnconfirmedAmount: true },
      tokens: { rows: [total, ...keys], hasUnconfirmedAmount: false },
      balance: { rows: [total, ...channels], hasUnconfirmedAmount: false },
    },
    [],
    [],
  )!;
  expect(frame.length).toBe(5);
  const visible = frame.fields.filter((f) => !f.config.custom?.hideFrom?.viz);
  expect(visible.map((f) => f.name)).not.toContain("Note");
  expect(visible[0].values).toContain("Key #5–14");
  expect(visible[0].values).toContain("Key #1,3");
  expect(
    visible.every(
      (f) => !f.config.custom?.wrapText && f.config.custom?.cellOptions?.type !== "gauge",
    ),
  ).toBe(true);
  expect(
    visible.reduce(
      (sum, field) => sum + (field.config.custom?.width ?? field.config.custom?.minWidth ?? 150),
      0,
    ),
  ).toBeLessThanOrEqual(1080);
});

it("shows the target and actual together and only opens the explanations on request", async () => {
  const translation = i18n.createInstance();
  await translation.init({ lng: "en", resources: { en: { translation: {} } } });
  const group: RoutingComparison = {
    channel: "DeepSeek",
    unconfirmed: 3,
    classification: "Three unknown",
    upperBound: true,
    items: [
      {
        name: "Key #4",
        target: 7.66,
        actual: 7.65,
        external: 14.83,
        decrease: 13.4,
        delta: -0.01,
        history: [],
      },
    ],
  };
  const el = document.createElement("div");
  document.body.append(el);
  const root = createRoot(el);
  try {
    const show = async (width: number) =>
      act(async () =>
        root.render(
          createElement(
            I18nextProvider,
            { i18n: translation },
            createElement(ChannelKeyComparisonPanel, {
              groups: [group],
              native: () => null,
              options: { width, height: 246 } as PanelProps,
            }),
          ),
        ),
      );
    await show(1122);
    const headers = [...el.querySelectorAll("th")].map((n) => n.textContent);
    expect(headers.slice(1, 4)).toEqual(["Current target", "Site share", "Gap (pp)"]);
    expect([...el.querySelectorAll("tbody td")].map((n) => n.textContent)).toEqual([
      "Key #4",
      "7.66%",
      "7.65%",
      "−0.01",
      "13.4%",
      "14.83%",
    ]);
    expect(el.textContent).not.toContain("Three unknown");
    const help = el.querySelector<HTMLButtonElement>(
      'button[aria-label="How shares are calculated"]',
    )!;
    expect(help?.getAttribute("aria-expanded")).toBe("false");
    await act(async () => help.click());
    expect(document.body.textContent).toContain("Three unknown");
    expect(help.getAttribute("aria-expanded")).toBe("true");
    await act(async () => help.click());
    await show(360);
    expect([...el.querySelectorAll("tbody td")].map((n) => n.textContent)).toEqual([
      "Key #4",
      "7.66%",
      "7.65%",
      "−0.01",
    ]);
  } finally {
    await act(async () => root.unmount());
    el.remove();
  }
});
