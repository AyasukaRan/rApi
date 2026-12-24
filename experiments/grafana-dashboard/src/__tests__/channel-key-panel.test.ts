// @vitest-environment jsdom
import { act, createElement } from "react";
import { createRoot } from "react-dom/client";
import { I18nextProvider } from "react-i18next";
import i18n from "i18next";
import type { PanelProps } from "@grafana/data";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { channelKeyReportFrame, type RoutingComparison } from "../channel-key-report";
import { ChannelKeyComparisonPanel } from "../panels/channel-key-comparison";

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
