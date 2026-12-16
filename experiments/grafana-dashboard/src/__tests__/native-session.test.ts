// @vitest-environment jsdom
import { act, createElement, StrictMode } from "react";
import { createRoot, type Root } from "react-dom/client";
import i18n from "i18next";
import { initReactI18next } from "react-i18next";
import { CanceledError } from "axios";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { api } from "@/lib/http-client";
import { useAuthStore, type AuthBundle } from "@/stores/auth-store";
import { config } from "@grafana/runtime";
import NativeDashboard from "../main";
import { loadDashboard, streamMetrics } from "../dashboard-api";

const lifecycle = vi.hoisted(() => ({ created: 0, mounted: 0, unmounted: 0 }));
const theme = vi.hoisted(() => ({ resolvedTheme: "dark", primary: "rgb(255, 128, 64)" }));
vi.mock("@/i18n/config", () => ({ default: i18n }));
vi.mock("@/lib/auth-session", () => ({
  resolveAuthentication: vi.fn(async () => ({ kind: "authenticated" })),
  refreshAuthentication: vi.fn(async () => ({ kind: "anonymous" })),
  applyAuthRotation: vi.fn(),
  clearAuthentication: vi.fn(),
  getFreshAuthHeaders: vi.fn(),
}));
vi.mock("@/lib/handle-server-error", () => ({ handleServerError: vi.fn() }));
vi.mock("@/context/theme-provider", () => ({ useTheme: () => theme }));
vi.mock("@/lib/theme-color", () => ({
  useThemeColor: (token: string) => (token === "--primary" ? theme.primary : "rgb(32, 32, 32)"),
}));
vi.mock("@/components/error-state", () => ({
  ErrorState: () => createElement("div", { role: "alert" }, "Load failed"),
}));
vi.mock("@/components/loading-state", () => ({
  LoadingState: () => createElement("div", null, "Loading"),
}));
vi.mock("@emotion/react", () => ({ Global: () => null }));
vi.mock("@grafana/data", async () => ({
  createTheme: (options: unknown) => ({ v1: {}, ...(options as object) }),
  ThemeContext: (await import("react")).createContext({}),
}));
vi.mock("@grafana/runtime", () => ({
  config: { bootData: { user: {} } },
}));
vi.mock("@grafana/ui", () => ({
  PortalContainer: () => createElement("div", { id: "grafana-portal-container" }),
}));
vi.mock("../adapters/location-service", () => ({
  locationService: { getHistory: () => history },
}));
const history = { location: {}, listen: () => () => {} };
vi.mock("@grafana/runtime/internal", () => ({ getFeatureFlagClient: () => ({}) }));
vi.mock("@openfeature/react-sdk", () => ({
  OpenFeatureProvider: ({ children }: { children: unknown }) => children,
}));
vi.mock("react-router-dom", () => ({ Router: ({ children }: { children: unknown }) => children }));
vi.mock("../../vendor/grafana/packages/grafana-ui/src/themes/GlobalStyles/dashboardGrid", () => ({
  getDashboardGridStyles: () => ({}),
}));
vi.mock("../../vendor/grafana/packages/grafana-ui/src/themes/GlobalStyles/uPlot", () => ({
  getUplotStyles: () => ({}),
}));
vi.mock("../runtime", () => ({
  initializeNativeRuntime: vi.fn(async () => {}),
  refreshNativeLanguage: vi.fn(async () => {}),
}));
vi.mock("../entry", () => ({ initializeDashboardLanguage: vi.fn(async () => {}) }));
vi.mock("../adapters/plugin-loader", () => ({
  initializeNativePanelPlugins: vi.fn(async () => {}),
}));
vi.mock("../host-dashboard", async () => {
  const React = await import("react");
  return {
    HostDashboard: class {
      id = ++lifecycle.created;
      title: string;
      draft = 0;
      applyScopeSearch = vi.fn();
      constructor(envelope: { dashboard: { title: string } }) {
        this.title = envelope.dashboard.title;
      }
      Component = ({ model }: { model: { title: string; draft: number } }) => {
        const [draft, setDraft] = React.useState(model.draft);
        React.useEffect(() => {
          lifecycle.mounted++;
          return () => {
            lifecycle.unmounted++;
          };
        }, []);
        return React.createElement(
          "button",
          {
            onClick: () => {
              model.draft++;
              setDraft(model.draft);
            },
          },
          `${model.title}:draft:${draft}`,
        );
      };
    },
  };
});
type Adapter = Extract<NonNullable<typeof api.defaults.adapter>, (...args: never[]) => unknown>;
type RequestConfig = Parameters<Adapter>[0];
type Response = Awaited<ReturnType<Adapter>>;
interface PendingResponse {
  config: RequestConfig;
  resolve: (response: Response) => void;
  reject: (error: unknown) => void;
}
let root: Root;
let container: HTMLDivElement;
let pending: PendingResponse[];
const originalAdapter = api.defaults.adapter;

function bundle(id = 1, role = 100, sid = "session-one"): AuthBundle {
  return {
    user: { id, username: `user-${id}`, role },
    token_type: "Bearer",
    access_token: "fixture-only",
    access_expires_at: Math.floor(Date.now() / 1000) + 3600,
    session: {
      sid,
      current: true,
      login_method: "password",
      ip: "127.0.0.1",
      user_agent: "fixture",
      created_at: 1,
      last_active_at: 1,
      expires_at: 9999999999,
    },
  };
}

async function respond(title: string) {
  const request = pending.at(-1)!;
  expect(request).toBeDefined();
  await act(async () =>
    request.resolve({
      config: request.config,
      data: { success: true, data: { revision: 1, dashboard: { title, panels: [] } } },
      status: 200,
      statusText: "OK",
      headers: {},
    }),
  );
}

beforeEach(async () => {
  vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true);
  await i18n.use(initReactI18next).init({
    lng: "en",
    fallbackLng: "en",
    resources: { en: { translation: {} }, fr: { translation: {} } },
  });
  lifecycle.created = 0;
  lifecycle.mounted = 0;
  lifecycle.unmounted = 0;
  theme.resolvedTheme = "dark";
  theme.primary = "rgb(255, 128, 64)";
  useAuthStore.getState().auth.setBundle(bundle());
  Object.assign(config.bootData.user, { isSignedIn: false, isGrafanaAdmin: false, id: 0 });
  pending = [];
  api.defaults.adapter = (request) =>
    new Promise((resolve, reject) => {
      pending.push({ config: request, resolve, reject });
      request.signal?.addEventListener?.("abort", () => reject(new CanceledError("aborted")), {
        once: true,
      });
    });
  container = document.createElement("div");
  document.body.append(container);
  root = createRoot(container);
});

afterEach(async () => {
  await act(async () => root.unmount());
  for (const request of pending) request.reject(new CanceledError("cleanup"));
  await act(async () => {});
  api.defaults.adapter = originalAdapter;
  container.remove();
  useAuthStore.getState().auth.reset();
  vi.unstubAllGlobals();
});

describe("native dashboard authenticated lifecycle", () => {
  it("advertises point deletions on the stream while accepting an older server snapshot", async () => {
    const request = { from: 1000, to: 4000, interval_ms: 1000, queries: [] };
    const snapshot = { from: 1000, to: 4000, series: [], coverage: [] };
    const stream = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(
          new TextEncoder().encode(`event: snapshot\ndata: ${JSON.stringify(snapshot)}\n\n`),
        );
        controller.close();
      },
    });
    const transport = vi.spyOn(api, "post").mockResolvedValue({ data: stream });
    const onEvent = vi.fn();
    const signal = new AbortController().signal;
    try {
      await streamMetrics(request, signal, onEvent);
      expect(transport).toHaveBeenCalledWith(
        "/api/dashboard/stream",
        { ...request, point_deltas: true },
        expect.objectContaining({
          signal,
          adapter: "fetch",
          responseType: "stream",
          headers: { Accept: "text/event-stream", "X-Dashboard-Progressive": "1" },
        }),
      );
      expect(request).not.toHaveProperty("point_deltas");
      expect(onEvent).toHaveBeenCalledWith(
        expect.objectContaining({ event: "snapshot", data: JSON.stringify(snapshot) }),
      );
    } finally {
      transport.mockRestore();
    }
  });

  it("does not share cancellation between two layout loads in the same session", async () => {
    const previous = new AbortController();
    const first = loadDashboard(previous.signal).catch((error: unknown) => error);
    await act(async () => {});
    expect(pending).toHaveLength(1);
    previous.abort();
    const next = loadDashboard(new AbortController().signal);
    await act(async () => {});
    expect(pending).toHaveLength(2);
    await respond("Independent load");
    await expect(next).resolves.toMatchObject({ dashboard: { title: "Independent load" } });
    expect(await first).toBeInstanceOf(Error);
  });

  it("loads successfully in StrictMode after the first abortable GET is cancelled", async () => {
    await act(async () =>
      root.render(createElement(StrictMode, null, createElement(NativeDashboard))),
    );
    expect(pending).toHaveLength(1);
    await respond("Shared dashboard");
    expect(container.textContent).toContain("Shared dashboard:draft:0");
    expect(container.querySelector("[role=alert]")).toBeNull();
  });

  it("unmounts privileged data on role loss and reloads for a new user or session", async () => {
    await act(async () => root.render(createElement(NativeDashboard)));
    await respond("Root data");
    await act(async () => container.querySelector("button")!.click());
    expect(container.textContent).toContain("draft:1");
    await act(async () => useAuthStore.getState().auth.setBundle(bundle(1, 10)));
    expect(container.textContent).not.toContain("Root data");
    expect(lifecycle.unmounted).toBe(1);
    expect(config.bootData.user.isGrafanaAdmin).toBe(false);
    await respond("Admin data");
    expect(container.textContent).toContain("Admin data:draft:0");

    await act(async () => useAuthStore.getState().auth.setBundle(bundle(2, 10, "session-two")));
    expect(container.textContent).not.toContain("Admin data");
    await respond("Second admin");
    expect(config.bootData.user.id).toBe(2);
    const count = pending.length;
    await act(async () => useAuthStore.getState().auth.setBundle(bundle(2, 1, "session-two")));
    expect(container.textContent).not.toContain("Second admin");
    expect(pending).toHaveLength(count);
    expect(config.bootData.user.isGrafanaAdmin).toBe(false);
    await act(async () => useAuthStore.getState().auth.reset());
    expect(config.bootData.user).toMatchObject({
      isSignedIn: false,
      id: 0,
      login: "",
      name: "",
      email: "",
      isGrafanaAdmin: false,
    });
  });

  it("aborts an old session load and preserves an edited scene across language and host theme changes", async () => {
    await act(async () => root.render(createElement(NativeDashboard)));
    const previous = pending[0];
    await act(async () =>
      useAuthStore.getState().auth.setBundle(bundle(1, 100, "renewed-session")),
    );
    expect(previous.config.signal?.aborted).toBe(true);
    await respond("Current scene");
    await act(async () => container.querySelector("button")!.click());
    const creations = lifecycle.created;
    const requests = pending.length;
    await act(async () => {
      await i18n.changeLanguage("fr");
    });
    expect(config.theme2.colors).toMatchObject({
      mode: "dark",
      primary: { main: "rgb(255, 128, 64)" },
    });
    theme.resolvedTheme = "light";
    theme.primary = "rgb(64, 128, 255)";
    await act(async () => root.render(createElement(NativeDashboard)));
    expect(config.theme2.colors).toMatchObject({
      mode: "light",
      primary: { main: "rgb(64, 128, 255)" },
    });
    expect(container.textContent).toContain("Current scene:draft:1");
    expect(lifecycle.created).toBe(creations);
    expect(pending).toHaveLength(requests);
  });
});
