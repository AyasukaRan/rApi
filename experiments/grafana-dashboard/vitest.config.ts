import path from "node:path";
import { defineConfig } from "vitest/config";
import { nativeDashboardBuildOptions } from "./build-options";

// Resolve retained private source and published public packages exactly as the browser build.
// In particular, native package.json self-references must not redirect public imports into
// an intentionally incomplete copy of Grafana's monorepo packages.
const { alias } = nativeDashboardBuildOptions(path.resolve("."));

export default defineConfig({
  resolve: {
    // Shared web controls and the native dashboard must use one React dispatcher.
    dedupe: ["@base-ui/react", "@base-ui/utils"],
    alias: [
      { find: "@", replacement: path.resolve("../../web/src") },
      ...Object.entries(alias).map(([name, replacement]) => ({
        find: name.endsWith("$")
          ? new RegExp(`^${name.slice(0, -1).replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}$`)
          : name,
        // CJS require() bypasses Vite's i18n aliases; exercise the browser's published ESM.
        replacement:
          name === "@grafana/data$" ? path.join(replacement, "dist/esm/index.mjs") : replacement,
      })),
      // uwrap 0.1.2 declares only "module"; Vite's SSR resolver otherwise tries a missing main.
      { find: /^uwrap$/, replacement: path.resolve("node_modules/uwrap/dist/uWrap.mjs") },
      ...["zustand", "@tanstack/react-router"].map((name) => ({
        find: name,
        replacement: path.resolve("node_modules", name),
      })),
    ],
  },
  test: {
    environment: "node",
    // Shared web components must resolve React through the same aliases as the
    // browser bundle, rather than Node loading a second copy beside Base UI.
    server: { deps: { inline: [/@grafana\//, /^lodash/, /@base-ui\//] } },
    include: ["src/**/__tests__/*.test.ts"],
    maxWorkers: 1,
  },
});
