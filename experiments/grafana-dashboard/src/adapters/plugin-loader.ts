import { PluginType, type PanelPlugin, type PanelPluginMeta, type PanelProps } from "@grafana/data";
import { config, setPluginImportUtils } from "@grafana/runtime";
import i18n from "@/i18n/config";
import { createElement } from "react";
import { PanelDataState } from "./panel-notices";
import { ChannelKeyComparisonPanel } from "../panels/channel-key-comparison";

import timeseriesMetadata from "../../vendor/grafana/public/app/plugins/panel/timeseries/plugin.json";
import statMetadata from "../../vendor/grafana/public/app/plugins/panel/stat/plugin.json";
import tableMetadata from "../../vendor/grafana/public/app/plugins/panel/table/plugin.json";
import upstream from "../../upstream/manifest.json";

export type NativePanelId = "timeseries" | "stat" | "table" | "sankey";

const metadataSources = {
  timeseries: timeseriesMetadata,
  stat: statMetadata,
  table: tableMetadata,
  sankey: {
    ...tableMetadata,
    id: "sankey",
    name: "Flow",
    info: { ...tableMetadata.info, description: "Flow" },
  },
};
const logos = {
  sankey: new URL("../panels/sankey.svg", import.meta.url).href,
  timeseries: new URL(
    "../../vendor/grafana/public/app/plugins/panel/timeseries/img/icn-timeseries-panel.svg",
    import.meta.url,
  ).href,
  stat: new URL(
    "../../vendor/grafana/public/app/plugins/panel/stat/img/icn-singlestat-panel.svg",
    import.meta.url,
  ).href,
  table: new URL(
    "../../vendor/grafana/public/app/plugins/panel/table/img/icn-table-panel.svg",
    import.meta.url,
  ).href,
};
const loaders = {
  sankey: () => import("../panels/sankey"),
  timeseries: () => import("app/plugins/panel/timeseries/module"),
  stat: () => import("app/plugins/panel/stat/module"),
  table: () => import("app/plugins/panel/table/module"),
};
const cache = new Map<string, PanelPlugin>();
const pending = new Map<string, Promise<PanelPlugin>>();
let initialized = false;

export const nativePanelMetadata: Record<string, PanelPluginMeta> = Object.fromEntries(
  Object.entries(metadataSources).map(([id, source], sort) => [
    id,
    {
      ...source,
      type: PluginType.panel,
      module: `app/plugins/panel/${id}/module`,
      baseUrl: "",
      hideFromList: false,
      sort,
      info: {
        ...source.info,
        version: upstream.ref.replace(/^v/, ""),
        updated: "",
        screenshots: [],
        logos: { small: logos[id as NativePanelId], large: logos[id as NativePanelId] },
      },
    },
  ]),
);

export function loadNativePanelPlugin(id: string): Promise<PanelPlugin> {
  if (!Object.hasOwn(loaders, id))
    return Promise.reject(new RangeError(`Unsupported native panel plugin: ${id}`));
  const loaded = cache.get(id);
  if (loaded) return Promise.resolve(loaded);
  const loading = pending.get(id);
  if (loading) return loading;
  const result = loaders[id as NativePanelId]()
    .then(({ plugin }) => {
      plugin.meta = nativePanelMetadata[id];
      const NativePanel: PanelPlugin["panel"] = plugin.panel;
      if (NativePanel && id !== "sankey")
        plugin.panel = (props: PanelProps) => {
          const frame = props.data.series[0];
          const groups =
            id === "table" && props.data.series.length === 1 && frame.name === "channel_key_usage"
              ? frame.meta?.custom?.routingComparison
              : undefined;
          return createElement(PanelDataState, {
            data: props.data,
            children:
              Array.isArray(groups) && groups.length
                ? createElement(ChannelKeyComparisonPanel, {
                    groups,
                    native: NativePanel,
                    trend: cache.get("timeseries"),
                    options: props,
                  })
                : createElement(NativePanel, props),
          });
        };
      cache.set(id, plugin);
      return plugin;
    })
    .finally(() => pending.delete(id));
  pending.set(id, result);
  return result;
}

// Native preset previews use the core importer names; share the same approved modules and cache.
export const importPanelPlugin = loadNativePanelPlugin;
export function syncGetPanelPlugin(id: string): PanelPlugin | undefined {
  return cache.get(id);
}

/** Call after host config/feature flags are initialized, before mounting any Scene. */
export async function initializeNativePanelPlugins(): Promise<void> {
  nativePanelMetadata.timeseries.name = i18n.t("Trend");
  nativePanelMetadata.stat.name = i18n.t("Number");
  nativePanelMetadata.table.name = i18n.t("Table view");
  nativePanelMetadata.sankey.name = i18n.t("Flow");
  nativePanelMetadata.sankey.info.description = i18n.t("Flow");
  if (!initialized) {
    // Grafana's plugin metadata service seeds its normal non-MT path from boot config.
    config.panels = nativePanelMetadata;
    setPluginImportUtils({
      importPanelPlugin: loadNativePanelPlugin,
      getPanelPluginFromCache: (id) => cache.get(id),
    });
    initialized = true;
  }
  await Promise.all(Object.keys(loaders).map(loadNativePanelPlugin));
}

/** Refresh native editor metadata in place; active panels and unsaved configurations keep their identity. */
export async function refreshNativePanelPluginTranslations(): Promise<void> {
  await initializeNativePanelPlugins();
  await Promise.all(
    (Object.keys(loaders) as NativePanelId[]).map(async (id) => {
      const current = await loadNativePanelPlugin(id);
      const { createPlugin } = await loaders[id]();
      const translated = createPlugin();
      translated.meta = current.meta;
      const registry = current.fieldConfigRegistry;
      for (const item of translated.fieldConfigRegistry.list()) {
        Object.assign(registry.get(item.id), item);
      }
    }),
  );
}
