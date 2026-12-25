import { useMemo, useState } from "react";
import { useTranslation } from "react-i18next";
import {
  applyFieldOverrides,
  colorManipulator,
  DashboardCursorSync,
  dateTimeFormat,
  FieldType,
  type DataFrame,
  type Field,
  type PanelPlugin,
  type PanelProps,
} from "@grafana/data";
import { LegendDisplayMode } from "@grafana/schema";
import {
  PanelContextProvider,
  usePanelContext,
  useTheme2,
  VizTooltipHeader,
  VizTooltipWrapper,
} from "@grafana/ui";
import {
  EventBusPlugin,
  KeyboardPlugin,
  TooltipHoverMode,
  TooltipPlugin2,
  XAxisInteractionAreaPlugin,
} from "@grafana/ui/internal";
import { TimeSeries } from "app/core/components/TimeSeries/TimeSeries";
import { EmptyState } from "@/components/empty-state";
import {
  StaticDataTable,
  type StaticDataTableColumn,
} from "@/components/data-table/static/static-data-table";
import { formatNumber } from "@/lib/format";
import { toIntlLocale } from "@/i18n/languages";
import { formatShareGap, type RoutingComparison } from "../channel-key-report";

type Share = [from: number, to: number, percent: number, since?: number];
type Account = {
  name: string;
  color: string;
  history: Array<[number, number]>;
  actualHistory?: Share[];
};

// Reconstruct the share of the combined spend, not an unweighted mean
// of percentages. Restart after a gap instead of pulling older traffic in.
function rollingSiteShares(history: Share[], costs: Map<number, number>): Share[] {
  return history.map(([start, end, raw], i) => {
    let from = start,
      confirmed = 0,
      total = 0;
    for (let j = i; j >= Math.max(0, i - 2); j--) {
      const [at, until, share] = history[j];
      const cost = costs.get(at);
      if (!cost || (j < i && until !== from)) break;
      from = at;
      confirmed += cost * share;
      total += cost;
    }
    return [start, end, total > 0 ? confirmed / total : raw, from];
  });
}
const legend = {
  displayMode: LegendDisplayMode.List,
  placement: "bottom" as const,
  showLegend: true,
  calcs: [],
};

// The chart's native tooltip lists each series separately. Keep a pair in one
// row and use the target effective at the cursor, never the current weight.
function RoutingReadout(props: {
  accounts: Account[];
  at: number;
  zone: string;
  pinned: boolean;
  showSite: boolean;
}) {
  const { t, i18n } = useTranslation();
  const locale = toIntlLocale(i18n.resolvedLanguage || i18n.language);
  const fmt = (v?: number) => (v == null ? "—" : formatNumber(v, locale) + "%");
  const rows = props.accounts.flatMap((account) => {
    const target = account.history.findLast(([at]) => at <= props.at)?.[1];
    const period = account.actualHistory?.find(
      ([start, end]) => start <= props.at && props.at < end,
    );
    const actual = period?.[2];
    if (target == null && actual == null) return [];
    return [{ name: account.name, color: account.color, target, actual, period }];
  });
  if (!rows.length) return null;
  const stamp = (at: number, format: string) =>
    dateTimeFormat(at, { timeZone: props.zone, format });
  const measured = rows.find((r) => r.period)?.period;
  const onePeriod =
    measured &&
    rows.every(
      (r) =>
        !r.period ||
        ((r.period[3] ?? r.period[0]) === (measured[3] ?? measured[0]) &&
          r.period[1] === measured[1]),
    );
  const span = onePeriod
    ? stamp(measured[3] ?? measured[0], "HH:mm:ss") + "–" + stamp(measured[1], "HH:mm:ss")
    : "";
  const columns: StaticDataTableColumn<(typeof rows)[number]>[] = [
    {
      id: "key",
      header: t("Key / account"),
      cell: (row) => (
        <span>
          <i aria-hidden style={{ backgroundColor: row.color }} />
          {row.name}
        </span>
      ),
    },
    { id: "site", header: t("Site share"), cell: (row) => fmt(row.actual) },
    { id: "target", header: t("Recorded target"), cell: (row) => fmt(row.target) },
    {
      id: "gap",
      header: t("Gap (pp)"),
      cell: (row) =>
        row.actual == null || row.target == null
          ? "—"
          : formatShareGap(row.actual - row.target, locale),
    },
  ];
  return (
    <VizTooltipWrapper className="routing-fit-tooltip">
      <VizTooltipHeader
        item={{ label: stamp(props.at, "MM-DD HH:mm:ss"), value: span }}
        isPinned={props.pinned}
      />
      <StaticDataTable
        data={rows}
        tableProps={{ uniformCellText: false }}
        columns={
          props.showSite ? columns : columns.filter((c) => c.id === "key" || c.id === "target")
        }
      />
    </VizTooltipWrapper>
  );
}

// Insert explicit gaps only between measured intervals. Synchronize the
// two step lines without drawing a target before its first observation.
function accountFrame(
  account: Account,
  hidden: boolean,
  targetLabel: string,
  showSite: boolean,
): DataFrame {
  const actual = account.actualHistory ?? [];
  const targets = account.history;
  const times = new Set(targets.map(([at]) => at));
  for (const [i, [from, to]] of actual.entries()) {
    times.add(from);
    if (actual[i + 1]?.[0] !== to) {
      times.add(to - 1);
      times.add(to);
    }
  }
  const stamps = [...times].sort((a, b) => a - b);
  const fields: Field[] = [{ name: "Time", type: FieldType.time, config: {}, values: stamps }];
  const addLine = (values: Array<number | null>, dashed: boolean) => {
    const paired = dashed && actual.length > 0;
    const name = paired ? account.name + " · " + targetLabel : account.name;
    fields.push({
      name,
      type: FieldType.number,
      values,
      config: {
        displayName: name,
        unit: "percent",
        min: 0,
        max: 100,
        decimals: 2,
        color: { mode: "fixed", fixedColor: account.color },
        custom: {
          drawStyle: "line",
          lineInterpolation: "stepAfter",
          lineWidth: dashed ? 1.5 : 2,
          ...(dashed ? { lineColor: colorManipulator.alpha(account.color, 0.72) } : {}),
          fillOpacity: 0,
          spanNulls: false,
          lineStyle: dashed ? { fill: "dash", dash: [5, 4] } : { fill: "solid" },
          showPoints: stamps.length === 1 ? "always" : "never",
          pointSize: 5,
          hideFrom: { legend: paired, viz: hidden, tooltip: false },
        },
      },
    });
  };
  if (actual.length) {
    let i = 0;
    addLine(
      stamps.map((at) => {
        while (i < actual.length && at >= actual[i][1]) i++;
        return i < actual.length && at >= actual[i][0] ? actual[i][2] : null;
      }),
      false,
    );
  }
  if (targets.length) {
    let i = -1;
    addLine(
      stamps.map((at) => {
        while (i + 1 < targets.length && targets[i + 1][0] <= at) i++;
        return targets[i]?.[1] ?? null;
      }),
      showSite,
    );
  }
  return { name: account.name, length: stamps.length, fields };
}

export function RoutingHistory(props: {
  groups: RoutingComparison[];
  trend?: PanelPlugin;
  options: PanelProps;
  showSite: boolean;
  rolling: boolean;
}) {
  const theme = useTheme2();
  const context = usePanelContext();
  const { t, i18n } = useTranslation();
  const locale = toIntlLocale(i18n.resolvedLanguage || i18n.language);
  const [selection, setSelection] = useState<string[]>([]);
  const [colors, setColors] = useState<Record<string, string>>({});
  const options = props.options;
  const accounts = useMemo(() => {
    const byAccount = new Intl.Collator(locale, { numeric: true });
    const list: Account[] = [];
    for (const group of props.groups) {
      const costs = props.rolling ? new Map(group.windowCosts) : undefined;
      for (const row of [...group.items].sort((a, b) => byAccount.compare(a.name, b.name))) {
        let actualHistory: Share[] | undefined = props.showSite ? row.actualHistory : undefined;
        if (costs && actualHistory) actualHistory = rollingSiteShares(actualHistory, costs);
        if (!row.history.length && !actualHistory?.length) continue;
        const name = props.groups.length > 1 ? group.channel + " · " + row.name : row.name;
        const palette = theme.visualization.palette;
        const color =
          colors[name] ?? theme.visualization.getColorByName(palette[list.length % palette.length]);
        list.push({ ...row, name, color, actualHistory });
      }
    }
    return list;
  }, [props.groups, props.showSite, props.rolling, theme, locale, colors]);
  const visible = useMemo(() => {
    const selected = accounts.filter((row) => selection.includes(row.name));
    return selected.length ? selected : accounts;
  }, [accounts, selection]);
  const frames = useMemo(
    () =>
      applyFieldOverrides({
        data: accounts.map((row) =>
          accountFrame(row, !visible.includes(row), t("Recorded target"), props.showSite),
        ),
        theme,
        fieldConfig: { defaults: {}, overrides: [] },
        fieldConfigRegistry: props.trend?.fieldConfigRegistry,
        timeZone: options.timeZone,
        replaceVariables: options.replaceVariables,
      }),
    [
      accounts,
      visible,
      theme,
      t,
      props.showSite,
      props.trend,
      options.timeZone,
      options.replaceVariables,
    ],
  );
  if (!frames.length)
    return <EmptyState title={t("No targets recorded in this range")} className="min-h-0 p-3" />;
  const sync = context.sync?.() ?? DashboardCursorSync.Off;
  // Keep visibility and colour changes local to this chart. A single legend
  // entry controls both lines and never writes overrides to the saved table.
  return (
    <PanelContextProvider
      value={{
        ...context,
        onSeriesColorChange: (name, color) =>
          setColors((previous) => ({ ...previous, [name]: color })),
        onToggleSeriesVisibility: (label, mode) => {
          if (typeof label !== "string") {
            setSelection(label ?? []);
            return;
          }
          if (mode === "append") {
            const current = visible.map((row) => row.name);
            setSelection(
              current.includes(label)
                ? current.filter((name) => name !== label)
                : [...current, label],
            );
            return;
          }
          setSelection(selection.length === 1 && selection[0] === label ? [] : [label]);
        },
      }}
    >
      <TimeSeries
        frames={frames}
        width={options.width}
        height={options.height}
        timeRange={options.timeRange}
        timeZone={options.timeZone}
        legend={legend}
        cursorSync={sync}
        replaceVariables={options.replaceVariables}
      >
        {(config, frame) => (
          <>
            <KeyboardPlugin config={config} />
            {sync !== DashboardCursorSync.Off && (
              <EventBusPlugin config={config} eventBus={context.eventBus} frame={frame} />
            )}
            <XAxisInteractionAreaPlugin config={config} queryZoom={options.onChangeTimeRange} />
            <TooltipPlugin2
              config={config}
              hoverMode={TooltipHoverMode.xAll}
              queryZoom={options.onChangeTimeRange}
              clientZoom
              syncMode={sync}
              syncScope={context.eventsScope}
              render={(_, indices, __, pinned) => {
                const index = indices[0];
                if (index == null) return null;
                return (
                  <RoutingReadout
                    accounts={visible}
                    showSite={props.showSite}
                    at={frame.fields[0].values[index]}
                    zone={options.timeZone}
                    pinned={pinned}
                  />
                );
              }}
            />
          </>
        )}
      </TimeSeries>
    </PanelContextProvider>
  );
}
