import { createElement, useMemo, useState } from "react";
import { useTranslation } from "react-i18next";
import {
  applyFieldOverrides,
  FieldType,
  type DataFrame,
  type PanelPlugin,
  type PanelProps,
} from "@grafana/data";
import { useTheme2 } from "@grafana/ui";
import { ChartLine, ChartNoAxesColumn, Info, Table2 } from "lucide-react";
import { EmptyState } from "@/components/empty-state";
import {
  StaticDataTable,
  type StaticDataTableColumn,
} from "@/components/data-table/static/static-data-table";
import { Button } from "@/components/ui/button";
import { Popover, PopoverContent, PopoverTitle, PopoverTrigger } from "@/components/ui/popover";
import { ToggleGroup, ToggleGroupItem } from "@/components/ui/toggle-group";
import { formatNumber } from "@/lib/format";
import { toIntlLocale } from "@/i18n/languages";
import type { RoutingComparison } from "../channel-key-report";

type Row = RoutingComparison["items"][number];

// Reuse the native dashboard axes, timezone, tooltip and legend. Local view
// overrides must not leak into the saved table when isolating a series.
function TargetHistory({
  groups,
  trend,
  options,
}: {
  groups: RoutingComparison[];
  trend?: PanelPlugin;
  options: PanelProps;
}) {
  const theme = useTheme2();
  const { t, i18n } = useTranslation();
  const locale = toIntlLocale(i18n.resolvedLanguage || i18n.language);
  const [fieldConfig, setFieldConfig] = useState<PanelProps["fieldConfig"]>({
    defaults: {
      custom: {
        drawStyle: "line",
        lineInterpolation: "stepAfter",
        lineWidth: 2,
        fillOpacity: 0,
        spanNulls: false,
      },
    },
    overrides: [],
  });
  const [plot, setPlot] = useState<PanelProps["options"]>({
    legend: { displayMode: "list", placement: "bottom", showLegend: true, calcs: [] },
    tooltip: { mode: "multi", sort: "desc" },
  });
  const series = useMemo(() => {
    const frames: DataFrame[] = [];
    const byAccount = new Intl.Collator(locale, { numeric: true });
    // Comparing ranks should not cause the legend to swap account colors.
    for (const group of groups) {
      for (const row of [...group.items].sort((a, b) => byAccount.compare(a.name, b.name))) {
        if (!row.history.length) continue;
        const name = groups.length > 1 ? group.channel + " · " + row.name : row.name;
        const palette = theme.visualization.palette;
        frames.push({
          name,
          length: row.history.length,
          fields: [
            {
              name: "Time",
              type: FieldType.time,
              config: {},
              values: row.history.map(([at]) => at),
            },
            {
              name,
              type: FieldType.number,
              config: {
                displayName: name,
                unit: "percent",
                min: 0,
                max: 100,
                decimals: 2,
                custom: { showPoints: row.history.length < 3 ? "always" : "auto", pointSize: 6 },
                color: { mode: "fixed", fixedColor: palette[frames.length % palette.length] },
              },
              values: row.history.map(([, v]) => v),
            },
          ],
        });
      }
    }
    return applyFieldOverrides({
      data: frames,
      theme,
      fieldConfig,
      fieldConfigRegistry: trend?.fieldConfigRegistry,
      timeZone: options.timeZone,
      replaceVariables: options.replaceVariables,
    });
  }, [groups, locale, theme, fieldConfig, trend, options.timeZone, options.replaceVariables]);
  if (!trend?.panel || !series.length)
    return <EmptyState title={t("No targets recorded in this range")} className="min-h-0 p-3" />;
  return createElement(trend.panel, {
    ...options,
    data: { ...options.data, series },
    fieldConfig,
    options: plot,
    onFieldConfigChange: setFieldConfig,
    onOptionsChange: setPlot,
  });
}

function AccountComparison({ group, narrow }: { group: RoutingComparison; narrow: boolean }) {
  const { t, i18n } = useTranslation();
  const locale = toIntlLocale(i18n.resolvedLanguage || i18n.language);
  const percent = (v: number | null) => (v === null ? "—" : formatNumber(v, locale) + "%");
  const columns: StaticDataTableColumn<Row>[] = [
    {
      id: "account",
      header: t("Key / account"),
      className: "routing-account-name",
      cell: (row) => row.name,
    },
  ];
  for (const id of ["target", "actual"] as const) {
    columns.push({
      id,
      header: id === "target" ? t("Current target") : t("Site share"),
      className: "routing-share-value routing-primary",
      cellClassName: "routing-share-value",
      cell: (row) => {
        const value = row[id];
        return (
          <div className="routing-amount" data-kind={id}>
            {value !== null && (
              <span className="routing-share-track" aria-hidden>
                <span style={{ width: value + "%" }} />
              </span>
            )}
            <span>{percent(value)}</span>
          </div>
        );
      },
    });
  }
  columns.push({
    id: "delta",
    header: t("Gap (pp)"),
    className: "routing-share-value",
    cellClassName: "routing-share-value",
    cell: ({ delta }) => {
      if (delta === null) return "—";
      const absolute = Math.abs(delta);
      if (absolute < 1e-9) return "0";
      const sign = delta > 0 ? "+" : "−";
      const text =
        absolute < 0.005
          ? (delta > 0 ? "<+" : ">−") + formatNumber(0.01, locale)
          : sign + formatNumber(absolute, locale);
      return <span data-direction={delta > 0 ? "over" : "under"}>{text}</span>;
    },
  });
  // The compact layout keeps the question this view answers visible:
  // how much traffic was assigned to this account compared with its target?
  if (!narrow) {
    columns.push(
      {
        id: "decrease",
        header: t("Balance drop share"),
        className: "routing-share-value",
        cellClassName: "routing-share-value",
        cell: (row) => percent(row.decrease),
      },
      {
        id: "external",
        header: t("Estimated external share"),
        className: "routing-share-value",
        cellClassName: "routing-share-value",
        cell: (row) => percent(row.external),
      },
    );
  }
  return (
    <StaticDataTable<Row>
      className="routing-comparison-table"
      tableProps={{ uniformCellText: false, "aria-label": t("Routing share comparison") }}
      data={group.items}
      columns={columns}
    />
  );
}

function ShareHelp({ groups, width }: { groups: RoutingComparison[]; width: number }) {
  const { t, i18n } = useTranslation();
  const locale = toIntlLocale(i18n.resolvedLanguage || i18n.language);
  const unconfirmed = groups.reduce((sum, group) => sum + group.unconfirmed, 0);
  return (
    <Popover>
      <PopoverTrigger
        render={
          <Button
            type="button"
            size="xs"
            variant="ghost"
            aria-label={t("How shares are calculated")}
            className="text-muted-foreground"
          />
        }
      >
        {unconfirmed > 0 &&
          width >= 480 &&
          t("Unconfirmed: {{requests}}", { requests: formatNumber(unconfirmed, locale) })}
        <Info aria-hidden />
      </PopoverTrigger>
      <PopoverContent align="end" className="w-[min(21rem,90vw)] gap-2 p-3 text-xs">
        <PopoverTitle>{t("How shares are calculated")}</PopoverTitle>
        <p>
          {t(
            "Gap is confirmed official cost share for the selected period minus the current target, in percentage points.",
          )}
        </p>
        <p>
          {t(
            "External share uses balance drops less confirmed gateway cost over matching intervals. Targets adjust gradually using 1h, 6h and 24h shares.",
          )}
        </p>
        {groups.map((group, index) => {
          if (!group.classification && !group.upperBound && !group.unconfirmed) return null;
          return (
            <div className="text-muted-foreground border-t pt-2" key={index}>
              {groups.length > 1 && <strong>{group.channel} · </strong>}
              {group.classification ||
                t("Unconfirmed: {{requests}}", {
                  requests: formatNumber(group.unconfirmed, locale),
                })}
              {group.upperBound && <div>{t("External usage is an upper bound")}</div>}
            </div>
          );
        })}
      </PopoverContent>
    </Popover>
  );
}

export function ChannelKeyComparisonPanel({
  groups,
  native,
  trend,
  options,
}: {
  groups: RoutingComparison[];
  native: NonNullable<PanelPlugin["panel"]>;
  trend?: PanelPlugin;
  options: PanelProps;
}) {
  const { t } = useTranslation();
  const [view, setView] = useState("comparison");
  const toolbarHeight = 28;
  const panel = { ...options, height: Math.max(1, options.height - toolbarHeight) };
  let content;
  if (view === "history") {
    content = <TargetHistory groups={groups} trend={trend} options={panel} />;
  } else if (view === "table") {
    content = createElement(native, panel);
  } else {
    content = (
      <div className="routing-comparison-body">
        {groups.map((group, index) => (
          <section key={index}>
            {groups.length > 1 && <h4>{group.channel}</h4>}
            <AccountComparison group={group} narrow={options.width < 570} />
          </section>
        ))}
      </div>
    );
  }
  return (
    <div className="routing-comparison" style={{ width: options.width, height: options.height }}>
      <div className="routing-comparison-toolbar" style={{ height: toolbarHeight }}>
        <ToggleGroup
          size="sm"
          value={[view]}
          onValueChange={([next]) => {
            if (next) setView(next);
          }}
          aria-label={t("Routing share comparison")}
        >
          <ToggleGroupItem value="comparison">
            <ChartNoAxesColumn aria-hidden />
            {t("Share comparison")}
          </ToggleGroupItem>
          <ToggleGroupItem value="history">
            <ChartLine aria-hidden />
            {t("Target history")}
          </ToggleGroupItem>
          <ToggleGroupItem value="table">
            <Table2 aria-hidden />
            {t("Details")}
          </ToggleGroupItem>
        </ToggleGroup>
        {groups.length === 1 && options.width > 580 && (
          <span className="routing-channel">{groups[0].channel}</span>
        )}
        <ShareHelp groups={groups} width={options.width} />
      </div>
      {content}
    </div>
  );
}
