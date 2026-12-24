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
import { ChartLine, ChartNoAxesColumn, Table2 } from "lucide-react";
import { EmptyState } from "@/components/empty-state";
import { StaticDataTable } from "@/components/data-table/static/static-data-table";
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

function AccountComparison({ group, compact }: { group: RoutingComparison; compact: boolean }) {
  const { t, i18n } = useTranslation();
  const locale = toIntlLocale(i18n.resolvedLanguage || i18n.language);
  const maxGap = Math.max(0, ...group.items.map((item) => Math.abs(item.delta ?? 0)));
  // The signed scale is shared by every account in the channel. A minimum
  // range keeps hundredths of a percentage point from looking like large shifts.
  const span = Math.max(0.5, Math.ceil(maxGap * 2) / 2);
  const percent = (v: number | null) => (v === null ? "—" : formatNumber(v, locale) + "%");
  const deviation = (v: number | null) => {
    if (v === null) return "—";
    if (Math.abs(v) < 1e-9) return "0";
    if (Math.abs(v) < 0.005) return (v < 0 ? ">−" : "<+") + formatNumber(0.01, locale);
    return (v > 0 ? "+" : "−") + formatNumber(Math.abs(v), locale);
  };
  return (
    <StaticDataTable<Row>
      className="routing-comparison-table"
      tableProps={{ uniformCellText: false, "aria-label": t("Routing share comparison") }}
      data={group.items}
      columns={[
        {
          id: "account",
          header: t("Key / account"),
          className: "routing-account-name",
          cellClassName: "routing-account-name",
          cell: (row) => {
            const keys = row.name.split(",");
            return keys.length === 1
              ? row.name
              : keys.map((n, i) => (
                  <span className="routing-member" key={i}>
                    {n}
                    {i < keys.length - 1 ? "," : ""}
                    <wbr />
                  </span>
                ));
          },
        },
        ...(!compact
          ? [
              {
                id: "share",
                header: (
                  <div
                    className="routing-gap-scale"
                    aria-label={t("Confirmed official cost share")}
                  >
                    <span>0%</span>
                    <span>50%</span>
                    <span>100%</span>
                  </div>
                ),
                cell: (row: Row) => (
                  <div className="routing-share-track" aria-hidden>
                    {row.actual !== null && <span style={{ width: row.actual + "%" }} />}
                    {row.external !== null && (
                      <b className="routing-external-mark" style={{ left: row.external + "%" }} />
                    )}
                    {row.target !== null && <i style={{ left: row.target + "%" }} />}
                  </div>
                ),
              },
            ]
          : []),
        {
          id: "target",
          header: t("Current target"),
          className: "routing-share-value",
          cellClassName: "routing-share-value",
          cell: (row) => percent(row.target),
        },
        {
          id: "external",
          header: t("Estimated external share"),
          className: "routing-share-value",
          cellClassName: "routing-share-value routing-external",
          cell: (row) => percent(row.external),
        },
        {
          id: "actual",
          header: t("Confirmed share"),
          className: "routing-share-value",
          cellClassName: "routing-share-value",
          cell: (row) => <strong>{percent(row.actual)}</strong>,
        },
        {
          id: "gap",
          header: (
            <div className="routing-gap-scale">
              <span>−{formatNumber(span, locale)}</span>
              <span>0</span>
              <span>+{formatNumber(span, locale)}</span>
            </div>
          ),
          className: "routing-gap-chart",
          cellClassName: "routing-gap-chart",
          cell: (row) => {
            const width = (Math.abs(row.delta ?? 0) * 50) / span;
            return (
              <div className="routing-gap-track" aria-hidden>
                {width > 0 && (
                  <span
                    data-direction={(row.delta ?? 0) > 0 ? "over" : "under"}
                    style={{ width: width + "%" }}
                  />
                )}
              </div>
            );
          },
        },
        {
          id: "delta",
          header: t("Gap (pp)"),
          className: "routing-share-value",
          cellClassName: "routing-share-value",
          cell: (row) => (
            <span
              data-direction={
                row.delta == null || Math.abs(row.delta) < 1e-9
                  ? undefined
                  : row.delta > 0
                    ? "over"
                    : "under"
              }
            >
              {deviation(row.delta)}
            </span>
          ),
        },
      ]}
    />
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
  const compact = options.width < 850;
  const unconfirmed = groups.reduce((sum, group) => sum + group.unconfirmed, 0);
  const toolbarHeight = 36;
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
        {groups.length === 1 && options.width > 480 && (
          <span className="routing-channel">{groups[0].channel}</span>
        )}
        {view === "comparison" && !compact && (
          <span className="routing-share-legend">
            <i />
            {t("Current target")}
            <span className="routing-external-mark" />
            {t("Estimated external share")}
            <b />
            {t("Confirmed official cost share")}
          </span>
        )}
        {unconfirmed > 0 && options.width > 500 && (
          <span className="routing-unconfirmed">
            {t("Unconfirmed: {{requests}}", { requests: unconfirmed })}
          </span>
        )}
      </div>
      {view === "history" ? (
        <TargetHistory
          groups={groups}
          trend={trend}
          options={{ ...options, height: Math.max(1, options.height - toolbarHeight) }}
        />
      ) : view === "table" ? (
        createElement(native, { ...options, height: Math.max(1, options.height - toolbarHeight) })
      ) : (
        <div className="routing-comparison-body">
          {groups.map((group, index) => (
            <section key={index}>
              {groups.length > 1 && <h4>{group.channel}</h4>}
              <AccountComparison group={group} compact={compact} />
              {group.classification && (
                <p>
                  {group.classification}
                  {group.upperBound && " · " + t("External usage is an upper bound")}
                </p>
              )}
              {!group.classification && group.upperBound && (
                <p>{t("External usage is an upper bound")}</p>
              )}
            </section>
          ))}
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
        </div>
      )}
    </div>
  );
}
