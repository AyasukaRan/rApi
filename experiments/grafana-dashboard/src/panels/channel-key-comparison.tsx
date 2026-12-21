import { createElement, useState } from "react";
import { useTranslation } from "react-i18next";
import { type PanelPlugin, type PanelProps } from "@grafana/data";
import { ChartNoAxesColumn, Table2 } from "lucide-react";
import { StaticDataTable } from "@/components/data-table/static/static-data-table";
import { ToggleGroup, ToggleGroupItem } from "@/components/ui/toggle-group";
import { formatNumber } from "@/lib/format";
import { toIntlLocale } from "@/i18n/languages";
import type { RoutingComparison } from "../channel-key-report";

type Row = RoutingComparison["items"][number];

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
  options,
}: {
  groups: RoutingComparison[];
  native: NonNullable<PanelPlugin["panel"]>;
  options: PanelProps;
}) {
  const { t } = useTranslation();
  const [view, setView] = useState("comparison");
  const compact = options.width < 760;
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
            <b />
            {t("Confirmed official cost share")}
          </span>
        )}
        {unconfirmed > 0 && (
          <span className="routing-unconfirmed">
            {t("Unconfirmed: {{requests}}", { requests: unconfirmed })}
          </span>
        )}
      </div>
      {view === "table" ? (
        createElement(native, { ...options, height: Math.max(1, options.height - toolbarHeight) })
      ) : (
        <div className="routing-comparison-body">
          {groups.map((group, index) => (
            <section key={index}>
              {groups.length > 1 && <h4>{group.channel}</h4>}
              <AccountComparison group={group} compact={compact} />
            </section>
          ))}
          <p>
            {t(
              "Gap is confirmed official cost share for the selected period minus the current target, in percentage points.",
            )}
          </p>
        </div>
      )}
    </div>
  );
}
