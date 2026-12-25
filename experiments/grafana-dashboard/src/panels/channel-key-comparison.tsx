import { createElement, useState } from "react";
import { useTranslation } from "react-i18next";
import type { PanelPlugin, PanelProps } from "@grafana/data";
import { Toggle } from "@/components/ui/toggle";
import { ChartLine, ChartNoAxesColumn, ChartSpline, Info, Table2 } from "lucide-react";
import {
  StaticDataTable,
  type StaticDataTableColumn,
} from "@/components/data-table/static/static-data-table";
import { Button } from "@/components/ui/button";
import { Popover, PopoverContent, PopoverTitle, PopoverTrigger } from "@/components/ui/popover";
import { ToggleGroup, ToggleGroupItem } from "@/components/ui/toggle-group";
import { formatNumber } from "@/lib/format";
import { toIntlLocale } from "@/i18n/languages";
import { RoutingHistory } from "./routing-history";
import { formatShareGap, type RoutingComparison } from "../channel-key-report";

type Row = RoutingComparison["items"][number];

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
      if (Math.abs(delta) < 1e-9) return "0";
      return (
        <span data-direction={delta > 0 ? "over" : "under"}>{formatShareGap(delta, locale)}</span>
      );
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

function ShareHelp({
  groups,
  showCount,
  history,
}: {
  groups: RoutingComparison[];
  showCount: boolean;
  history: boolean;
}) {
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
          showCount &&
          t("Unconfirmed: {{requests}}", { requests: formatNumber(unconfirmed, locale) })}
        <Info aria-hidden />
      </PopoverTrigger>
      <PopoverContent align="end" className="w-[min(21rem,90vw)] gap-2 p-3 text-xs">
        <PopoverTitle>{t("How shares are calculated")}</PopoverTitle>
        {!history && (
          <>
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
          </>
        )}
        {history && (
          <>
            <p>
              {t(
                "Site share uses confirmed official cost in each interval. Gaps show no confirmed spend. The chart compares with the target at the cursor.",
              )}
            </p>
            <p>
              {t(
                "The rolling share combines confirmed spend in the current interval and up to two preceding intervals. Gaps restart the calculation.",
              )}
            </p>
          </>
        )}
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
  const [showSite, setShowSite] = useState(true);
  const [rolling, setRolling] = useState(false);
  const canCompare =
    view === "history" &&
    groups.some((group) => group.items.some((row) => row.actualHistory?.length));
  const toolbarHeight = 28;
  const canRoll =
    canCompare && showSite && groups.some((group) => (group.windowCosts?.length ?? 0) >= 3);
  const panel = { ...options, height: Math.max(1, options.height - toolbarHeight) };
  let content;
  if (view === "history") {
    content = (
      <RoutingHistory
        showSite={canCompare && showSite}
        rolling={canRoll && rolling}
        groups={groups}
        trend={trend}
        options={panel}
      />
    );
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
        {groups.length === 1 && options.width > (canCompare ? 900 : 580) && (
          <span className="routing-channel">{groups[0].channel}</span>
        )}
        {canCompare && (
          <div className="routing-fit-key">
            {showSite && (
              <span>
                <i aria-hidden />
                {t("Recorded target")}
              </span>
            )}
            <Toggle
              size="sm"
              aria-label={t("Site share")}
              pressed={showSite}
              onPressedChange={setShowSite}
            >
              <i aria-hidden />
              {t("Site share")}
            </Toggle>
            {canRoll && (
              <Toggle
                aria-label={t("Last 3 intervals")}
                title={t("Last 3 intervals")}
                size="sm"
                pressed={rolling}
                onPressedChange={setRolling}
              >
                <ChartSpline aria-hidden />
                <span>{t("Last 3 intervals")}</span>
              </Toggle>
            )}
          </div>
        )}
        <ShareHelp
          groups={groups}
          history={view === "history"}
          showCount={options.width >= (canCompare ? 900 : 480)}
        />
      </div>
      {content}
    </div>
  );
}
