import {
  FieldType,
  MappingType,
  type DataFrame,
  type Field,
  type FieldConfig,
} from "@grafana/data";
import i18n from "i18next";
import { formatNumber } from "@/lib/format";
import { toIntlLocale } from "@/i18n/languages";
import type { MetricCoverage, MetricSeries } from "./metrics";

export interface KeySummaryRow extends Amount {
  channel: string;
  key: string;
  labels: Record<string, string>;
}

export interface KeySummary {
  rows: KeySummaryRow[];
  hasUnconfirmedAmount: boolean;
}

// Keep the actual numbers sortable, including tiny costs and real zeroes.
export const tableAmountFormat: FieldConfig = {
  decimals: 2,
  mappings: [
    {
      type: MappingType.RangeToText,
      options: { from: Number.MIN_VALUE, to: 0.01 - Number.EPSILON, result: { text: "<¥0.01" } },
    },
    {
      type: MappingType.RangeToText,
      options: { from: -0.01 + Number.EPSILON, to: -Number.MIN_VALUE, result: { text: ">−¥0.01" } },
    },
  ],
};

interface Amount {
  windowCosts?: MetricSeries["window_costs"];
  usage: number | null;
  share: number | null;
  note: string;
  unconfirmed?: number;
  estimated?: number;
  free?: number;
  history?: Array<[number, number]>;
  actualHistory?: MetricSeries["actual_history"];
  external?: number;
  upperBound?: boolean;
}

interface ReportRow {
  name: string;
  channel: string;
  labels: Record<string, string>;
  sharedAccount?: string;
  targetWeight?: number;
  tokens?: Amount;
  cost?: Amount;
  balance?: Amount;
  external?: Amount;
}

export interface RoutingComparison {
  channel: string;
  windowCosts?: MetricSeries["window_costs"];
  unconfirmed: number;
  upperBound: boolean;
  classification: string;
  items: Array<{
    name: string;
    target: number | null;
    actual: number | null;
    decrease: number | null;
    external: number | null;
    history: Array<[number, number]>;
    actualHistory?: MetricSeries["actual_history"];
    delta: number | null;
  }>;
}

interface ChannelRows {
  total: ReportRow;
  keys: Map<string, ReportRow>;
  accounts: KeySummaryRow[];
}

export function formatShareGap(delta: number, locale?: string) {
  const absolute = Math.abs(delta);
  if (absolute < 1e-9) return "0";
  if (absolute < 0.005) return (delta > 0 ? "<+" : ">−") + formatNumber(0.01, locale);
  return (delta > 0 ? "+" : "−") + formatNumber(absolute, locale);
}

export function unconfirmedCostNote(value: number | null, count: number): string {
  return i18n.t(
    value === null
      ? "Unconfirmed usage records: {{count}}"
      : "Confirmed amount; unconfirmed records: {{count}}",
    { count },
  );
}

function costClassification(cost?: Amount) {
  if (!cost?.estimated && !cost?.free) return "";
  const locale = toIntlLocale(i18n.resolvedLanguage || i18n.language);
  return i18n.t("Estimated {{estimated}} · Unknown {{unknown}} · No charge {{free}}", {
    estimated: formatNumber(cost.estimated ?? 0, locale),
    unknown: formatNumber(Math.max(0, (cost.unconfirmed ?? 0) - (cost.estimated ?? 0)), locale),
    free: formatNumber(cost.free ?? 0, locale),
  });
}

function accountAmount(members: Array<Amount | undefined>, total?: Amount): Amount | undefined {
  if (!members.length || members.every((item) => !item)) return undefined;
  if (members.length === 1) return members[0];
  let count = 0;
  let estimated = 0,
    free = 0,
    external: number | undefined = 0;
  const history = new Map<number, { count: number; share: number }>();
  const actual = new Map<number, { to: number; share: number }>();
  let sum: number | null = null;
  for (const member of members) {
    if (!member || (member.usage === null && !member.unconfirmed)) {
      return { usage: null, share: null, note: member?.note || i18n.t("Data is incomplete.") };
    }
    count += member.unconfirmed ?? 0;
    estimated += member.estimated ?? 0;
    free += member.free ?? 0;
    external =
      external === undefined || member.external === undefined
        ? undefined
        : external + member.external;
    for (const [at, share] of member.history ?? []) {
      const row = history.get(at) ?? { count: 0, share: 0 };
      row.count++;
      row.share += share;
      history.set(at, row);
    }
    // Confirmed contributions share a channel denominator. An unconfirmed
    // member contributes nothing, just as in the period's partial subtotal.
    for (const [from, to, part] of member.actualHistory ?? []) {
      const row = actual.get(from) ?? { to, share: 0 };
      row.share = row.to === to ? row.share + part : NaN;
      actual.set(from, row);
    }
    if (member.usage !== null) sum = (sum ?? 0) + member.usage;
  }
  const share = sum !== null && total?.usage && total.usage > 0 ? (sum / total.usage) * 100 : null;
  return {
    usage: sum,
    share,
    unconfirmed: count,
    estimated,
    free,
    external,
    note: "",
    upperBound: members.some((m) => m?.upperBound),
    // No partial account targets when a historical member is missing.
    history: [...history]
      .filter(([, v]) => v.count === members.length)
      .sort(([a], [b]) => a - b)
      .map(([ts, v]) => [ts, v.share]),
    actualHistory: [...actual]
      .filter(([, v]) => Number.isFinite(v.share))
      .sort(([a], [b]) => a - b)
      .map(([from, v]) => [from, v.to, Math.min(100, v.share)]),
  };
}

interface BalanceGroup {
  ids: Set<string>;
  balances: KeySummaryRow[];
}

// Only collapse runs of three or more. A pair such as #1,3 must never imply #2.
function accountKeyLabel(numbers: string[]): string {
  const sorted = numbers.map(Number).sort((a, b) => a - b);
  const runs: string[] = [];
  for (let first = 0; first < sorted.length; first++) {
    let last = first;
    while (last + 1 < sorted.length && sorted[last + 1] === sorted[last] + 1) last++;
    if (last - first < 2) {
      runs.push(String(sorted[first]));
    } else {
      runs.push(`${sorted[first]}–${sorted[last]}`);
      first = last;
    }
  }
  return "Key #" + runs.join(",");
}

// A temporarily missing reading can split one account across several sets
// of observations. Connect sets only by the server's stable key identities.
// The server has already counted each change once in its collection interval.
function rowsForChannel({ total, keys, accounts }: ChannelRows): ReportRow[] {
  const rows: ReportRow[] = [];
  const assigned = new Map<string, BalanceGroup>();
  for (const balance of accounts) {
    const ids = balance.labels.account_keys?.split(",") ?? [];
    if (ids.length === 0 || ids.some((id) => !keys.has(id))) {
      rows.push({ name: balance.key, channel: balance.channel, labels: balance.labels, balance });
      continue;
    }
    const group: BalanceGroup = { ids: new Set(ids), balances: [balance] };
    const overlaps = new Set(ids.map((id) => assigned.get(id)));
    for (const other of overlaps) {
      if (!other) continue;
      for (const id of other.ids) group.ids.add(id);
      group.balances.push(...other.balances);
    }
    for (const id of group.ids) assigned.set(id, group);
  }
  // Short ranges may have no pair of balance readings. The latest report
  // provides membership only. Never override an observed group or carry
  // yesterday's amounts into this range.
  const daily = new Map<string, Set<string>>();
  for (const [id, row] of keys) {
    const hint = row.sharedAccount;
    if (!hint) continue;
    const members = daily.get(hint) ?? new Set<string>();
    members.add(id);
    daily.set(hint, members);
  }
  for (const ids of daily.values()) {
    if (ids.size < 2 || [...ids].some((id) => assigned.has(id))) continue;
    const group: BalanceGroup = { ids, balances: [] };
    for (const id of ids) assigned.set(id, group);
  }
  for (const group of new Set(assigned.values())) {
    const members = Array.from(group.ids, (id) => keys.get(id)!);
    const numbers = members.map((row) => row.name.match(/^Key #([0-9]+)$/)?.[1]);
    const labels = {
      channel_id: total.labels.channel_id,
      account_keys: [...group.ids].sort().join(","),
    };
    const name = numbers.every((n) => n !== undefined)
      ? accountKeyLabel(numbers)
      : (group.balances[0]?.key ?? i18n.t("Unknown key"));
    rows.push({
      channel: total.channel,
      name,
      labels,
      targetWeight: members.every((member) => member.targetWeight !== undefined)
        ? members.reduce((sum, member) => sum + member.targetWeight!, 0)
        : undefined,
      tokens: accountAmount(
        members.map((member) => member.tokens),
        total.tokens,
      ),
      cost: accountAmount(
        members.map((member) => member.cost),
        total.cost,
      ),
      balance: accountAmount(group.balances, total.balance),
    });
  }
  for (const [id, row] of keys) if (!assigned.has(id)) rows.push(row);
  // The server already aligned gateway spend to valid sample intervals.
  // Never subtract full-period cost or normalize a subset to 100%.
  if (rows.length && rows.every((r) => r.balance?.external !== undefined)) {
    const sum = rows.reduce((v, r) => v + r.balance!.external!, 0);
    const bounded = rows.some((r) => r.balance?.upperBound);
    total.external = { usage: sum, share: sum > 0 ? 100 : null, note: "", upperBound: bounded };
    for (const row of rows) {
      const usage = row.balance!.external!;
      row.external = {
        usage,
        share: sum > 0 ? (100 * usage) / sum : null,
        note: "",
        upperBound: row.balance?.upperBound,
      };
    }
  }
  rows.sort((a, b) => (b.tokens?.usage ?? -1) - (a.tokens?.usage ?? -1));
  return [total, ...rows];
}

export function channelKeyReportFrame(
  refId: string,
  summaries: { tokens?: KeySummary; cost?: KeySummary; balance?: KeySummary },
  coverage: MetricCoverage[],
  notices: NonNullable<DataFrame["meta"]>["notices"],
): DataFrame | undefined {
  const channels = new Map<string, ChannelRows>();
  for (const kind of ["tokens", "cost", "balance"] as const) {
    for (const row of summaries[kind]?.rows ?? []) {
      const { channel_id: id, key_identity: keyId } = row.labels;
      let channel = channels.get(id);
      if (!channel) {
        channel = {
          total: { name: i18n.t("Total"), channel: row.channel, labels: { channel_id: id } },
          keys: new Map(),
          accounts: [],
        };
        channels.set(id, channel);
      }
      if (!row.labels.key && !row.labels.account) {
        channel.total[kind] = row;
      } else if (kind === "balance") {
        channel.accounts.push(row);
      } else {
        // Never match masked previews or key numbers after key rotation.
        const identity = keyId || `unmatched-${kind}-${channel.keys.size}`;
        const key: ReportRow = channel.keys.get(identity) ?? {
          name: row.key.match(/^Key #[0-9]+\b/)?.[0] ?? i18n.t("Unknown key"),
          channel: row.channel,
          labels: { channel_id: id, key_identity: identity },
        };
        if (keyId && row.labels.shared_account) key.sharedAccount = row.labels.shared_account;
        if (
          kind === "cost" &&
          keyId &&
          /^(?:0|[1-9]\d{0,2}|1000)$/.test(row.labels.target_weight ?? "")
        ) {
          key.targetWeight = Number(row.labels.target_weight);
        }
        key[kind] = row;
        channel.keys.set(identity, key);
      }
    }
  }
  if (!channels.size) return undefined;
  const routingComparison: RoutingComparison[] = [];
  const rows = [...channels.entries()]
    .sort(([a], [b]) => Number(a) - Number(b))
    .flatMap(([, channel]) => {
      const grouped = rowsForChannel(channel);
      // An old account may have no current weight. Its confirmed spend
      // remains part of the channel denominator, never an implicit zero.
      const weight = [...channel.keys.values()].reduce(
        (sum, key) => sum + (key.targetWeight ?? 0),
        0,
      );
      if (weight > 0) {
        const items = grouped
          .slice(1)
          .filter((row) => row.cost || row.targetWeight !== undefined)
          .map((row) => {
            const target = row.targetWeight == null ? null : (row.targetWeight / weight) * 100;
            const actual = row.cost?.share ?? null;
            return {
              name: row.name,
              target,
              actual,
              decrease: row.balance?.share ?? null,
              history: row.cost?.history ?? [],
              actualHistory: row.cost?.actualHistory ?? [],
              external: row.external?.share ?? null,
              delta: actual !== null && target !== null ? actual - target : null,
            };
          })
          .sort((a, b) => (b.target ?? -1) - (a.target ?? -1));
        routingComparison.push({
          channel: channel.total.channel,
          windowCosts: channel.total.cost?.windowCosts,
          unconfirmed: channel.total.cost?.unconfirmed ?? 0,
          upperBound: channel.total.external?.upperBound ?? false,
          classification: costClassification(channel.total.cost),
          items,
        });
      }
      return grouped;
    });
  const fields: Field[] = [];
  if (channels.size > 1) {
    fields.push({
      name: "Channel",
      type: FieldType.string,
      config: { displayNameFromDS: i18n.t("Channel"), custom: { minWidth: 110 } },
      values: rows.map((r) => r.channel),
    });
  }
  const keyField: Field = {
    name: "Key",
    type: FieldType.string,
    config: {
      displayNameFromDS: i18n.t("Key / account"),
      custom: { minWidth: 118, wrapText: false },
    },
    values: rows.map((r, index) =>
      channels.size === 1 && index === 0 ? `${r.channel} · ${r.name}` : r.name,
    ),
  };
  fields.push(keyField);
  const partial = summaries.cost?.hasUnconfirmedAmount;
  const columns = [
    ["tokens", "Tokens", i18n.t("Tokens"), "Token share", i18n.t("Token share"), "blue"],
    [
      "cost",
      "Official cost",
      partial ? i18n.t("Confirmed site cost") : i18n.t("Official cost"),
      "Cost share",
      partial ? i18n.t("Site share") : i18n.t("Cost share"),
      "green",
    ],
    [
      "balance",
      "Balance decrease",
      i18n.t("Balance decrease"),
      "Balance share",
      i18n.t("Decrease share"),
      "purple",
    ],
    [
      "external",
      "Estimated external usage",
      i18n.t("Estimated external usage"),
      "Estimated external share",
      i18n.t("Estimated external share"),
      "orange",
    ],
  ] as const;
  for (const [kind, name, displayNameFromDS, share, shareLabel, color] of columns) {
    const tokens = kind === "tokens";
    if (kind === "external" && !rows.some((r) => r.external)) continue;
    const width = { tokens: 82, cost: 123, balance: 131, external: 123 }[kind];
    fields.push(
      {
        name,
        type: FieldType.number,
        config: {
          displayNameFromDS,
          unit: tokens ? "sishort" : "currency:financial:¥",
          ...(tokens ? {} : tableAmountFormat),
          noValue: "—",
          custom: { width },
        },
        values: rows.map((row) => row[kind]?.usage ?? null),
      },
      {
        name: share,
        type: FieldType.number,
        config: {
          displayNameFromDS: shareLabel,
          unit: "percent",
          decimals: 1,
          noValue: "—",
          min: 0,
          max: 100,
          color: { mode: "fixed", fixedColor: color },
          custom: {
            width: kind === "external" ? 112 : 96,
            cellOptions: { type: "color-text" },
          },
        },
        values: rows.map((row) => row[kind]?.share ?? null),
      },
    );
  }
  const notes = rows.map((row) => {
    const costNote = row.cost?.unconfirmed
      ? i18n.t("Unconfirmed: {{requests}}", { requests: row.cost.unconfirmed })
      : row.cost?.note;
    return [
      ...new Set(
        [
          row.tokens?.note,
          costClassification(row.cost) || costNote,
          row.balance?.note,
          row.external?.upperBound ? i18n.t("External usage is an upper bound") : undefined,
        ].filter(Boolean),
      ),
    ].join(" · ");
  });
  if (notes.some(Boolean)) {
    // Grafana can show a hidden field on hover. Keeping the text in the
    // frame also keeps it available for inspection and export.
    if (routingComparison.length) keyField.config.custom.tooltip = { field: "Note" };
    fields.push({
      name: "Note",
      type: FieldType.string,
      config: {
        displayNameFromDS: i18n.t("Note"),
        custom: routingComparison.length ? { hideFrom: { viz: true } } : { minWidth: 160 },
      },
      values: notes,
    });
  }
  return {
    name: "channel_key_usage",
    refId,
    fields,
    length: rows.length,
    meta: {
      notices,
      custom: { coverage, identities: rows.map((row) => row.labels), routingComparison },
    },
  };
}
