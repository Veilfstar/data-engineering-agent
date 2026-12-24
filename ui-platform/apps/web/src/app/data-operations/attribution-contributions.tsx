import React from "react";

export type ContributionDirection = "positive" | "negative" | "unchanged";
export type ContributionFilter = ContributionDirection | "all";

type ContributionSide = {
  total: string;
  group_count: number;
  top: { segment: string | null; change: string; side_share_pct: number | null }[];
};

export type ContributionSummary = {
  positive: ContributionSide;
  negative: ContributionSide;
  unchanged_groups: number;
  offset_pct: number | null;
};

export function contributionPercent(value: number | null | undefined) {
  return value == null ? "—" : `${value.toLocaleString(undefined, { maximumFractionDigits: 2 })}%`;
}

export function ContributionOverview({ summary, rate }: { summary: ContributionSummary; rate: boolean }) {
  const unit = rate ? " 个百分点" : "";
  const sides = [
    { title: "上升贡献", data: summary.positive, bar: "bg-primary" },
    { title: "下降贡献", data: summary.negative, bar: "bg-amber-600" },
  ];
  return <section className="grid gap-2" aria-labelledby="attribution-contribution-overview">
    <h3 className="text-sm font-semibold" id="attribution-contribution-overview">增减贡献</h3>
    <p className="text-xs text-muted">{summary.offset_pct === null ? "所有分组的净贡献均为零。" :
      `抵消比例 ${contributionPercent(summary.offset_pct)}，由两侧贡献绝对值中较小的一侧除以较大的一侧得到。`}</p>
    <div className="grid gap-2 sm:grid-cols-2">
      {sides.map(({ title, data, bar }) => <div className="grid content-start gap-2 rounded-lg border border-border p-3" key={title}>
        <p className="text-sm">{title} · {data.group_count} 个分组</p>
        <p className="break-all text-lg font-semibold tabular-nums">{data.total}{unit}</p>
        {data.top.length > 0 && <ul className="grid gap-2">
          {data.top.slice(0, 3).map(item => <li className="text-sm" key={item.segment === null ? "missing" : `value:${item.segment}`}>
            <div className="flex flex-wrap justify-between gap-x-2">
              <span className="break-all">{item.segment ?? "未填写"}</span>
              <span className="break-all tabular-nums">{item.change}{unit} · {contributionPercent(item.side_share_pct)}</span>
            </div>
            {item.side_share_pct !== null && <div className="mt-1 h-1 rounded bg-surface-subtle" aria-hidden="true">
              <div className={`h-full rounded ${bar}`} style={{ width: `${item.side_share_pct}%` }} />
            </div>}
          </li>)}
        </ul>}
      </div>)}
    </div>
  </section>;
}
