import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { expect, it } from "vitest";
import { ContributionOverview } from "./attribution-contributions";

it("shows both directions and same-direction shares when rate effects cancel", () => {
  const html = renderToStaticMarkup(createElement(ContributionOverview, { rate: true, summary: {
    positive: { total: "5", group_count: 1, top: [{ segment: "North", change: "5", side_share_pct: 100 }] },
    negative: { total: "-5", group_count: 1, top: [{ segment: "South", change: "-5", side_share_pct: 100 }] },
    unchanged_groups: 0, offset_pct: 100,
  } }));
  expect(html).toContain("抵消比例 100%");
  expect(html).toContain("North");
  expect(html).toContain("South");
  expect(html).toContain("-5 个百分点");
});
