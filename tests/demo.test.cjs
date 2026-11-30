const assert = require("node:assert/strict");
const test = require("node:test");
const { coverage, items, period, scenario, selectItems } = require("../assets/model.js");
const DAY_MS = 86_400_000;

test("each observation window rebases both indices and ends on the same date", () => {
  for (const days of [7, 30, 90]) {
    const points = period(days);
    assert.equal(points.length, days);
    assert.equal(points[0].a, 100);
    assert.equal(points[0].b, 100);
    assert.equal(points.at(-1).date, "2026-03-31");
    for (let index = 1; index < points.length; index += 1) {
      assert.equal(Date.parse(points[index].date) - Date.parse(points[index - 1].date), DAY_MS);
      assert.ok(Number.isFinite(points[index].a) && Number.isFinite(points[index].b));
    }
  }
  assert.throws(() => period(365), RangeError);
});

test("coverage includes missing samples in its denominator", () => {
  const groups = coverage();
  assert.deepEqual(groups.map(({ both, total }) => [both, total]), [[3, 3], [2, 3], [2, 3], [1, 3]]);
  assert.equal(groups.reduce((sum, group) => sum + group.total, 0), items.length);
});

test("filters combine and sorting distinguishes zero change from missing", () => {
  assert.deepEqual(selectItems({ query: " d06 ", category: "pistol", status: "ask" }).map((row) => row.id), ["D06"]);
  assert.deepEqual(selectItems({ query: "d06", status: "both" }), []);
  assert.equal(selectItems({ sort: "ask" })[0].id, "D08");
  const ranked = selectItems({ sort: "change" });
  assert.equal(ranked[0].id, "D03");
  assert.deepEqual(ranked.slice(-2).map((row) => row.change), [null, null]);
  assert.equal(ranked.find((row) => row.id === "D08").change, 0);
});

const defaults = { entry: "128.00", exit: "146.00", fee: "8.50", fixed: "2.50", hours: "168" };

test("T+7 suppresses exit figures below 168 hours and shows them at 168", () => {
  const before = scenario({ ...defaults, hours: "167" });
  assert.deepEqual(before, { invalid: [], eligible: false, cost: 13050, breakEven: 14263, proceeds: null, net: null, rate: null });
  const at = scenario(defaults);
  assert.equal(at.eligible, true);
  assert.equal(at.proceeds, 13359);
  assert.equal(at.net, 309);
  assert.equal(at.rate, 309 / 13050 * 100);
});

test("the rounded break-even quote is the smallest non-loss price", () => {
  for (const fee of ["0", "8.50", "99"]) {
    const { breakEven } = scenario({ ...defaults, fee });
    assert.equal(scenario({ ...defaults, fee, exit: (breakEven / 100).toFixed(2) }).net, 0);
    assert.equal(scenario({ ...defaults, fee, exit: ((breakEven - 1) / 100).toFixed(2) }).net, -1);
  }
});

test("invalid, excessive and non-decimal inputs never produce scenario figures", () => {
  for (const [field, value] of [["entry", ""], ["entry", "0"], ["exit", "1e2"], ["exit", "100000.01"], ["fee", "99.01"], ["fixed", "-1"], ["hours", "167.5"], ["hours", "8761"]]) {
    assert.deepEqual(scenario({ ...defaults, [field]: value }), { invalid: [field] });
  }
  assert.equal(scenario({ ...defaults, entry: ".50", fee: "0", fixed: "0" }).cost, 50);
});
