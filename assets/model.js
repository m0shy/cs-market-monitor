(function () {
  "use strict";

  const DAY_MS = 86_400_000;
  const WINDOW_DAYS = Object.freeze([7, 30, 90]);
  const MIN_HOURS = 168;
  const CATEGORY_NAMES = Object.freeze({ rifle: "步枪", pistol: "手枪", other: "其他武器", gear: "装备" });
  const STATUS_NAMES = Object.freeze({ both: "双边报价", ask: "仅有卖价", missing: "缺测" });

  // All observations are fictional. The UTC start date makes the demo reproducible.
  const trend = Object.freeze(Array.from({ length: 90 }, (_, day) => {
    const wave = (d) => Math.sin(d * 0.42) * 0.88 + Math.sin(d * 1.79) * 0.37;
    return Object.freeze({
      date: new Date(Date.UTC(2026, 0, 1) + day * DAY_MS).toISOString().slice(0, 10),
      a: 96 + day * 0.12 + 2.9 * Math.sin(day * 0.108) + wave(day),
      b: 95 + day * 0.085 + 2.4 * Math.sin(day * 0.091 + 0.9) + wave(day + 4) * 0.68,
    });
  }));

  const items = Object.freeze([
    ["D01", "雾线", "rifle", 12800, 12050, 2.6],
    ["D02", "远潮", "rifle", 8650, 8240, -1.4],
    ["D03", "余晖", "rifle", 21380, 20010, 4.1],
    ["D04", "白噪", "pistol", 3675, 3420, 0.8],
    ["D05", "灰鲸", "pistol", 5930, 5540, -0.6],
    ["D06", "冷火", "pistol", 4420, null, 1.2],
    ["D07", "暗格", "other", 7310, 6810, -2.3],
    ["D08", "零刻", "other", 2890, 2610, 0.0],
    ["D09", "引线", "other", 5180, null, -0.2],
    ["D10", "潮汐纹", "gear", 31200, 29200, 3.3],
    ["D11", "哑光", "gear", null, null, null],
    ["D12", "空域", "gear", null, null, null],
  ].map(([id, name, category, ask, bid, change]) => Object.freeze({
    id, name, category, ask, bid, change, status: bid !== null ? "both" : ask !== null ? "ask" : "missing",
  })));

  function period(days) {
    if (!WINDOW_DAYS.includes(days)) throw new RangeError("Unsupported observation window");
    const selected = trend.slice(-days);
    const first = selected[0];
    return selected.map(({ date, a, b }) => ({ date, a: a / first.a * 100, b: b / first.b * 100 }));
  }

  function coverage() {
    return Object.keys(CATEGORY_NAMES).map((category) => {
      const group = items.filter((row) => row.category === category);
      return { category, total: group.length, both: group.filter((row) => row.status === "both").length };
    });
  }

  function selectItems({ query = "", category = "all", status = "all", sort = "id" } = {}) {
    const search = query.trim().toLowerCase();
    const rows = items.filter((row) =>
      (category === "all" || category === row.category) &&
      (status === "all" || status === row.status) &&
      (!search || `${row.id} ${row.name} ${CATEGORY_NAMES[row.category]}`.toLowerCase().includes(search))
    );
    if (sort === "change") rows.sort((a, b) => (b.change ?? -Infinity) - (a.change ?? -Infinity) || a.id.localeCompare(b.id));
    if (sort === "ask") rows.sort((a, b) => (a.ask ?? Infinity) - (b.ask ?? Infinity) || a.id.localeCompare(b.id));
    return rows;
  }

  function decimal(value, minimum, maximum) {
    if (typeof value !== "string" || value.length > 12 || !/^(?:\d+(?:\.\d{1,2})?|\.\d{1,2})$/.test(value)) return null;
    const [whole, fraction = ""] = value.split(".");
    const cents = Number(whole) * 100 + Number(fraction.padEnd(2, "0"));
    return cents >= minimum && cents <= maximum ? cents : null;
  }

  function scenario({ entry, exit, fee, fixed, hours }) {
    const maximum = 10_000_000;
    const input = {
      entry: decimal(entry, 1, maximum),
      exit: decimal(exit, 1, maximum),
      fee: decimal(fee, 0, 9900),
      fixed: decimal(fixed, 0, maximum),
      hours: typeof hours === "string" && /^\d{1,4}$/.test(hours) && Number(hours) <= 8760 ? Number(hours) : null,
    };
    const invalid = Object.keys(input).filter((key) => input[key] === null);
    if (invalid.length) return { invalid };
    const cost = input.entry + input.fixed;
    const keep = 10_000 - input.fee;
    const breakEven = Math.ceil(cost * 10_000 / keep);
    if (input.hours < MIN_HOURS) return { invalid, eligible: false, cost, breakEven, proceeds: null, net: null, rate: null };
    const proceeds = Math.floor(input.exit * keep / 10_000);
    const net = proceeds - cost;
    return { invalid, eligible: true, cost, breakEven, proceeds, net, rate: net / cost * 100 };
  }

  const demo = Object.freeze({ CATEGORY_NAMES, STATUS_NAMES, WINDOW_DAYS, MIN_HOURS, items, period, coverage, selectItems, scenario });
  if (typeof module !== "undefined" && module.exports) module.exports = demo;
  else globalThis.DeskDemo = demo;
}());
