const ROW_FILTERS = ["filter", "drop_nulls", "drop_duplicates", "limit", "head", "tail"];
const same = (a, b) => JSON.stringify(a) === JSON.stringify(b);

function diffExample(node) {
  const { in: inputs, out } = node.example;
  const blank = (t) => ({
    head: t.cols.map(() => ""),
    rows: t.rows.map(() => ""),
    cells: t.rows.map((r) => r.map(() => "")),
    old: t.rows.map((r) => r.map(() => null)),
  });
  const ins = inputs.map(blank);
  const res = blank(out);
  const [src] = inputs;
  const mark = (table, marks, name, cls) => {
    const i = table.cols.indexOf(name);
    if (i < 0) return;
    marks.head[i] = cls;
    marks.cells.forEach((row) => (row[i] = cls));
  };
  const used = new Set();
  const take = (row) => {
    const i = src.rows.findIndex((r, k) => !used.has(k) && same(r, row));
    used.add(i);
    return i;
  };
  const done = (...legend) => ({ ins, out: res, legend });

  if (ROW_FILTERS.includes(node.type)) {
    out.rows.forEach(take);
    ins[0].rows = src.rows.map((_, i) => (used.has(i) ? "" : "del"));
    return done(["del", "Removed row"]);
  }
  if (node.type === "sort") {
    out.rows.forEach((row, i) => {
      const k = take(row);
      ins[0].rows[k] = res.rows[i] = `g${k % 4}`;
    });
    return done(["g0", "Same colour, same row"]);
  }
  if (node.type === "group_by") {
    const keys = [].concat(node.params.by);
    const key = (t, r) => JSON.stringify(keys.map((k) => r[t.cols.indexOf(k)]));
    const groups = out.rows.map((r) => key(out, r));
    ins[0].rows = src.rows.map((r) => `g${groups.indexOf(key(src, r)) % 4}`);
    res.rows = groups.map((_, i) => `g${i % 4}`);
    Object.keys(node.params.aggregations).forEach((c) => mark(out, res, c, "mod"));
    return done(["g0", "Same colour, same group"], ["mod", "Aggregated"]);
  }
  if (node.type === "explode") {
    const i = src.cols.indexOf([].concat(node.params.columns)[0]);
    ins[0].rows = src.rows.map((_, k) => `g${k % 4}`);
    res.rows = src.rows.flatMap((r, k) => Array([].concat(r[i]).length || 1).fill(`g${k % 4}`));
    return done(["g0", "Same colour, same source row"]);
  }
  if (node.type === "union") {
    ins.forEach((t, i) => t.rows.fill(`g${i}`));
    res.rows = out.rows.map((_, i) => (i < src.rows.length ? "g0" : "g1"));
    return done(["g0", "From input 1"], ["g1", "From input 2"]);
  }
  if (node.type === "join") {
    const keys = [].concat(node.params.on);
    inputs[1].cols.filter((c) => !keys.includes(c)).forEach((c) => {
      mark(inputs[1], ins[1], c, "add");
      mark(out, res, c, "add");
    });
    keys.forEach((k) => [...inputs.map((t, i) => [t, ins[i]]), [out, res]].forEach(([t, m]) => mark(t, m, k, "key")));
    return done(["key", "Join key"], ["add", "Joined column"]);
  }

  src.cols.filter((c) => !out.cols.includes(c)).forEach((c) => mark(src, ins[0], c, "del"));
  const aligned = src.rows.length === out.rows.length;
  out.cols.forEach((c, i) => {
    const k = src.cols.indexOf(c);
    if (k < 0) return mark(out, res, c, "add");
    out.rows.forEach((r, y) => {
      if (!aligned || same(r[i], src.rows[y][k])) return;
      res.cells[y][i] = res.head[i] = "mod";
      res.old[y][i] = src.rows[y][k];
    });
  });
  if (node.type === "cast") Object.keys(node.params.types).forEach((c) => mark(out, res, c, "mod"));
  if (node.type === "parse_date") [].concat(node.params.columns).forEach((c) => mark(out, res, c, "mod"));
  const seen = new Set([...ins[0].head, ...res.head]);
  const labels = { add: "Added", mod: "Changed", del: "Removed" };
  return done(...Object.entries(labels).filter(([cls]) => seen.has(cls)));
}

if (typeof module !== "undefined") module.exports = { diffExample };
