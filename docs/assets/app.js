const $ = (s) => document.querySelector(s);
const el = (t, c, h) => { const e = document.createElement(t); if (c) e.className = c; if (h != null) e.innerHTML = h; return e; };
const cls = (t) => (t.startsWith("fetch") || t.startsWith("push") ? "io" : ["join", "union"].includes(t) ? "merge" : "");
const chip = (t) => `<span class="chip ${cls(t)}">${t}</span>`;
const arrow = '<span class="ar">→</span>';
const chain = (a) => a.map(chip).join(arrow);

const PATTERNS = [
  ["Chain", "Read, clean, write.", [], [["fetch_internal", "select", "fill_mean", "push_internal"]], []],
  ["Fan-out", "One result, two outputs.", ["fetch_internal", "fill_mean"], [["push_internal"], ["select", "push_internal"]], []],
  ["Join", "Two inputs, labelled left and right.", [], [["fetch_internal"], ["fetch_internal"]], ["join", "push_internal"]],
  ["Union", "Stack two branches.", ["fetch_internal"], [["select", "fill_mean"], ["select", "fill_mean"]], ["union", "push_internal"]],
];
for (const [name, note, head, rows, tail] of PATTERNS) {
  const c = el("div", "card");
  c.innerHTML = `<div class="pat"><h3 style="width:100%">${name} <span style="font-weight:400;color:var(--slate)">${note}</span></h3>` +
    (head.length ? chain(head) + arrow : "") +
    `<div class="rows">${rows.map((r) => `<div class="flow">${chain(r)}</div>`).join("")}</div>` +
    (tail.length ? arrow + chain(tail) : "") + "</div>";
  $("#pats").append(c);
}

const SEQ = (a, end = "completed") => a.map((e) => `<span class="ev">${e}</span>`).join(arrow) + arrow + `<span class="ev end">${end}</span>`;
const API = [
  ["execution", [
    ["validate(spec)", "Check without running.", SEQ(["validating"], "valid") + ' <span class="ev bad">failed</span>'],
    ["infer_schemas(spec)", "Column names and types per node.", SEQ(["inferring"])],
    ["execute(spec | execution_id, cancel_check)", "Compile and run.", SEQ(["validating", "parsing", "compiled", "running", "node_started", "node_progress", "node_completed", "leaf_reached"]) + ' <span class="ev">cancelled</span>'],
  ]],
  ["data_resource", [
    ["import_source(key, source_kind, source_params)", "Bring data in.", SEQ(["validating", "reading_source", "saving", "counting_rows"])],
    ["get(key, limit, offset)", "Preview rows.", SEQ(["loading", "schema_loaded", "counting_rows", "fetching_rows"])],
    ["export(key, writer_kind, writer_params, format)", "Write data out.", SEQ(["loading", "writing"])],
    ["list(prefix) · delete(key)", "Browse and remove.", SEQ(["listing"])],
  ]],
  ["node_library", [
    ["register_transform(name, expression)", "Add a custom node.", SEQ(["validating"])],
    ["unregister_node(name)", "Remove it.", SEQ(["unregistering"])],
    ["get_node(name) · list_nodes() · describe_nodes()", "Look nodes up.", SEQ(["listing"])],
  ]],
];
for (const [name, methods] of API) {
  const c = el("div", "card");
  c.innerHTML = `<h3>${name}</h3>` + methods.map(([sig, d, f]) => `<div class="m"><code class="sig">${sig}</code><div style="color:var(--slate);font-size:13px">${d}</div><div class="flow">${f}</div></div>`).join("");
  $("#apis").append(c);
}

let nodes = [], cat = "all";
const tags = (o, r) => Object.entries(o).map(([k, v]) => `<span class="tag ${r ? "r" : ""}">${k}: ${v}</span>`).join("") || '<span style="color:var(--muted)">none</span>';
function draw() {
  const q = $("#q").value.toLowerCase();
  const g = $("#grid"); g.innerHTML = "";
  nodes.filter((n) => (cat === "all" || n.category === cat) && (n.type + n.label).toLowerCase().includes(q)).forEach((n) => {
    const b = el("button", "node");
    b.dataset.c = n.category;
    b.innerHTML = `<b>${n.label}</b><code>${n.type}</code><div class="d"><div>Required ${tags(n.required, 1)}</div><div style="margin-top:6px">Optional ${tags(n.optional)}</div><div style="margin-top:6px">In ${n.in.join(", ") || "—"} · Out ${n.out.join(", ") || "—"}${n.progress ? " · live progress" : ""}</div></div>`;
    b.onclick = () => b.classList.toggle("open");
    g.append(b);
  });
}
fetch("assets/nodes.json").then((r) => r.json()).then((d) => {
  nodes = d;
  const t = $("#tabs");
  ["all", "io", "transform", "merge"].forEach((c) => {
    const b = el("button", "tab" + (c === "all" ? " on" : ""), c === "io" ? "I/O" : c[0].toUpperCase() + c.slice(1));
    b.onclick = () => { cat = c; t.querySelectorAll(".tab").forEach((x) => x.classList.toggle("on", x === b)); draw(); };
    t.append(b);
  });
  $("#q").oninput = draw; draw();
});
