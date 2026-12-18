const $ = (s) => document.querySelector(s);
const el = (t, c, h) => {
  const e = document.createElement(t);
  if (c) e.className = c;
  if (h != null) e.innerHTML = h;
  return e;
};
const esc = (v) =>
  String(v).replace(
    /[&<>"]/g,
    (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" })[c],
  );
const kind = (t) =>
  /^(fetch|push)/.test(t) ? "io" : /^(join|union)$/.test(t) ? "merge" : "tf";
const NS = "http://www.w3.org/2000/svg";

/* ---------- graph renderer ---------- */
function graph({ n, e }) {
  const W = 128,
    H = 36,
    GX = 70,
    GY = 24,
    P = 6;
  const pos = Object.fromEntries(
    n.map(([id, , c, r]) => [id, { x: P + c * (W + GX), y: P + r * (H + GY) }]),
  );
  const cols = Math.max(...n.map((x) => x[2])) + 1,
    rows = Math.max(...n.map((x) => x[3]));
  const w = cols * W + (cols - 1) * GX + P * 2 + 2,
    h = rows * (H + GY) + H + P * 2 + 2;
  let s = `<svg class="gsvg" viewBox="0 0 ${w} ${h}" style="max-width:${w}px" role="img"><defs><marker id="ah" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="7" markerHeight="7" orient="auto"><path d="M1 1L9 5L1 9z" fill="var(--ink)"/></marker></defs>`;
  for (const [a, b, label] of e) {
    const x1 = pos[a].x + W,
      y1 = pos[a].y + H / 2,
      x2 = pos[b].x,
      y2 = pos[b].y + H / 2,
      m = (x1 + x2) / 2;
    s += `<path class="ge" d="M${x1} ${y1}C${m} ${y1} ${m} ${y2} ${x2 - 2} ${y2}" marker-end="url(#ah)"/>`;
    if (label)
      s += `<g class="gl"><rect x="${m - 17}" y="${(y1 + y2) / 2 - 9}" width="34" height="18" rx="9"/><text x="${m}" y="${(y1 + y2) / 2 + 3.5}" text-anchor="middle">${label}</text></g>`;
  }
  for (const [id, type] of n) {
    const { x, y } = pos[id];
    s += `<g class="gn ${kind(type)}"><rect class="sh" x="${x + 3}" y="${y + 3}" width="${W}" height="${H}" rx="9"/><rect class="bx" x="${x}" y="${y}" width="${W}" height="${H}" rx="9"/><text x="${x + W / 2}" y="${y + H / 2 + 4}" text-anchor="middle">${type}</text></g>`;
  }
  return s + "</svg>";
}
const chainG = {
  n: [
    ["a", "fetch_internal", 0, 0],
    ["b", "select", 1, 0],
    ["c", "fill_mean", 2, 0],
    ["d", "push_internal", 3, 0],
  ],
  e: [
    ["a", "b"],
    ["b", "c"],
    ["c", "d"],
  ],
};
$("#hero-graph").innerHTML = graph(chainG);

const PATTERNS = [
  ["Chain", "Read, clean, write.", chainG],
  [
    "Fan-out",
    "One result, two outputs.",
    {
      n: [
        ["a", "fetch_internal", 0, 0.5],
        ["b", "fill_mean", 1, 0.5],
        ["c", "push_internal", 2, 0],
        ["d", "select", 2, 1],
        ["e", "push_internal", 3, 1],
      ],
      e: [
        ["a", "b"],
        ["b", "c"],
        ["b", "d"],
        ["d", "e"],
      ],
    },
  ],
  [
    "Join",
    "Two inputs, left and right.",
    {
      n: [
        ["a", "fetch_internal", 0, 0],
        ["b", "fetch_internal", 0, 1],
        ["c", "join", 1, 0.5],
        ["d", "push_internal", 2, 0.5],
      ],
      e: [
        ["a", "c", "left"],
        ["b", "c", "right"],
        ["c", "d"],
      ],
    },
  ],
  [
    "Union",
    "Stack two branches.",
    {
      n: [
        ["a", "fetch_internal", 0, 0.5],
        ["b", "select", 1, 0],
        ["c", "select", 1, 1],
        ["d", "union", 2, 0.5],
        ["e", "push_internal", 3, 0.5],
      ],
      e: [
        ["a", "b"],
        ["a", "c"],
        ["b", "d"],
        ["c", "d"],
        ["d", "e"],
      ],
    },
  ],
];
for (const [name, note, g] of PATTERNS)
  $("#pats").append(
    el("div", "card pcard", `<h3>${name}</h3><p>${note}</p>${graph(g)}`),
  );

/* ---------- API ---------- */
const arrow = '<span class="ar">→</span>';
const ST = ["completed", "failed"];
const API = {
  execution: [
    [
      "validate",
      ["spec"],
      "Check a pipeline without running it.",
      ["validating"],
      ["valid", "failed"],
    ],
    [
      "infer_schemas",
      ["spec"],
      "Column names and types for every node.",
      ["inferring"],
      ST,
    ],
    [
      "execute",
      ["execution_id=None", "spec=None", "cancel_check=None", "track_progress=True"],
      "Compile and run. Pass a spec, or the id of one already compiled.",
      [
        "validating",
        "parsing",
        "compiled",
        "running",
        "node_started",
        "node_progress",
        "node_completed",
        "leaf_reached",
      ],
      ["completed", "failed", "cancelled"],
    ],
    [
      "discard",
      ["execution_id"],
      "Drop a compiled pipeline from the cache.",
      null,
      "None",
    ],
  ],
  data_resource: [
    [
      "import_source",
      ["key", "source_kind", "source_params", "overwrite=False"],
      "Bring data in from a file, S3 or Postgres.",
      ["validating", "reading_source", "saving", "counting_rows"],
      ST,
    ],
    [
      "get",
      ["key", "limit=100", "offset=0"],
      "Preview rows and schema.",
      ["loading", "schema_loaded", "counting_rows", "fetching_rows"],
      ST,
    ],
    [
      "export",
      ["key", "writer_kind", "writer_params", 'format="csv"'],
      "Write a dataset out.",
      ["loading", "writing"],
      ST,
    ],
    [
      "list",
      ["prefix=None", "limit=None", "offset=0"],
      "List saved datasets.",
      ["listing"],
      ST,
    ],
    [
      "delete",
      ["key"],
      "Remove a dataset.",
      ["validating", "checking_existing", "deleting"],
      ST,
    ],
    ["exists", ["key"], "Is there a dataset with this key?", null, "bool"],
  ],
  node_library: [
    [
      "register_transform",
      ["name", "expression", 'description=""'],
      "Add a custom node.",
      ["validating"],
      ST,
    ],
    [
      "unregister_node",
      ["name"],
      "Remove a custom node.",
      ["unregistering"],
      ST,
    ],
    ["get_node", ["name"], "Look up one node.", ["loading"], ST],
    ["list_nodes", [], "All node names.", ["listing"], ST],
    ["describe_nodes", [], "All nodes with their parameters.", ["listing"], ST],
    ["load_persisted", [], "Reload saved custom nodes.", null, "None"],
  ],
};
const pill = (x, c = "") => `<span class="ev ${c}">${x}</span>`;
const endClass = (x) =>
  x === "failed" ? "bad" : x === "cancelled" ? "neu" : "end";
function apiPanel(ns) {
  return `<div class="card apanel">${API[ns]
    .map(([m, args, d, ev, end]) => {
      const sig = args
        .map((a) => {
          const [k, v] = a.split("=");
          return `<span class="sa">${k}</span>${v ? `<span class="sd">=${esc(v)}</span>` : ""}`;
        })
        .join('<span class="sp">, </span>');
      const right = ev
        ? `<div class="evl">${ev.map((x) => pill(x)).join(arrow)}</div><div class="evl"><span class="lb">then</span>${end.map((x) => pill(x, endClass(x))).join("")}</div>`
        : `<div class="evl"><span class="lb">returns</span>${pill(end, "neu")}</div>`;
      return `<div class="arow"><div><div class="sig"><span class="sn">${ns}.</span><span class="sm">${m}</span><span class="sp">(</span>${sig}<span class="sp">)</span></div><p>${d}</p></div><div>${right}</div></div>`;
    })
    .join("")}</div>`;
}
const at = $("#apis");
at.innerHTML =
  '<div class="tools" id="atabs"></div><div id="apanel"></div><p class="anote">Every method also takes <code>bucket=None</code> to pick a storage bucket.</p>';
Object.keys(API).forEach((ns, i) => {
  const b = el("button", "tab" + (i ? "" : " on"), ns);
  b.onclick = () => {
    $("#atabs")
      .querySelectorAll(".tab")
      .forEach((x) => x.classList.toggle("on", x === b));
    $("#apanel").innerHTML = apiPanel(ns);
  };
  $("#atabs").append(b);
});
$("#apanel").innerHTML = apiPanel("execution");

/* ---------- node grid + modal ---------- */
let nodes = [],
  cat = "all";
const cell = (v) =>
  v === null
    ? '<span class="nul">null</span>'
    : esc(Array.isArray(v) ? JSON.stringify(v) : v);
function tbl(t, marks, cap) {
  const old = (v) => (v === null ? "" : ` title="was ${esc(JSON.stringify(v))}"`);
  return `<div class="tw">${cap ? `<div class="cap">${cap}</div>` : ""}<table class="dt"><tr>${t.cols.map((c, i) => `<th class="${marks.head[i]}">${esc(c)}</th>`).join("")}</tr>${t.rows.map((r, y) => `<tr class="${marks.rows[y]}">${r.map((v, i) => `<td class="${marks.cells[y][i]}"${old(marks.old[y][i])}>${cell(v)}</td>`).join("")}</tr>`).join("")}</table></div>`;
}
function open(n) {
  const m = $("#m"),
    ex = n.example,
    multi = ex && ex.in.length > 1,
    diff = ex && diffExample(n);
  const names =
    n.in.length === 2 && n.in[0] !== n.in[1] ? n.in : ["input 1", "input 2"];
  const params = [
    ...Object.entries(n.required).map(([k, t]) => [
      k,
      t,
      '<span class="badge req">required</span>',
    ]),
    ...Object.entries(n.optional).map(([k, [t, d]]) => [
      k,
      t,
      `<span class="badge">optional</span> default <code>${esc(JSON.stringify(d))}</code>`,
    ]),
  ];
  const spec = JSON.stringify({ type: n.type, params: n.params }, null, 2);
  m.innerHTML = `<div class="mh"><div class="node-title"><h3>${esc(n.label)}</h3><code>${esc(n.type)}</code></div><span class="badge node-category" data-c="${esc(n.category)}">${esc(n.category)}</span><button class="x" aria-label="Close">×</button></div>
  <div class="mb"><p class="node-summary">${esc(n.desc)}</p>
  <div class="node-params"><h4>Parameters</h4>${params.length ? `<table><tr><th>Name</th><th>Type</th><th>Description</th></tr>${params.map(([k, t, b]) => `<tr><td>${esc(k)}</td><td><code>${esc(t)}</code></td><td>${b}</td></tr>`).join("")}</table>` : '<p class="node-empty">No parameters.</p>'}</div>
  <div class="node-usage"><h4>Usage</h4><pre>${hl(spec, "json", ex ? [...ex.in.flatMap((t) => t.cols), ...ex.out.cols] : [])}</pre></div>
  ${ex ? `<div class="node-example"><h4>Example</h4><div class="data"><div class="ins">${ex.in.map((t, i) => tbl(t, diff.ins[i], multi ? names[i] : "input")).join("")}</div>${arrow}${tbl(ex.out, diff.out, "output")}</div><div class="legend">${diff.legend.map(([c, t]) => `<span><i class="${c}"></i>${t}</span>`).join("")}</div></div>` : `<div class="node-data"><h4>Data</h4><p>${n.type.startsWith("fetch") ? "Starts a pipeline: no input, one output." : "Ends a pipeline: one input, writes data out."}</p></div>`}</div>`;
  m.querySelector(".x").onclick = () => m.close();
  m.showModal();
  m.scrollTop = 0;
}
$("#m").addEventListener("click", (e) => {
  if (e.target === $("#m")) $("#m").close();
});

function draw() {
  const q = $("#q").value.toLowerCase(),
    g = $("#grid");
  g.innerHTML = "";
  const matches = nodes.filter(
    (n) =>
      (cat === "all" || n.category === cat) &&
      (n.type + n.label + n.desc).toLowerCase().includes(q),
  );
  $("#node-count").textContent = `${matches.length} ${
    matches.length === 1 ? "node" : "nodes"
  }`;
  if (!matches.length) {
    g.append(el("p", "node-empty-state", "No nodes match this search."));
    return;
  }
  matches.forEach((n) => {
    const b = el(
      "button",
      "node",
      `<span class="node-head"><b>${esc(n.label)}</b><code>${esc(n.type)}</code></span><p>${esc(n.desc)}</p>`,
    );
    b.dataset.c = n.category;
    b.onclick = () => open(n);
    g.append(b);
  });
}
fetch("assets/nodes.json")
  .then((r) => r.json())
  .then((d) => {
    nodes = d;
    const t = $("#tabs");
    ["all", "io", "transform", "merge"].forEach((c) => {
      const b = el(
        "button",
        "tab" + (c === "all" ? " on" : ""),
        c === "io" ? "I/O" : c[0].toUpperCase() + c.slice(1),
      );
      b.onclick = () => {
        cat = c;
        t.querySelectorAll(".tab").forEach((x) =>
          x.classList.toggle("on", x === b),
        );
        draw();
      };
      t.append(b);
    });
    $("#q").oninput = draw;
    draw();
  })
  .catch((err) => console.error("Failed to load nodes.json", err));

/* ---------- syntax highlighting ---------- */
const RX = {
  json: [
    /("(?:\\.|[^"\\])*")(\s*:)?|\b(true|false|null)\b|(-?\d+(?:\.\d+)?)|([{}\[\],:])/g,
    (m) =>
      m[1]
        ? m[2]
          ? ["tk", m[1], "tp", m[2]]
          : ["ts", m[1]]
        : m[3]
          ? ["tb", m[3]]
          : m[4]
            ? ["tn", m[4]]
            : ["tp", m[5]],
  ],
  py: [
    /(#.*)|("(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*')|\b(from|import|for|in|as|def|return|if|else|with|None|True|False)\b|\b(\d+(?:\.\d+)?)\b|\b([A-Za-z_]\w*)(?=\()/g,
    (m) =>
      m[1]
        ? ["tc", m[1]]
        : m[2]
          ? ["ts", m[2]]
          : m[3]
            ? ["tb", m[3]]
            : m[4]
              ? ["tn", m[4]]
              : ["tf", m[5]],
  ],
  sh: [
    /\b(pip|python|npm)\b|\b(install|run)\b/g,
    (m) => (m[1] ? ["tf", m[1]] : ["tb", m[2]]),
  ],
};
const EXPR = /(?<=col\(')(\w+)(?=')|(?<=df\.)(\w+)|\b(and|or|not)\b|\b(\d+(?:\.\d+)?)\b|\b([A-Za-z_]\w*)(?=\()|\b(pl|df)\b|([-+*/%<>=!]+)/g;
const EXPR_CLASSES = ["tcol", "tcol", "tb", "tn", "tf", "tnode", "top"];
function hlExpr(code) {
  let out = "",
    last = 0;
  for (const m of code.matchAll(EXPR)) {
    const cls = EXPR_CLASSES[m.slice(1).findIndex((g) => g !== undefined)];
    out += `<span class="ts">${esc(code.slice(last, m.index))}</span><span class="${cls}">${esc(m[0])}</span>`;
    last = m.index + m[0].length;
  }
  return out + `<span class="ts">${esc(code.slice(last))}</span>`;
}

function hl(code, lang, cols = []) {
  const [re, pick] = RX[lang];
  let out = "",
    last = 0,
    m;
  let key = "";
  re.lastIndex = 0;
  while ((m = re.exec(code))) {
    out += esc(code.slice(last, m.index));
    let t = pick(m);
    if (t[0] === "tk") {
      key = t[1];
      if (cols.includes(key.slice(1, -1))) t[0] = "tcol";
    } else if (t[0] === "ts") {
      const text = t[1].slice(1, -1);
      if (key === '"expression"') {
        out += hlExpr(t[1]);
        last = m.index + m[0].length;
        continue;
      }
      if (key === '"type"') t = ["tnode", t[1]];
      else if (cols.includes(text)) t = ["tcol", t[1]];
    }
    for (let i = 0; i < t.length; i += 2)
      out += `<span class="${t[i]}">${esc(t[i + 1])}</span>`;
    last = m.index + m[0].length;
  }
  return out + esc(code.slice(last));
}
document
  .querySelectorAll("pre[data-lang]")
  .forEach((p) => (p.innerHTML = hl(p.textContent, p.dataset.lang)));

/* ---------- execution queue demo ---------- */
(() => {
  const root = $("#execute-queues");
  const status = $("#execute-status");
  const runButton = $("#execute-run");
  const pauseButton = $("#execute-pause");
  const backButton = $("#execute-back");
  const nextButton = $("#execute-next");
  const resetButton = $("#execute-reset");
  const stepLabel = $("#execute-step-label");
  const tooltip = $("#execute-tooltip");
  if (
    !root ||
    !status ||
    !runButton ||
    !pauseButton ||
    !backButton ||
    !nextButton ||
    !resetButton ||
    !stepLabel ||
    !tooltip
  )
    return;

  const stages = [
    { key: "compile", label: "Compile" },
    { key: "source", label: "Source" },
    { key: "filter", label: "Filter" },
    { key: "group", label: "Group" },
    { key: "sink", label: "Sink" },
  ];
  const initial = [
    ["Order", "Customer"],
    [],
    [],
    [],
    [],
  ];
  const tokenMetadata = {
    Order: {
      source: "orders.csv",
      columns: "customer_id, amount",
      rows: 3,
      history: "fetch_csv",
    },
    Customer: {
      source: "customers.csv",
      columns: "customer_id, region",
      rows: 2,
      history: "fetch_csv",
    },
  };
  let queues = [];
  let active = 0;
  let subStep = 0;
  let inFlight = null;
  let timer = null;
  let running = false;
  let finished = false;
  let moved = 0;
  let pseudoKey = "validate";
  let history = [];
  let historyIndex = -1;

  const pseudoOrder = [
    "validate",
    "parse",
    "frontier",
    "loop",
    "pop",
    "forward",
    "enqueue",
    "sink",
    "complete",
  ];

  const setPseudoStep = (key, label) => {
    pseudoKey = key;
    stepLabel.textContent = label;
    document.querySelectorAll(".pseudo-line").forEach((line) => {
      const index = pseudoOrder.indexOf(line.dataset.pseudo);
      const currentIndex = pseudoOrder.indexOf(pseudoKey);
      line.classList.toggle("current", line.dataset.pseudo === pseudoKey);
      line.classList.toggle("done", index >= 0 && index < currentIndex);
    });
  };

  const compileSteps = [
    ["validate", "Validate · check structure, parameters, and schemas"],
    ["parse", "Parse · build the graph from the spec"],
    ["frontier", "Initialize · queue plans for the entry nodes"],
  ];
  const nodeSteps = [
    ["loop", "Traverse · check for pending nodes"],
    ["pop", "Dequeue · get the next node and Plan"],
    ["forward", "Execute · call forward() or forward_many()"],
    ["enqueue", "Enqueue · add results to downstream nodes"],
  ];
  const sinkSteps = [
    ["loop", "Traverse · check for pending nodes"],
    ["pop", "Dequeue · get the next node and Plan"],
    ["forward", "Execute · run the sink operator"],
    ["sink", "Persist · write the LazyFrame to its destination"],
  ];

  const renderToken = (name, stage, inFlight = false) => {
    const metadata = tokenMetadata[name];
    const details = [
      `Type: Plan`,
      `Source: ${metadata.source}`,
      `Columns: ${metadata.columns}`,
      `Rows: ${metadata.rows}`,
      `History: ${metadata.history}`,
      `Queue: ${stage.label}${inFlight ? " (in flight)" : ""}`,
    ].join("\n");
    return `<div class="execute-token${inFlight ? " in-flight" : ""}" data-item="${esc(name)}" data-tooltip="${esc(details)}" tabindex="0" aria-label="${esc(`${name}. ${details}`)}">${esc(name)}</div>`;
  };

  const variableDetails = (name) => {
    const queued = stages
      .map((stage, index) => `${stage.label}: [${queues[index].join(", ") || "empty"}]`)
      .join("\n");
    const currentNode = stages[active]?.label || "None";
    const nextNode = stages[active + 1]?.label || "None";
    const currentMetadata = inFlight ? tokenMetadata[inFlight] : null;
    const planDetails = currentMetadata
      ? `${inFlight} · ${currentMetadata.rows} rows · ${currentMetadata.columns}`
      : "Empty initial Plan (LazyFrame)";

    const values = {
      spec: "Nodes: Source → Filter → Group → Sink\nConnections: 3\nStatus: validated pipeline definition",
      graph: "Entry: Source\nPath: Source → Filter → Group → Sink\nTraversal: breadth-first",
      frontier: `Pending Plans by queue:\n${queued}`,
      node: `Current node: ${currentNode}\nNode index: ${active}`,
      plan: `Current Plan: ${planDetails}\nExecution ID: demo-run`,
      plans: `Fan-in inputs: [${queues[3].join(", ") || (inFlight && active === 3 ? inFlight : "empty")}]\nJoin slot order: left, right`,
      result: `Output Plan: ${planDetails}\nProduced by: ${currentNode}`,
      next_ids: `Next node IDs: ${nextNode === "None" ? "[]" : `[${nextNode}]`}`,
      is_sink: `node.is_sink = ${active === stages.length - 1}`,
    };
    return values[name] || "No value available in this demo state.";
  };

  const clearHover = () => {
    document
      .querySelectorAll(".pseudo-var.hovered, .pseudo-var.related-hover, .execute-token.hovered, .execute-token.related-hover")
      .forEach((item) => item.classList.remove("hovered", "related-hover"));
    tooltip.hidden = true;
  };

  const showTooltip = (target) => {
    clearHover();
    const variable = target.dataset.var;
    const itemName = target.dataset.item;
    const title = variable || itemName || "Metadata";
    const details = variable ? variableDetails(variable) : target.dataset.tooltip;
    tooltip.innerHTML = `<b>${esc(title)}</b>${esc(details)}`;
    tooltip.hidden = false;
    target.classList.add("hovered");

    if (variable) {
      document.querySelectorAll(".pseudo-var").forEach((item) => {
        if (item.dataset.var === variable && item !== target) item.classList.add("related-hover");
      });
    } else if (itemName) {
      root.querySelectorAll(".execute-token").forEach((item) => {
        if (item.dataset.item === itemName && item !== target) item.classList.add("related-hover");
      });
    }

    const bounds = target.getBoundingClientRect();
    const tip = tooltip.getBoundingClientRect();
    const left = Math.max(12, Math.min(bounds.left, window.innerWidth - tip.width - 12));
    let top = bounds.bottom + 8;
    if (top + tip.height > window.innerHeight - 12) top = bounds.top - tip.height - 8;
    tooltip.style.left = `${left}px`;
    tooltip.style.top = `${Math.max(12, top)}px`;
  };

  const bindHover = (container) => {
    container.addEventListener("pointerover", (event) => {
      const target = event.target.closest("[data-tooltip], .pseudo-var");
      if (target && container.contains(target)) showTooltip(target);
    });
    container.addEventListener("pointerout", (event) => {
      const target = event.target.closest("[data-tooltip], .pseudo-var");
      if (target && !target.contains(event.relatedTarget)) clearHover();
    });
    container.addEventListener("focusin", (event) => {
      const target = event.target.closest("[data-tooltip], .pseudo-var");
      if (target && container.contains(target)) showTooltip(target);
    });
    container.addEventListener("focusout", (event) => {
      const target = event.target.closest("[data-tooltip], .pseudo-var");
      if (target && !target.contains(event.relatedTarget)) clearHover();
    });
  };
  bindHover(root);
  bindHover(document.querySelector(".execute-pseudocode"));

  const captureState = () => ({
    queues: queues.map((queue) => [...queue]),
    active,
    subStep,
    inFlight,
    moved,
    finished,
    pseudoKey,
    stepLabel: stepLabel.textContent,
  });

  const updateControls = () => {
    backButton.disabled = historyIndex <= 0;
    nextButton.disabled = finished;
  };

  const stepStatus = () => {
    const ahead = history.length - 1 - historyIndex;
    return ahead > 0 ? `Step ${historyIndex} · ${ahead} ahead` : `Step ${historyIndex}`;
  };

  const saveState = () => {
    history = history.slice(0, historyIndex + 1);
    history.push(captureState());
    historyIndex = history.length - 1;
    updateControls();
  };

  const restoreState = (state) => {
    queues = state.queues.map((queue) => [...queue]);
    active = state.active;
    subStep = state.subStep;
    inFlight = state.inFlight;
    moved = state.moved;
    finished = state.finished;
    pseudoKey = state.pseudoKey;
    setPseudoStep(state.pseudoKey, state.stepLabel);
    draw();
    updateControls();
  };

  const draw = () => {
    if (!queues.length) return;
    root.innerHTML = stages
      .map((stage, index) => {
        const state =
          index < active ? "done" : index === active && !finished ? "active" : "";
        const items = (queues[index] || [])
          .map((name) => renderToken(name, stage))
          .join("");
        const current =
          index === active && inFlight
            ? renderToken(inFlight, stage, true)
            : "";
        return `<div class="execute-stage ${state}">
          <div class="execute-stage-head">${esc(stage.label)}<span>Q${index + 1}</span></div>
          <div class="execute-queue" data-stage="${stage.key}" aria-label="${esc(stage.label)} queue">${current}${items}</div>
        </div>`;
      })
      .join("");
  };

  const advance = (manual = false) => {
    if (finished) return;

    if (historyIndex < history.length - 1) {
      historyIndex += 1;
      restoreState(history[historyIndex]);
      if (finished) {
        running = false;
        if (timer) window.clearInterval(timer);
        timer = null;
        status.textContent = "Completed";
        runButton.textContent = "Run again";
      } else {
        status.textContent = running
          ? `Running · ${moved} items`
          : stepStatus();
      }
      return;
    }

    if (active === 0) {
      const [key, label] = compileSteps[subStep];
      setPseudoStep(key, label);
      if (key === "frontier") {
        while (queues[0].length) {
          queues[1].push(queues[0].shift());
          moved += 1;
        }
        active = 1;
        subStep = 0;
      } else {
        subStep += 1;
      }
    } else if (active < stages.length - 1) {
      const [key] = nodeSteps[subStep];
      const nodeLabel = stages[active].label;
      const label =
        key === "forward"
          ? `${nodeLabel} · call ${active === 3 ? "forward_many()" : "forward()"}`
          : nodeSteps[subStep][1];
      setPseudoStep(key, label);

      if (key === "pop") {
        inFlight = queues[active].shift() || null;
        if (!inFlight) {
          active += 1;
          subStep = 0;
        } else {
          subStep += 1;
        }
      } else if (key === "enqueue") {
        if (inFlight) {
          queues[active + 1].push(inFlight);
          inFlight = null;
          moved += 1;
        }
        subStep = 0;
        if (queues[active].length === 0) active += 1;
      } else {
        subStep += 1;
      }
    } else if (active === stages.length - 1) {
      const [key, label] = sinkSteps[subStep];
      setPseudoStep(key, label);
      if (key === "pop") {
        inFlight = queues[active].shift() || null;
        if (!inFlight) {
          active = stages.length;
        } else {
          subStep += 1;
        }
      } else if (key === "sink") {
        inFlight = null;
        moved += 1;
        subStep = 0;
        if (queues[active].length === 0) active = stages.length;
      } else {
        subStep += 1;
      }
    } else {
      finished = true;
      setPseudoStep("complete", "Complete · emit the completed event");
      running = false;
      if (timer) window.clearInterval(timer);
      timer = null;
      status.textContent = "Completed";
      runButton.textContent = "Run again";
      saveState();
      draw();
      return;
    }

    saveState();
    status.textContent = running
      ? `Running · ${moved} items`
      : manual
        ? stepStatus()
        : status.textContent;
    draw();
  };

  const stop = (label) => {
    running = false;
    if (timer) window.clearInterval(timer);
    timer = null;
    status.textContent = label;
    if (label === "Paused") runButton.textContent = "Resume";
    else if (label === "Ready") runButton.textContent = "Run";
    draw();
  };

  const run = () => {
    if (running) return;
    if (finished) reset(false);
    running = true;
    runButton.textContent = "Running";
    status.textContent = `Running · ${moved} items`;
    draw();
    timer = window.setInterval(() => advance(), 900);
  };

  const reset = (drawStatus = true) => {
    queues = initial.map((items) => [...items]);
    active = 0;
    subStep = 0;
    inFlight = null;
    moved = 0;
    running = false;
    finished = false;
    pseudoKey = "validate";
    if (timer) window.clearInterval(timer);
    timer = null;
    runButton.textContent = "Run";
    if (drawStatus) status.textContent = "Ready";
    setPseudoStep("validate", "Waiting to start · validate the spec");
    draw();
    history = [captureState()];
    historyIndex = 0;
    updateControls();
  };

  runButton.onclick = run;
  pauseButton.onclick = () => {
    if (running) stop("Paused");
  };
  backButton.onclick = () => {
    if (running) stop("Paused");
    if (historyIndex <= 0) return;
    historyIndex -= 1;
    restoreState(history[historyIndex]);
    status.textContent = stepStatus();
    runButton.textContent = "Resume";
  };
  nextButton.onclick = () => {
    if (running) stop("Paused");
    advance(true);
    if (!finished) runButton.textContent = "Resume";
  };
  resetButton.onclick = () => reset();
  reset();
})();
