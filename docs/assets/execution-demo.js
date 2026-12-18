(() => {
  const view = document.querySelector("#execute-view");
  const editor = document.querySelector("#execute-spec");
  const applyButton = document.querySelector("#execute-apply");
  const specMessage = document.querySelector("#execute-spec-message");
  const runButton = document.querySelector("#execute-run");
  const pauseButton = document.querySelector("#execute-pause");
  const backButton = document.querySelector("#execute-back");
  const nextButton = document.querySelector("#execute-next");
  const resetButton = document.querySelector("#execute-reset");
  const status = document.querySelector("#execute-status");
  const stepLabel = document.querySelector("#execute-step-label");
  const tooltip = document.querySelector("#execute-tooltip");
  const viewButtons = [...document.querySelectorAll("[data-execution-view]")];

  if (
    !view ||
    !editor ||
    !applyButton ||
    !specMessage ||
    !runButton ||
    !pauseButton ||
    !backButton ||
    !nextButton ||
    !resetButton ||
    !status ||
    !stepLabel ||
    !tooltip ||
    !viewButtons.length
  ) {
    return;
  }

  const sampleSpec = {
    nodes: [
      { id: "orders", type: "fetch_csv", name: "Orders", params: { path: "orders.csv" } },
      {
        id: "clean",
        type: "filter",
        name: "Valid orders",
        params: { expression: "df.amount > 0" },
      },
      { id: "customers", type: "fetch_csv", name: "Customers", params: { path: "customers.csv" } },
      {
        id: "match",
        type: "join",
        name: "Match customers",
        params: { on: ["customer_id"], how: "inner" },
      },
      {
        id: "revenue",
        type: "group_by",
        name: "Revenue by region",
        params: { by: ["region"], aggregations: { amount: "sum" } },
      },
      { id: "report", type: "push_parquet", name: "Save report", params: { path: "report.parquet" } },
      { id: "details", type: "push_csv", name: "Save details", params: { path: "details.csv" } },
    ],
    connections: [
      { from: "orders", to: "clean" },
      { from: "clean", to: "match", into: "left" },
      { from: "customers", to: "match", into: "right" },
      { from: "match", to: "revenue" },
      { from: "revenue", to: "report" },
      { from: "match", to: "details" },
    ],
  };

  const escapeHtml = (value) =>
    String(value).replace(/[&<>"']/g, (char) => ({
      "&": "&amp;",
      "<": "&lt;",
      ">": "&gt;",
      '"': "&quot;",
      "'": "&#39;",
    })[char]);
  const isFanIn = (node) => node.type === "join" || node.type === "union";
  const isSink = (node) => node.type.startsWith("push");
  const displayName = (node) => node.name || node.id;
  const pseudoOrder = [
    "frontier",
    "loop",
    "pop",
    "started",
    "fan_in",
    "forward",
    "enqueue",
    "complete",
  ];

  let graphInfo = null;
  let snapshots = [];
  let cursor = 0;
  let state = null;
  let viewMode = "graph";
  let timer = null;
  let running = false;
  let appliedSpecText = "";

  const setPseudoStep = (key, label) => {
    stepLabel.textContent = label;
    const currentIndex = pseudoOrder.indexOf(key);
    document.querySelectorAll(".pseudo-line").forEach((line) => {
      const index = pseudoOrder.indexOf(line.dataset.pseudo);
      line.classList.toggle("current", line.dataset.pseudo === key);
      line.classList.toggle("done", index >= 0 && index < currentIndex);
    });
  };

  const setRunLabel = (label) => {
    runButton.setAttribute("aria-label", label);
    runButton.title = label;
    runButton.querySelector(".visually-hidden").textContent = label;
  };

  const validateSpec = (spec) => {
    if (!spec || !Array.isArray(spec.nodes) || !Array.isArray(spec.connections)) {
      throw new Error("The spec must contain nodes and connections arrays.");
    }
    if (!spec.nodes.length) throw new Error("Add at least one node.");

    const nodeById = new Map();
    for (const node of spec.nodes) {
      if (!node || typeof node.id !== "string" || !node.id.trim()) {
        throw new Error("Every node needs a non-empty string id.");
      }
      if (typeof node.type !== "string" || !node.type.trim()) {
        throw new Error(`Node '${node.id}' needs a non-empty type.`);
      }
      if (nodeById.has(node.id)) throw new Error(`Duplicate node id '${node.id}'.`);
      nodeById.set(node.id, node);
    }

    const incoming = new Map(spec.nodes.map((node) => [node.id, []]));
    const outgoing = new Map(spec.nodes.map((node) => [node.id, []]));
    spec.connections.forEach((connection, index) => {
      if (!connection || !nodeById.has(connection.from) || !nodeById.has(connection.to)) {
        throw new Error(`Connection ${index + 1} references an unknown node.`);
      }
      const edge = { ...connection, index };
      outgoing.get(connection.from).push(edge);
      incoming.get(connection.to).push(edge);
    });

    for (const node of spec.nodes) {
      const inputs = incoming.get(node.id);
      if (isFanIn(node)) {
        if (inputs.length !== 2) {
          throw new Error(`Fan-in node '${node.id}' needs exactly two incoming connections.`);
        }
        if (
          node.type === "join" &&
          inputs.map((edge) => edge.into).sort().join(",") !== "left,right"
        ) {
          throw new Error(`Join '${node.id}' needs one 'left' and one 'right' input slot.`);
        }
      } else if (inputs.length > 1) {
        throw new Error(`Node '${node.id}' has multiple inputs but is not a join or union.`);
      }
    }

    const indegree = new Map(spec.nodes.map((node) => [node.id, incoming.get(node.id).length]));
    const ready = spec.nodes.filter((node) => indegree.get(node.id) === 0).map((node) => node.id);
    const topologicalOrder = [];
    while (ready.length) {
      const id = ready.shift();
      topologicalOrder.push(id);
      for (const edge of outgoing.get(id)) {
        indegree.set(edge.to, indegree.get(edge.to) - 1);
        if (indegree.get(edge.to) === 0) ready.push(edge.to);
      }
    }
    if (topologicalOrder.length !== spec.nodes.length) {
      throw new Error("The graph contains a cycle.");
    }

    const depth = new Map(spec.nodes.map((node) => [node.id, 0]));
    for (const id of topologicalOrder) {
      for (const edge of outgoing.get(id)) {
        depth.set(edge.to, Math.max(depth.get(edge.to), depth.get(id) + 1));
      }
    }
    const columns = new Map();
    for (const id of topologicalOrder) {
      const column = depth.get(id);
      if (!columns.has(column)) columns.set(column, []);
      columns.get(column).push(id);
    }

    const nodeWidth = 136;
    const nodeHeight = 72;
    const xGap = 56;
    const yGap = 32;
    const positions = new Map();
    let maxRows = 1;
    for (const [column, ids] of columns) {
      maxRows = Math.max(maxRows, ids.length);
      ids.forEach((id, row) => {
        positions.set(id, {
          x: 24 + column * (nodeWidth + xGap),
          y: 20 + row * (nodeHeight + yGap),
        });
      });
    }

    return {
      spec,
      nodeById,
      incoming,
      outgoing,
      entries: spec.nodes.filter((node) => incoming.get(node.id).length === 0).map((node) => node.id),
      topologicalOrder,
      positions,
      nodeWidth,
      nodeHeight,
      width: 48 + Math.max(...depth.values()) * (nodeWidth + xGap) + nodeWidth,
      height: 40 + maxRows * (nodeHeight + yGap),
    };
  };

  const cloneTask = (task) => ({ nodeId: task.nodeId, inputs: task.inputs.map((input) => ({ ...input })) });
  const cloneState = (value) => ({
    queue: value.queue.map(cloneTask),
    pending: Object.fromEntries(
      Object.entries(value.pending).map(([id, arrivals]) => [id, arrivals.map((arrival) => ({ ...arrival }))]),
    ),
    arrivedConnections: [...value.arrivedConnections],
    completed: [...value.completed],
    currentNode: value.currentNode,
    currentTask: value.currentTask ? cloneTask(value.currentTask) : null,
    pseudoKey: value.pseudoKey,
    stepLabel: value.stepLabel,
    finished: value.finished,
  });

  const buildTimeline = (info) => {
    const snapshots = [];
    const current = {
      queue: [],
      pending: {},
      arrivedConnections: [],
      completed: [],
      currentNode: null,
      currentTask: null,
      pseudoKey: "frontier",
      stepLabel: "Initialize · enqueue entry nodes with the initial Plan",
      finished: false,
    };
    const record = (key, label, update = () => {}) => {
      update(current);
      current.pseudoKey = key;
      current.stepLabel = label;
      snapshots.push(cloneState(current));
    };

    record("frontier", "Initialize · enqueue entry nodes with the initial Plan", (next) => {
      next.queue = info.entries.map((nodeId) => ({ nodeId, inputs: [] }));
    });

    let processed = 0;
    const maxSteps = info.spec.nodes.length * 4 + info.spec.connections.length * 3;
    while (current.queue.length) {
      if (processed++ > maxSteps) throw new Error("The simulation exceeded its safe step limit.");
      record("loop", "Frontier is not empty · continue traversal");
      const task = current.queue.shift();
      const node = info.nodeById.get(task.nodeId);
      record("pop", `Dequeue · take ${displayName(node)} from the ready queue`, (next) => {
        next.currentNode = node.id;
        next.currentTask = task;
      });
      record("started", `Yield started · ${displayName(node)}`);

      if (isFanIn(node)) {
        const slots = task.inputs.map((input) => input.into || input.from).join(", ");
        record("fan_in", `Fan-in ready · ${displayName(node)} received all inputs: ${slots}`);
      }

      record(
        "forward",
        `${displayName(node)} · ${isFanIn(node) ? "collect inputs, then forward_many()" : isSink(node) ? "sink may persist during forward_streaming()" : "operator.forward() builds/returns a Plan"}`,
        (next) => {
          if (!next.completed.includes(node.id)) next.completed.push(node.id);
        },
      );

      const edges = info.outgoing.get(node.id);
      if (!edges.length) {
        if (!isSink(node)) {
          record("enqueue", `${displayName(node)} has no downstream node · branch ends`, (next) => {
            next.currentTask = null;
          });
        } else {
          current.currentTask = null;
        }
        continue;
      }

      for (const edge of edges) {
        const child = info.nodeById.get(edge.to);
        if (!isFanIn(child)) {
          record("enqueue", `Enqueue · ${displayName(child)} follows ${displayName(node)}`, (next) => {
            next.currentTask = null;
            next.queue.push({
              nodeId: child.id,
              inputs: [{ from: node.id, into: edge.into || null }],
            });
          });
          continue;
        }

        const arrivals = current.pending[child.id] || [];
        const updatedArrivals = [...arrivals, { from: node.id, into: edge.into || null, connectionIndex: edge.index }];
        const required = info.incoming.get(child.id).length;
        const ready = updatedArrivals.length === required;
        const arrivalLabel = edge.into ? `${edge.into}: ${displayName(node)}` : displayName(node);
        record(
          "fan_in",
          ready
            ? `Fan-in ready · ${displayName(child)} received ${required}/${required} inputs`
            : `Fan-in waiting · ${displayName(child)} received ${updatedArrivals.length}/${required} (${arrivalLabel})`,
          (next) => {
            next.currentTask = null;
            next.currentNode = child.id;
            next.pending[child.id] = updatedArrivals;
            next.arrivedConnections.push(edge.index);
          },
        );

        if (ready) {
          const orderedInputs = [...updatedArrivals].sort((a, b) =>
            String(a.into || a.from).localeCompare(String(b.into || b.from)),
          );
          record("enqueue", `Enqueue · all inputs are ready for ${displayName(child)}`, (next) => {
            delete next.pending[child.id];
            next.queue.push({ nodeId: child.id, inputs: orderedInputs });
          });
        }
      }
    }

    record("complete", "Traversal exhausted · no more Plans are ready", (next) => {
      next.currentNode = null;
      next.currentTask = null;
      next.finished = true;
    });
    return snapshots;
  };

  const nodeMetadata = (node, currentState) => {
    const inputs = currentState.currentTask?.nodeId === node.id ? currentState.currentTask.inputs : [];
    const params = JSON.stringify(node.params || {});
    const statusText = currentState.pending[node.id]
      ? `Waiting for ${currentState.pending[node.id].length}/${graphInfo.incoming.get(node.id).length} inputs`
      : currentState.completed.includes(node.id)
        ? "Completed"
        : currentState.queue.some((task) => task.nodeId === node.id)
          ? "Queued"
          : currentState.currentNode === node.id
            ? "Running"
            : "Pending";
    return [
      `Node: ${displayName(node)}`,
      `ID: ${node.id}`,
      `Type: ${node.type}`,
      `Params: ${params}`,
      `Inputs: ${inputs.map((input) => `${input.into || "in"} <- ${input.from}`).join(", ") || "none"}`,
      `Status: ${statusText}`,
    ].join("\n");
  };

  const renderTask = (task, currentState, inFlight = false) => {
    const node = graphInfo.nodeById.get(task.nodeId);
    const inputs = task.inputs.map((input) => `${input.into || "in"} <- ${input.from}`).join(", ") || "entry";
    const details = `${nodeMetadata(node, currentState)}\nPlan inputs: ${inputs}`;
    return `<div class="execute-token${inFlight ? " in-flight" : ""}" data-item="${escapeHtml(node.id)}" data-tooltip="${escapeHtml(details)}" tabindex="0" aria-label="${escapeHtml(`${displayName(node)}. ${details}`)}">
      <b>${escapeHtml(displayName(node))}</b><small>${escapeHtml(node.type)}</small>
    </div>`;
  };

  const renderQueue = () => {
    const current = state.currentTask && state.currentNode === state.currentTask.nodeId
      ? renderTask(state.currentTask, state, true)
      : '<p class="execute-empty">No node is currently executing.</p>';
    const ready = state.queue.length
      ? state.queue.map((task) => renderTask(task, state)).join("")
      : '<p class="execute-empty">Ready queue is empty.</p>';
    const pending = Object.entries(state.pending)
      .map(([id, arrivals]) => {
        const node = graphInfo.nodeById.get(id);
        const expected = graphInfo.incoming.get(id).length;
        const details = nodeMetadata(node, state);
        const received = arrivals
          .map((arrival) => `${arrival.into || "input"}: ${displayName(graphInfo.nodeById.get(arrival.from))}`)
          .join(", ");
        return `<div class="fanin-card" data-tooltip="${escapeHtml(details)}" tabindex="0">
          <b>${escapeHtml(displayName(node))}</b>
          <span>${arrivals.length}/${expected} inputs</span>
          <small>${escapeHtml(received)}</small>
        </div>`;
      })
      .join("") || '<p class="execute-empty">No fan-in node is waiting.</p>';

    return `<div class="queue-layout">
      <section class="queue-column">
        <h3>Ready queue <span>${state.queue.length}</span></h3>
        <div class="queue-items">${ready}</div>
      </section>
      <section class="queue-column">
        <h3>In flight <span>${state.currentTask ? 1 : 0}</span></h3>
        <div class="queue-items">${current}</div>
      </section>
      <section class="queue-column fanin-column">
        <h3>Fan-in inbox <span>${Object.keys(state.pending).length}</span></h3>
        <div class="queue-items">${pending}</div>
      </section>
    </div>`;
  };

  const graphNodeState = (node) => {
    const pending = state.pending[node.id];
    if (pending) return { className: "waiting", badge: `WAIT ${pending.length}/${graphInfo.incoming.get(node.id).length}` };
    if (state.currentNode === node.id && state.pseudoKey !== "enqueue") return { className: "current", badge: "RUNNING" };
    if (state.completed.includes(node.id)) return { className: "done", badge: "DONE" };
    if (state.queue.some((task) => task.nodeId === node.id)) return { className: "queued", badge: "QUEUED" };
    return { className: "", badge: "" };
  };

  const graphNameLines = (name) => {
    const lines = [""];
    for (const word of name.split(/\s+/)) {
      const last = lines.length - 1;
      const candidate = lines[last] ? `${lines[last]} ${word}` : word;
      if (candidate.length <= 14) {
        lines[last] = candidate;
      } else if (lines.length === 1) {
        lines.push(word);
      } else {
        lines[1] = `${lines[1].slice(0, 13)}…`;
        break;
      }
    }
    return lines.map((line) => (line.length > 14 ? `${line.slice(0, 13)}…` : line));
  };

  const renderGraph = () => {
    const { spec, positions, nodeWidth, nodeHeight, width, height, outgoing } = graphInfo;
    const edgeLabels = [];
    let svg = `<svg class="execution-graph-svg" viewBox="0 0 ${width} ${height}" role="img" aria-label="Pipeline execution graph" width="${width}" height="${height}">
      <defs><marker id="execution-arrow" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="7" markerHeight="7" orient="auto"><path d="M1 1L9 5L1 9z" fill="#66706a"/></marker></defs>`;

    for (const edge of spec.connections.map((connection, index) => ({ ...connection, index }))) {
      const from = positions.get(edge.from);
      const to = positions.get(edge.to);
      const x1 = from.x + nodeWidth;
      const y1 = from.y + nodeHeight / 2;
      const x2 = to.x;
      const y2 = to.y + nodeHeight / 2;
      const mid = (x1 + x2) / 2;
      const arrived = state.arrivedConnections.includes(edge.index);
      svg += `<path class="execution-edge${arrived ? " arrived" : ""}" d="M${x1} ${y1} C${mid} ${y1}, ${mid} ${y2}, ${x2 - 4} ${y2}" marker-end="url(#execution-arrow)"/>`;
      if (edge.into) {
        const labelY = y1 === y2 ? y1 - 8 : (y1 + y2) / 2 + (y2 < y1 ? 8 : -8);
        const labelWidth = edge.into.length * 6 + 4;
        edgeLabels.push(`<g class="execution-edge-label-group" transform="translate(${mid} ${labelY})">
          <rect x="${-labelWidth / 2}" y="-11" width="${labelWidth}" height="15" rx="3"/>
          <text class="execution-edge-label" text-anchor="middle">${escapeHtml(edge.into)}</text>
        </g>`);
      }
    }

    for (const id of graphInfo.topologicalOrder) {
      const node = graphInfo.nodeById.get(id);
      const point = positions.get(id);
      const display = displayName(node);
      const nameLines = graphNameLines(display);
      const typeLabel = node.type.length > 17 ? `${node.type.slice(0, 16)}…` : node.type;
      const nodeState = graphNodeState(node);
      const tooltipText = nodeMetadata(node, state);
      svg += `<g class="execution-node ${nodeState.className}" transform="translate(${point.x} ${point.y})" data-node-id="${escapeHtml(id)}" data-tooltip="${escapeHtml(tooltipText)}" tabindex="0">
        <title>${escapeHtml(display)} · ${escapeHtml(node.type)}</title>
        <rect class="execution-node-shadow" x="3" y="3" width="${nodeWidth}" height="${nodeHeight}" rx="9"/>
        <rect class="execution-node-box" width="${nodeWidth}" height="${nodeHeight}" rx="9"/>
        <text class="execution-node-name" x="${nodeWidth / 2}" y="${nameLines.length > 1 ? 21 : 29}" text-anchor="middle">${nameLines.map((line, index) => `<tspan x="${nodeWidth / 2}" dy="${index ? 14 : 0}">${escapeHtml(line)}</tspan>`).join("")}</text>
        <text class="execution-node-type" x="${nodeWidth / 2}" y="51" text-anchor="middle">${escapeHtml(typeLabel)}</text>
        <text class="execution-node-status" x="${nodeWidth / 2}" y="66" text-anchor="middle">${escapeHtml(nodeState.badge)}</text>
      </g>`;
    }
    svg += edgeLabels.join("");
    svg += "</svg>";
    return `<div class="graph-canvas">${svg}</div>`;
  };

  const render = () => {
    if (!graphInfo || !state) return;
    clearHover();
    view.innerHTML = viewMode === "graph" ? renderGraph() : renderQueue();
    viewButtons.forEach((button) => {
      const selected = button.dataset.executionView === viewMode;
      button.classList.toggle("on", selected);
      button.setAttribute("aria-pressed", String(selected));
    });
    backButton.disabled = cursor <= 0;
    nextButton.disabled = cursor >= snapshots.length - 1;
  };

  const variableDetails = (name) => {
    if (!graphInfo || !state) return "Load a valid spec to inspect this value.";
    const current = graphInfo.nodeById.get(state.currentNode);
    const next = current ? graphInfo.outgoing.get(current.id).map((edge) => displayName(graphInfo.nodeById.get(edge.to))) : [];
    const queueContents = state.queue
      .map((task) => displayName(graphInfo.nodeById.get(task.nodeId)))
      .join(", ") || "empty";
    const params = state.currentTask
      ? JSON.stringify(graphInfo.nodeById.get(state.currentTask.nodeId).params || {})
      : "{}";
    const values = {
      spec: `Nodes: ${graphInfo.spec.nodes.length}\nConnections: ${graphInfo.spec.connections.length}\nEntry nodes: ${graphInfo.entries.join(", ")}`,
      graph: `Topological order: ${graphInfo.topologicalOrder.map((id) => displayName(graphInfo.nodeById.get(id))).join(" -> ")}\nGraph is acyclic: true`,
      frontier: `Ready queue: [${queueContents}]\nWaiting fan-in nodes: [${Object.keys(state.pending).map((id) => displayName(graphInfo.nodeById.get(id))).join(", ") || "none"}]`,
      node: current ? `${displayName(current)} (${current.id})\nType: ${current.type}` : "No active node",
      plan: state.currentTask
        ? `Node: ${displayName(graphInfo.nodeById.get(state.currentTask.nodeId))}\nInputs: ${state.currentTask.inputs.map((input) => `${input.into || "in"} <- ${input.from}`).join(", ") || "entry"}\nParams: ${params}`
        : "No Plan is in flight",
      plans: current && isFanIn(current)
        ? `Fan-in inputs: ${state.currentTask?.inputs.map((input) => `${input.into || "in"} <- ${input.from}`).join(", ") || "waiting for all upstream Plans"}`
        : `Pending arrivals: ${Object.entries(state.pending).map(([id, inputs]) => `${id}: ${inputs.length}/${graphInfo.incoming.get(id).length}`).join(", ") || "none"}`,
      result: current ? `Produced by: ${displayName(current)}\nData: LazyFrame (visual simulation; no dataset is computed)` : "No output Plan yet",
      next_ids: `Downstream node ids: [${current ? graphInfo.outgoing.get(current.id).map((edge) => edge.to).join(", ") : ""}]`,
      is_sink: `node.is_sink = ${current ? isSink(current) : "unknown"}`,
      is_fan_in: `node.fan_in = ${current ? isFanIn(current) : "unknown"}`,
    };
    return values[name] || "No value available.";
  };

  const tooltipCategory = (label) => {
    const key = label.trim().toLowerCase();
    if (["node", "id", "produced by", "downstream node ids"].includes(key)) return "identity";
    if (key === "type") return "type";
    if (["params", "data"].includes(key)) return "data";
    if (
      [
        "inputs",
        "plan inputs",
        "fan-in inputs",
        "pending arrivals",
        "ready queue",
        "waiting fan-in nodes",
      ].includes(key)
    ) return "flow";
    if (["status", "graph is acyclic"].includes(key)) return "status";
    if (["topological order", "nodes", "connections", "entry nodes"].includes(key)) return "structure";
    if (["node.is_sink", "node.fan_in"].includes(key)) return "condition";
    return "meta";
  };

  const renderTooltipDetails = (details) =>
    String(details || "")
      .split("\n")
      .map((line) => {
        const sep = line.search(/[:=]/);
        if (sep < 1) return `<span class="execute-tooltip-line">${escapeHtml(line)}</span>`;
        const label = line.slice(0, sep).trimEnd();
        const value = line.slice(sep + 1).trimStart();
        const category = tooltipCategory(label);
        return `<span class="execute-tooltip-row" data-kind="${category}">
          <span class="execute-tooltip-key">${escapeHtml(label)}</span>
          <span class="execute-tooltip-value">${escapeHtml(value)}</span>
        </span>`;
      })
      .join("");

  const clearHover = () => {
    document.querySelectorAll(".pseudo-var.hovered, .pseudo-var.related-hover, [data-tooltip].hovered, [data-tooltip].related-hover")
      .forEach((item) => item.classList.remove("hovered", "related-hover"));
    tooltip.hidden = true;
  };

  const showTooltip = (target) => {
    clearHover();
    const variable = target.dataset.var;
    const item = target.dataset.item;
    const title = variable || item || target.querySelector?.(".execution-node-name")?.textContent || target.textContent.trim();
    const details = variable ? variableDetails(variable) : target.dataset.tooltip;
    const titleKind = variable ? "variable" : item ? "queue-item" : "node";
    tooltip.innerHTML = `<b class="execute-tooltip-title" data-kind="${titleKind}">${escapeHtml(title)}</b>${renderTooltipDetails(details)}`;
    tooltip.hidden = false;
    target.classList.add("hovered");

    if (variable) {
      document.querySelectorAll(".pseudo-var").forEach((other) => {
        if (other.dataset.var === variable && other !== target) other.classList.add("related-hover");
      });
    } else if (item) {
      view.querySelectorAll("[data-item]").forEach((other) => {
        if (other.dataset.item === item && other !== target) other.classList.add("related-hover");
      });
    }

    const bounds = target.getBoundingClientRect();
    const tipBounds = tooltip.getBoundingClientRect();
    const left = Math.max(12, Math.min(bounds.left, window.innerWidth - tipBounds.width - 12));
    let top = bounds.bottom + 8;
    if (top + tipBounds.height > window.innerHeight - 12) top = bounds.top - tipBounds.height - 8;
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

  const stop = (label) => {
    running = false;
    if (timer) window.clearInterval(timer);
    timer = null;
    status.textContent = label;
    setRunLabel(label === "Paused" ? "Resume" : label === "Completed" ? "Run again" : "Run");
  };

  const currentSpecIsDirty = () => editor.value !== appliedSpecText;

  const loadSpec = () => {
    stop("Ready");
    try {
      const spec = JSON.parse(editor.value);
      const info = validateSpec(spec);
      const timeline = buildTimeline(info);
      graphInfo = info;
      snapshots = timeline;
      cursor = 0;
      state = cloneState(snapshots[0]);
      appliedSpecText = editor.value;
      specMessage.textContent = `Loaded ${spec.nodes.length} nodes and ${spec.connections.length} connections.`;
      specMessage.dataset.state = "ok";
      status.textContent = "Spec loaded";
      setPseudoStep(state.pseudoKey, state.stepLabel);
      render();
      return true;
    } catch (error) {
      specMessage.textContent = error instanceof Error ? error.message : "Could not load this spec.";
      specMessage.dataset.state = "error";
      status.textContent = "Invalid spec";
      return false;
    }
  };

  const stepForward = () => {
    if (currentSpecIsDirty() && !loadSpec()) return;
    if (cursor >= snapshots.length - 1) return;
    cursor += 1;
    state = cloneState(snapshots[cursor]);
    setPseudoStep(state.pseudoKey, state.stepLabel);
    if (state.finished) {
      stop("Completed");
    } else {
      status.textContent = running ? `Running · step ${cursor}` : `Step ${cursor} / ${snapshots.length - 1}`;
    }
    render();
  };

  const stepBack = () => {
    if (currentSpecIsDirty() && !loadSpec()) return;
    if (running) stop("Paused");
    if (cursor <= 0) return;
    cursor -= 1;
    state = cloneState(snapshots[cursor]);
    setPseudoStep(state.pseudoKey, state.stepLabel);
    status.textContent = `Step ${cursor} / ${snapshots.length - 1}`;
    setRunLabel("Resume");
    render();
  };

  const run = () => {
    if (running) return;
    if (currentSpecIsDirty() && !loadSpec()) return;
    if (state.finished) {
      cursor = 0;
      state = cloneState(snapshots[0]);
      setPseudoStep(state.pseudoKey, state.stepLabel);
      render();
    }
    running = true;
    setRunLabel("Running");
    status.textContent = `Running · step ${cursor}`;
    timer = window.setInterval(stepForward, 850);
  };

  const reset = () => {
    if (currentSpecIsDirty()) {
      loadSpec();
      return;
    }
    stop("Ready");
    cursor = 0;
    state = cloneState(snapshots[0]);
    setPseudoStep(state.pseudoKey, state.stepLabel);
    status.textContent = "Ready";
    render();
  };

  viewButtons.forEach((button) => {
    button.addEventListener("click", () => {
      viewMode = button.dataset.executionView;
      render();
    });
  });
  applyButton.addEventListener("click", loadSpec);
  runButton.addEventListener("click", run);
  pauseButton.addEventListener("click", () => {
    if (running) stop("Paused");
  });
  backButton.addEventListener("click", stepBack);
  nextButton.addEventListener("click", () => {
    if (running) stop("Paused");
    stepForward();
    if (!state.finished) setRunLabel("Resume");
  });
  resetButton.addEventListener("click", reset);
  editor.addEventListener("input", () => {
    specMessage.textContent = "Spec edited. Load it or press Run to apply changes.";
    specMessage.dataset.state = "dirty";
    if (running) stop("Paused");
  });

  bindHover(view);
  bindHover(document.querySelector(".execute-pseudocode"));
  editor.value = JSON.stringify(sampleSpec, null, 2);
  loadSpec();
})();
