"use strict";
const COLORS = {succeeded: "#8fd18f", failed: "#e88", skipped: "#ccc", cancelled: "#e8c070", running: "#8ab4f0"};
const $ = (id) => document.getElementById(id);
const STATIC = window.PIPELOOM_DATA || null;
const SVG = "http://www.w3.org/2000/svg";
let nodes = new Map(), diff = null, cursor = "", current = null;

async function get(path) {
  if (STATIC) return STATIC[path.split("?")[0]] ?? null;
  const r = await fetch(path);
  return r.ok ? r.json() : null;
}
// textContent only: artifact text is data and never becomes markup.
function el(tag, attrs, ...kids) {
  const e = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs || {})) e.setAttribute(k, v);
  e.append(...kids);
  return e;
}
function svg(tag, attrs, ...kids) {
  const e = document.createElementNS(SVG, tag);
  for (const [k, v] of Object.entries(attrs || {})) e.setAttribute(k, v);
  e.append(...kids);
  return e;
}

function layout(list) {
  const depth = new Map(), byId = new Map(list.map((n) => [n.id, n]));
  const d = (n) => {
    if (depth.has(n.id)) return depth.get(n.id);
    let m = 0;
    for (const p of n.parents) if (byId.has(p)) m = Math.max(m, d(byId.get(p)) + 1);
    depth.set(n.id, m);
    return m;
  };
  const rows = new Map(), pos = new Map();
  for (const n of list) {
    const c = d(n), r = rows.get(c) || 0;
    rows.set(c, r + 1);
    pos.set(n.id, {x: 10 + c * 210, y: 10 + r * 50});
  }
  return pos;
}

function drawGraph(g) {
  nodes = new Map(g.nodes.map((n) => [n.id, n]));
  const pos = layout(g.nodes), all = [...pos.values()];
  const root = svg("svg", {width: 220 + Math.max(0, ...all.map((p) => p.x)), height: 60 + Math.max(0, ...all.map((p) => p.y))});
  for (const n of g.nodes) for (const p of n.parents) {
    if (!pos.has(p)) continue;
    const a = pos.get(p), b = pos.get(n.id);
    root.append(svg("line", {x1: a.x + 170, y1: a.y + 18, x2: b.x, y2: b.y + 18, stroke: "#888"}));
  }
  for (const n of g.nodes) {
    const p = pos.get(n.id), mark = diff && (diff.added.includes(n.id) || diff.changed[n.id]);
    const box = svg("g", {class: "node"},
      svg("rect", {x: p.x, y: p.y, width: 170, height: 36, rx: 4, fill: COLORS[n.status] || "#f4f4f4", stroke: mark ? "#c0392b" : "#555", "stroke-width": mark ? 3 : 1}),
      svg("text", {x: p.x + 6, y: p.y + 22}, n.name || n.id));
    box.addEventListener("click", () => select(n));
    root.append(box);
  }
  $("dag").replaceChildren(root);
}

function select(n) {
  const link = (id) => el("li", {}, nodes.has(id) ? nodes.get(id).name : id);
  const list = (title, ids) => [el("h4", {}, title), el("ul", {}, ...ids.map(link))];
  const moved = diff && diff.changed[n.id] ? "changed: " + diff.changed[n.id].join(", ") : "";
  $("side").replaceChildren(el("h3", {}, n.name || n.id), el("div", {}, n.file + ":" + n.line + "  " + n.materialized), el("div", {}, moved),
    ...list("Upstream", n.parents), ...list("Downstream", n.children), el("h4", {}, "Result"), el("pre", {}, JSON.stringify(n.result, null, 2)));
}

async function tail() {
  if (!current) return;
  const r = await get("api/run/" + encodeURIComponent(current) + "/events?cursor=" + encodeURIComponent(cursor));
  if (!r) return;
  const box = $("events");
  for (const e of r.events) box.append((e.ts || "") + " " + e.type + " " + (e.model || "") + " " + (e.level || "") + "\n");
  cursor = r.next;
  box.scrollTop = box.scrollHeight;
}

async function graphOf(runId) {
  return get("api/run/" + encodeURIComponent(runId) + "/graph");
}

async function open(runId) {
  current = runId; cursor = ""; diff = null;
  $("events").textContent = "";
  const g = await graphOf(runId);
  if (g) drawGraph(g);
  $("side").replaceChildren(el("i", {}, "Select a node."));
  await tail();
}

async function main() {
  const runs = (await get("api/runs")) || [];
  $("cmp").append(el("option", {value: ""}, "(none)"));
  for (const r of runs) for (const sel of [$("run"), $("cmp")]) sel.append(el("option", {value: r.run_id}, r.run_id + " " + r.status));
  $("run").addEventListener("change", () => open($("run").value));
  $("cmp").addEventListener("change", async () => {
    const other = $("cmp").value;
    diff = other && !STATIC ? await get("api/diff?a=" + encodeURIComponent(other) + "&b=" + encodeURIComponent(current)) : null;
    const g = await graphOf(current);
    if (g) drawGraph(g);
  });
  if (STATIC) $("cmp").disabled = true;
  if (runs.length) { await open(runs[0].run_id); if (!STATIC) setInterval(tail, 2000); }
  else $("summary").textContent = "No runs found under runs/.";
}
main();
