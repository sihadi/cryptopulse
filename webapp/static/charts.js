// Graphiques SVG sans bibliothèque : l'application fonctionne hors ligne.
import { h, s, day, dayTime, time } from "./dom.js";

const tip = document.getElementById("tip");
function showTip(x, y, lines) {
  tip.replaceChildren(...lines.map((l) => h("div", { class: "num" }, l)));
  tip.hidden = false;
  const r = tip.getBoundingClientRect();
  tip.style.left = `${Math.max(8, Math.min(innerWidth - r.width - 8, x + 14))}px`;
  tip.style.top = `${Math.max(8, y - r.height - 14)}px`;
}
export const hideTip = () => { tip.hidden = true; };

// Le tracé s'interrompt quand une valeur manque : pas de droite entre deux périodes sans données.
function path(points, x, y) {
  let d = "";
  let pen = false;
  for (const [t, v] of points) {
    if (v == null) { pen = false; continue; }
    d += `${pen ? "L" : "M"}${x(t).toFixed(1)} ${y(v).toFixed(1)}`;
    pen = true;
  }
  return d;
}

export function sparkline(points, height) {
  const el = h("div", { class: "spark", "aria-hidden": "true" });
  if (points.length < 2) return el;
  const values = points.map((p) => p[1]);
  const lo = Math.min(...values);
  const hi = Math.max(...values);
  const W = 400;
  const x = (i) => (i / (points.length - 1)) * W;
  const y = (v) => 6 + (1 - (hi === lo ? 0.5 : (v - lo) / (hi - lo))) * (height - 18);
  const line = points.map((p, i) => `${i ? "L" : "M"}${x(i).toFixed(1)} ${y(p[1]).toFixed(1)}`).join("");
  el.append(s("svg", { viewBox: `0 0 ${W} ${height}`, height, preserveAspectRatio: "none" },
    s("path", { d: `${line}L${W} ${height}L0 ${height}Z`, fill: "#11142b", opacity: 0.14 }),
    s("path", { d: line, fill: "none", stroke: "#11142b", "stroke-width": 2.5, "vector-effect": "non-scaling-stroke", "stroke-linejoin": "round" })));
  return el;
}

function ticks(lo, hi, count = 4) {
  const raw = (hi - lo) / count;
  const power = 10 ** Math.floor(Math.log10(raw));
  const step = [1, 2, 2.5, 5, 10].map((m) => m * power).find((v) => v >= raw);
  const out = [];
  for (let v = Math.ceil(lo / step) * step; v <= hi + step / 1e6; v += step) out.push(+v.toPrecision(12));
  return out;
}

export const legend = (items) => h("div", { class: "legend" },
  items.map((i) => h("span", {}, h("i", { class: "dot", style: { "--c": i.color } }), i.name)));

// series : [{ name, color, points: [[date ISO, valeur ou null]] }]
export function lineChart({ series, format, height = 300, bounds, refs = [], label }) {
  const data = series.map((q) => ({ ...q, points: q.points.map(([t, v]) => [Date.parse(t), v]) }));
  const known = data.flatMap((q) => q.points.filter((p) => p[1] != null));
  if (known.length < 2) return h("p", { class: "empty" }, "Pas encore assez de données pour cette courbe.");
  const times = [...new Set(known.map((p) => p[0]))].sort((a, b) => a - b);
  const byTime = data.map((q) => new Map(q.points));
  const t0 = times[0];
  const t1 = Math.max(times.at(-1), t0 + 1);
  let [lo, hi] = bounds ?? [Infinity, -Infinity];
  if (!bounds) {
    for (const [, v] of known) { lo = Math.min(lo, v); hi = Math.max(hi, v); }
    const pad = (hi - lo || Math.abs(hi) || 1) * 0.06;
    lo -= pad;
    hi += pad;
  }
  const long = t1 - t0 > 36 * 36e5;
  const box = h("div", { class: "chart" });

  function draw(W) {
    const [L, R, B] = [58, 8, 26];
    const x = (t) => L + ((t - t0) / (t1 - t0)) * (W - L - R);
    const y = (v) => 8 + (1 - (v - lo) / (hi - lo)) * (height - 8 - B);
    const n = Math.max(2, Math.min(7, Math.floor(W / 130)));
    const cross = s("line", { y1: 8, y2: height - B, stroke: "var(--muted)", visibility: "hidden" });
    const dots = data.map((q) => s("circle", { r: 5, fill: q.color, stroke: "var(--card)", "stroke-width": 2, visibility: "hidden" }));
    const svg = s("svg", { height, viewBox: `0 0 ${W} ${height}`, role: "img", "aria-label": label },
      ticks(lo, hi).map((v) => [
        s("line", { class: "grid", x1: L, x2: W - R, y1: y(v), y2: y(v) }),
        s("text", { x: L - 8, y: y(v) + 4, "text-anchor": "end" }, format(v))]),
      Array.from({ length: n }, (_, i) => t0 + ((i + 0.5) / n) * (t1 - t0))
        .map((t) => s("text", { x: x(t), y: height - 6, "text-anchor": "middle" }, long ? day(t) : time(t))),
      data.map((q) => s("path", { d: path(q.points, x, y), fill: "none", stroke: q.color, "stroke-width": 2.2, "stroke-linejoin": "round", "stroke-linecap": "round" })),
      refs.map((r) => [
        s("line", { x1: L, x2: W - R, y1: y(r.value), y2: y(r.value), stroke: "var(--muted)", "stroke-dasharray": "5 5" }),
        s("text", { class: "ref", x: W - R - 4, y: y(r.value) - 6, "text-anchor": "end" }, r.name)]),
      cross, dots);

    svg.addEventListener("pointermove", (e) => {
      const target = t0 + ((e.clientX - svg.getBoundingClientRect().left - L) / (W - L - R)) * (t1 - t0);
      let a = 0;
      let b = times.length - 1;
      while (b - a > 1) { const m = (a + b) >> 1; if (times[m] < target) a = m; else b = m; }
      const t = target - times[a] < times[b] - target ? times[a] : times[b];
      cross.setAttribute("x1", x(t));
      cross.setAttribute("x2", x(t));
      cross.setAttribute("visibility", "visible");
      const lines = [dayTime(t)];
      data.forEach((q, i) => {
        const v = byTime[i].get(t);
        dots[i].setAttribute("visibility", v == null ? "hidden" : "visible");
        if (v == null) return;
        dots[i].setAttribute("cx", x(t));
        dots[i].setAttribute("cy", y(v));
        lines.push(`${q.name} : ${format(v)}`);
      });
      showTip(e.clientX, e.clientY, lines);
    });
    svg.addEventListener("pointerleave", () => {
      hideTip();
      [cross, ...dots].forEach((d) => d.setAttribute("visibility", "hidden"));
    });
    box.replaceChildren(svg);
  }
  let width = 0;
  new ResizeObserver(() => {
    if (!box.clientWidth || box.clientWidth === width) return;
    width = box.clientWidth;
    draw(width);
  }).observe(box);
  return data.length > 1 ? h("div", {}, legend(series), box) : box;
}

// Barre empilée : le survol et le lecteur d'écran donnent les valeurs.
export function split(parts, format, total) {
  const sum = parts.reduce((a, p) => a + p.value, 0);
  const text = parts.map((p) => `${p.name} : ${format(p.value)}`);
  const el = h("div", { class: "split", role: "img", "aria-label": text.join(", "), style: { width: `${(100 * sum) / (total || sum || 1)}%` } },
    parts.filter((p) => p.value > 0).map((p) => h("i", { style: { "--c": p.color, flex: `${p.value} 0 0` } })));
  el.addEventListener("pointermove", (e) => showTip(e.clientX, e.clientY, text));
  el.addEventListener("pointerleave", hideTip);
  return el;
}

export function bars(items, format) {
  const max = Math.max(...items.map((i) => i.value));
  return h("div", { class: "bars" }, items.map((i) => h("div", { class: "row" },
    h("span", { class: i.strong && "ref" }, i.name),
    h("div", { class: "track" }, h("i", { style: { "--c": i.color, width: `${(100 * i.value) / max}%` } })),
    h("span", { class: "num" }, format(i.value)))));
}
