// Shared kit for the full-page microfrontends (Kafka, Spark, Delta Lake, Reports, Reliability).
// A page is a web component with its own shadow root. It gets data only through load(), and
// links to other pages only through #hash routes, so each page can ship and fail on its own.
import {NS, esc, nf, BASE_CSS} from "./ns-ui.js";
export {NS, esc, nf};

const cache = {};
export const load = (name) => (cache[name] ??= fetch(`data/${name}.json`).then((r) => {
  if (!r.ok) throw new Error(`data/${name}.json: ${r.status}`);
  return r.json();
}));

// run clock: seconds since the first upload of the recorded run
export let T0 = null;
export const setT0 = (ms) => { T0 = ms; };
export const rel = (ms) => (ms - T0) / 1000;
export const clock = (ms) => `${nf(rel(ms), 1)} s`;
export const wall = (ms) => new Date(ms).toLocaleTimeString([], {hour: "2-digit", minute: "2-digit", second: "2-digit"});
export const bytes = (b) => b >= 1e6 ? `${nf(b / 1e6, 1)} MB` : b >= 1e3 ? `${nf(b / 1e3, 1)} kB` : `${nf(b)} B`;
export const SERIES = ["var(--s1)", "var(--s2)", "var(--s3)", "var(--s4)"];

export const PAGE_CSS = `
:host{display:block;height:auto}
.wrap{display:grid;gap:22px}
.panel{height:auto}
.head h1{font:800 clamp(30px,4vw,44px)/1.05 var(--display);letter-spacing:-.02em;margin:0;text-wrap:balance}
.head p{margin:8px 0 0;color:var(--ink2);max-width:72ch;font-size:16px}
.head p b{color:var(--ink);font-weight:600}
.grid2{display:grid;grid-template-columns:minmax(0,1.5fr) minmax(0,1fr);gap:22px;align-items:start}
.grid2.even{grid-template-columns:repeat(2,minmax(0,1fr))}
.kpis{display:grid;grid-template-columns:repeat(auto-fit,minmax(140px,1fr));gap:10px}
.kpi{background:var(--well);border:1px solid var(--line);border-radius:16px;padding:12px 14px;box-shadow:inset 0 1px 0 var(--glass-rim)}
.kpi b{display:block;font:800 clamp(22px,2.4vw,30px)/1.1 var(--display);font-variant-numeric:tabular-nums}
.kpi span{font-size:13px;color:var(--ink2)}
h3{font:700 15px var(--display);margin:16px 0 8px}
.tbl{overflow-x:auto;border-radius:14px;border:1px solid var(--line);background:var(--well)}
table{border-collapse:collapse;width:100%;font-size:14px}
th,td{text-align:left;padding:8px 12px;border-bottom:1px solid var(--line);vertical-align:top}
tr:last-child td{border-bottom:0}
th{color:var(--ink2);font-weight:600;font-size:13px;white-space:nowrap}
td.n,th.n{text-align:right;font-variant-numeric:tabular-nums;white-space:nowrap}
code,.mono{font:13px/1.45 ui-monospace,SFMono-Regular,Menlo,monospace;overflow-wrap:anywhere}
pre{margin:0;padding:12px 14px;border-radius:12px;background:var(--well);overflow:auto;max-height:340px;font:12.5px/1.5 ui-monospace,SFMono-Regular,Menlo,monospace;white-space:pre-wrap;overflow-wrap:anywhere}
a{color:var(--cyan)}
a:focus-visible,button:focus-visible,select:focus-visible,input:focus-visible,[tabindex]:focus-visible{outline:2px solid var(--cyan);outline-offset:2px}
.ctl{display:flex;flex-wrap:wrap;gap:8px;align-items:center;margin:0 0 12px}
.ctl label{font-size:13px;color:var(--ink2)}
select,input[type=search]{font:500 16px var(--display);color:var(--ink);background:var(--panel);border:1px solid var(--line);border-radius:12px;min-height:44px;padding:0 12px}
input[type=search]{flex:1 1 220px}
button.pill{font:600 14px var(--display);color:var(--ink);background:var(--panel);border:1px solid var(--line);border-radius:999px;min-height:44px;padding:0 16px;cursor:pointer}
button.pill:disabled{opacity:.4;cursor:default}
button.pill[aria-pressed=true]{background:var(--ink);color:var(--env);border-color:var(--ink)}
.legend{display:flex;flex-wrap:wrap;gap:6px 16px;font-size:13px;color:var(--ink2);margin:0 0 6px}
.legend i{display:inline-block;width:12px;height:12px;border-radius:4px;margin-right:6px;vertical-align:-1px}
.chart{position:relative;height:260px}
.chart>svg{position:absolute;inset:0;width:100%;height:100%;overflow:visible}
.chart text{fill:var(--ink2);font:12px var(--display)}
.chart .lbl{fill:var(--ink);font-weight:600}
.chart .grid{stroke:var(--line)}
.chart .x{stroke:var(--ink2);stroke-opacity:.5}
.tip{position:absolute;z-index:5;pointer-events:none;background:var(--tipbg);color:var(--ink);border:1px solid var(--glass-edge);border-radius:8px;padding:8px 10px;font-size:13px;min-width:140px;box-shadow:0 6px 18px -8px rgba(0,0,0,.25);display:none;white-space:nowrap}
.tip b{font-weight:600}
.tip i{display:inline-block;width:10px;height:10px;border-radius:3px;margin-right:6px}
.ok{color:var(--good);font-weight:600}.no{color:var(--bad);font-weight:600}
.pill-s{display:inline-block;font-size:12px;font-weight:600;padding:2px 9px;border-radius:999px;background:var(--well);white-space:nowrap}
.note{font-size:13px;color:var(--ink2);margin:10px 0 0}
@media (max-width:900px){.grid2,.grid2.even{grid-template-columns:minmax(0,1fr)}}
@media (max-width:600px){table{font-size:13px}.stack thead{display:none}.stack tr{display:grid;padding:8px 0;border-bottom:1px solid var(--line)}.stack td{display:flow-root;border:0;padding:3px 12px 3px 8.5em;text-align:left}.stack td::before{content:attr(data-l);float:left;width:7.5em;margin-left:-8em;color:var(--ink2)}.stack td:empty{display:none}}
`;

// label .stack table cells with their column heading (for the phone layout)
export function labelStack(root) {
  for (const t of root.querySelectorAll("table.stack")) {
    const heads = [...t.tHead.rows[0].cells].map((c) => c.textContent);
    for (const r of t.tBodies[0].rows) [...r.cells].forEach((c, i) => { c.dataset.l = heads[i] || ""; });
  }
}

export class Page extends HTMLElement {
  constructor() { super(); this.root = this.attachShadow({mode: "open"}); }
  connectedCallback() {
    this.root.innerHTML = `<style>${BASE_CSS}${PAGE_CSS}${this.css || ""}</style><div class="wrap"><p class="muted">Loading…</p></div>`;
    this.$ = (s) => this.root.querySelector(s);
    this.$$ = (s) => [...this.root.querySelectorAll(s)];
    Promise.all((this.needs || []).map(load)).then((d) => {
      this.d = Object.fromEntries((this.needs || []).map((n, i) => [n, d[i]]));
      this.$(".wrap").innerHTML = this.template();
      labelStack(this.root);
      this.mount?.();
      this.route?.(this.dataset.route || "");
    }).catch((e) => { this.$(".wrap").innerHTML = `<p class="no">This page could not load its data (${esc(e.message)}). The other pages keep working.</p>`; });
  }
  set routeArg(r) { this.dataset.route = r; if (this.d) this.route?.(r); }
  glass(inner, cls = "") { return `<section class="panel ${cls}">${inner}</section>`; }
}

// ---------- charts: drawn at real pixel size, redrawn on resize, with a hover layer ----------
function tipAt(tip, host, x, y, html) {
  tip.innerHTML = html; tip.style.display = "block";
  const w = tip.offsetWidth, W = host.clientWidth;
  tip.style.left = `${Math.max(0, Math.min(W - w, x + 14))}px`; tip.style.top = `${Math.max(0, y - 10)}px`;
}
function ticks(max, n = 4) {
  if (max <= 0) return [0, 1];
  const raw = max / n, p = 10 ** Math.floor(Math.log10(raw)), step = [1, 2, 2.5, 5, 10].map((k) => k * p).find((s) => s >= raw);
  const out = []; for (let v = 0; v <= max + step * 0.001; v += step) out.push(+v.toFixed(6));
  if (out[out.length - 1] < max) out.push(+(out[out.length - 1] + step).toFixed(6));
  return out;
}

// series: [{name, color, pts: [[x, y], ...]}] sharing one x grid; step lines, end labels, crosshair tooltip
export function lineChart(host, {series, xFmt = (x) => x, yName = "", xName = ""}) {
  host.innerHTML = `<svg></svg><div class="tip"></div>`;
  const svg = host.querySelector("svg"), tip = host.querySelector(".tip");
  const xs = series[0].pts.map((p) => p[0]);
  const draw = () => {
    const W = host.clientWidth, H = host.clientHeight, narrow = W < 520;
    if (W < 60 || H < 60) return;
    const L = 40, R = narrow ? 12 : 96, T = 10, B = 30, iw = W - L - R, ih = H - T - B;
    const xmax = xs[xs.length - 1] || 1, ymax = Math.max(1, ...series.flatMap((s) => s.pts.map((p) => p[1])));
    const yt = ticks(ymax), top = yt[yt.length - 1];
    const X = (x) => L + x / xmax * iw, Y = (y) => T + ih - y / top * ih;
    let g = yt.map((v) => `<line class="grid" x1="${L}" x2="${L + iw}" y1="${Y(v)}" y2="${Y(v)}"/><text x="${L - 8}" y="${Y(v) + 4}" text-anchor="end">${nf(v)}</text>`).join("");
    const xt = ticks(xmax, narrow ? 3 : 6).filter((v) => v <= xmax);
    g += xt.map((v) => `<text x="${X(v)}" y="${H - 8}" text-anchor="middle">${esc(xFmt(v))}</text>`).join("");
    g += series.map((s) => {
      let d = ""; s.pts.forEach(([x, y], i) => { d += i ? `H${X(x)}V${Y(y)}` : `M${X(x)},${Y(y)}`; });
      return `<path d="${d}" fill="none" stroke="${s.color}" stroke-width="2" stroke-linejoin="round"/>`;
    }).join("");
    if (!narrow) {  // direct labels at the line ends, pushed apart so they never overlap
      const ends = series.map((s) => ({s, y: Y(s.pts[s.pts.length - 1][1])})).sort((a, b) => a.y - b.y);
      for (let i = 1; i < ends.length; i++) ends[i].y = Math.max(ends[i].y, ends[i - 1].y + 15);
      for (let i = ends.length - 1; i >= 0; i--) ends[i].y = Math.min(ends[i].y, i === ends.length - 1 ? T + ih : ends[i + 1].y - 15);
      g += ends.map(({s, y}) => `<text class="lbl" x="${L + iw + 8}" y="${y + 4}">${esc(s.name)}</text>`).join("");
    }
    g += `<line class="x cross" x1="0" x2="0" y1="${T}" y2="${T + ih}" style="display:none"/>`;
    g += `<rect x="${L}" y="${T}" width="${iw}" height="${ih}" fill="transparent" class="hit"/>`;
    svg.innerHTML = g;
    const cross = svg.querySelector(".cross");
    svg.querySelector(".hit").onpointermove = (ev) => {
      const bx = svg.getBoundingClientRect(), mx = ev.clientX - bx.left;
      const xv = (mx - L) / iw * xmax; let i = 0;
      while (i < xs.length - 1 && xs[i + 1] <= xv) i++;
      cross.setAttribute("x1", X(xs[i])); cross.setAttribute("x2", X(xs[i])); cross.style.display = "";
      tipAt(tip, host, mx, ev.clientY - bx.top, `<b>${esc(xFmt(xs[i]))}${xName ? " " + esc(xName) : ""}</b>` +
        series.map((s) => `<div><i style="background:${s.color}"></i>${esc(s.name)}: ${nf(s.pts[i][1])}${yName ? " " + esc(yName) : ""}</div>`).join(""));
    };
    svg.querySelector(".hit").onpointerleave = () => { tip.style.display = "none"; cross.style.display = "none"; };
  };
  const ro = new ResizeObserver(draw); ro.observe(host);
}

// stacked bars: cats [{key, name, color}], rows [{x: label, tip: html, [key]: value}]
export function barChart(host, {cats, rows, onPick}) {
  host.innerHTML = `<svg></svg><div class="tip"></div>`;
  const svg = host.querySelector("svg"), tip = host.querySelector(".tip");
  const draw = () => {
    const W = host.clientWidth, H = host.clientHeight, narrow = W < 520;
    if (W < 60 || H < 60) return;
    const L = 40, R = 8, T = 10, B = 30, iw = W - L - R, ih = H - T - B;
    const ymax = Math.max(1, ...rows.map((r) => cats.reduce((s, c) => s + (r[c.key] || 0), 0)));
    const yt = ticks(ymax), top = yt[yt.length - 1], bw = iw / rows.length, w = Math.max(3, Math.min(36, bw * 0.7));
    const Y = (y) => T + ih - y / top * ih;
    let g = yt.map((v) => `<line class="grid" x1="${L}" x2="${L + iw}" y1="${Y(v)}" y2="${Y(v)}"/><text x="${L - 8}" y="${Y(v) + 4}" text-anchor="end">${nf(v)}</text>`).join("");
    rows.forEach((r, i) => {
      const cx = L + bw * (i + .5); let acc = 0;
      cats.forEach((c) => {
        const v = r[c.key] || 0; if (!v) return;
        const y1 = Y(acc + v), y0 = Y(acc), h = Math.max(1, y0 - y1 - 2); acc += v;
        g += `<rect x="${cx - w / 2}" y="${y1}" width="${w}" height="${h}" rx="${Math.min(4, w / 3)}" fill="${c.color}"/>`;
      });
      if (!narrow || i % 2 === 0) g += `<text x="${cx}" y="${H - 8}" text-anchor="middle">${esc(r.x)}</text>`;
      g += `<rect class="hit" data-i="${i}" x="${cx - bw / 2}" y="${T}" width="${bw}" height="${ih}" fill="transparent" style="cursor:${onPick ? "pointer" : "default"}"/>`;
    });
    svg.innerHTML = g;
    for (const h of svg.querySelectorAll(".hit")) {
      const r = rows[+h.dataset.i];
      h.onpointermove = (ev) => { const bx = svg.getBoundingClientRect(); tipAt(tip, host, ev.clientX - bx.left, ev.clientY - bx.top, r.tip); };
      h.onpointerleave = () => { tip.style.display = "none"; };
      if (onPick) h.onclick = () => onPick(+h.dataset.i);
    }
  };
  const ro = new ResizeObserver(draw); ro.observe(host);
}

export const legend = (cats) => `<div class="legend">${cats.map((c) => `<span><i style="background:${c.color}"></i>${esc(c.name)}</span>`).join("")}</div>`;
