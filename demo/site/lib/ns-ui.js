// Shared UI kit for the NeuroStream microfrontends (the one package every module may import).
// Contract with the shell: window.NS = { bus, data, scans, emit }.
//   bus events: "ev" {type: upload|validated|dead|gen_start|gen_end, e, t, instant, speed, sim}
//               "tick" {t, instant}   "reset" {}   "cmd" (module -> shell) {type: "upload", pick, fault}
export const NS = window.NS;

export const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({"&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;"}[c]));
export const nf = (x, d = 0) => (x == null || Number.isNaN(x)) ? "–" : Number(x).toLocaleString(undefined, {maximumFractionDigits: d, minimumFractionDigits: d});
export const secs = (s) => s == null ? "–" : `${nf(s, s < 10 ? 1 : 0)} s`;
export const TASK = {"coco-caption": "Describe the scene", "coco-caption-previous": "Describe the previous scene",
                     "coco-qa": "Short answer", "a-okvqa": "Multiple choice"};
export const REASON = {bad_format: "Malformed request", unknown_task: "Unknown draft type", unsupported_model: "Model not served",
                       scan_not_found: "Scan not in storage", unknown_item: "Item not in catalog", scan_file_missing: "Scan file missing",
                       scan_checksum_mismatch: "Scan checksum mismatch", too_many_retries: "Failed three times",
                       not_diagnostic: "Rejected by the reviewer", rejected_by_reviewer: "Rejected by the reviewer"};
export const who = (e) => e.subject ? `Subject ${e.subject} · ${String(e.sample || "").replace("sample", "#").replace(/#0+/, "#")}` : "Unreadable upload";

// diverging blue <-> red with a neutral midpoint, for voxel responses
const NEG = [23, 87, 172], POS = [198, 47, 48];
function mid() { return getComputedStyle(document.documentElement).getPropertyValue("--heat-mid").trim() || "#e9eeed"; }
function rgb(hex) { const m = hex.match(/\w\w/g); return m ? m.map((h) => parseInt(h, 16)) : [233, 238, 237]; }
export function heatColor(v, lim, midRGB) {
  const u = Math.max(-1, Math.min(1, v / lim)), end = u < 0 ? NEG : POS, a = Math.abs(u) ** 0.8;
  return `rgb(${midRGB.map((c, i) => Math.round(c + (end[i] - c) * a)).join(",")})`;
}
let LIM = null;
export function heatLimit() {
  if (LIM) return LIM;
  const all = Object.values(NS.scans).flat().map(Math.abs).sort((a, b) => a - b);
  return (LIM = all[Math.floor(all.length * 0.98)] || 1);
}
export function heatSVG(key, label) {
  const v = NS.scans[key], [R, C] = NS.data.meta.grid;
  if (!v) return `<div class="heat-empty">No scan</div>`;
  const lim = heatLimit(), m = rgb(mid().startsWith("#") ? mid() : "#e9eeed");
  let cells = "";
  for (let i = 0; i < v.length; i++) cells += `<rect x="${i % C}" y="${Math.floor(i / C)}" width=".92" height=".92" rx=".18" fill="${heatColor(v[i], lim, m)}"/>`;
  return `<svg class="heat" viewBox="0 0 ${C} ${R}" preserveAspectRatio="none" role="img" aria-label="${esc(label || "voxel responses")}">${cells}</svg>`;
}

export const BASE_CSS = `
:host{display:block;height:100%;color:var(--ink);font:15px/1.45 "Schibsted Grotesk",system-ui,sans-serif}
*{box-sizing:border-box;min-width:0}
.panel{position:relative;height:100%;border-radius:22px;padding:18px 20px 20px;overflow:hidden;
  background:linear-gradient(155deg,var(--glass-hi),var(--glass-lo));border:1px solid var(--glass-edge);
  box-shadow:inset 0 1px 0 var(--glass-rim),0 1px 2px var(--shadow),0 26px 50px -30px var(--shadow),0 70px 110px -70px var(--shadow);
  -webkit-backdrop-filter:blur(28px) saturate(170%);backdrop-filter:blur(28px) saturate(170%);
  transform:perspective(1600px) rotateX(var(--rx,0deg)) rotateY(var(--ry,0deg));transition:transform .6s cubic-bezier(.2,.7,.2,1)}
.panel::before{content:"";position:absolute;inset:0;border-radius:inherit;pointer-events:none;
  background:radial-gradient(520px circle at var(--mx,20%) var(--my,-30%),var(--sheen),transparent 45%)}
.panel>*{position:relative}
@media (prefers-reduced-motion:reduce){.panel{transition:none}}
h2{font:700 17px/1.2 var(--display);letter-spacing:-.01em;margin:0}
.sub{color:var(--ink2);font-size:13px;margin:2px 0 12px}
.row{display:flex;flex-wrap:wrap;gap:8px;align-items:center}
.chip{display:inline-flex;align-items:center;gap:6px;font-size:13px;font-weight:500;padding:3px 10px;border-radius:999px;background:var(--well);border:1px solid var(--line);white-space:nowrap}
.chip.good{color:var(--good)} .chip.bad{color:var(--bad)} .chip.hot{background:var(--em);color:#04140d}
.figs{display:grid;grid-template-columns:repeat(auto-fit,minmax(88px,1fr));gap:8px;margin-bottom:12px}
.fig{background:var(--well);border:1px solid var(--line);border-radius:14px;padding:8px 12px}
.fig b{display:block;font:800 22px/1.15 var(--display);font-variant-numeric:tabular-nums}
.fig span{font-size:13px;color:var(--ink2)}
.list{display:grid;gap:6px;margin:0;padding:0;list-style:none}
.item{background:var(--well);border:1px solid var(--line);border-radius:12px;padding:8px 12px;font-size:13px}
.item b{font-weight:600}
.muted{color:var(--ink2)}
.empty{color:var(--ink2);font-size:13px;padding:10px 2px}
.heat{display:block;width:100%;height:auto;aspect-ratio:2/1;border-radius:6px}
.heat-empty{aspect-ratio:2/1;display:grid;place-items:center;border-radius:12px;background:var(--well);color:var(--ink2);font-size:13px}
@keyframes pop{from{transform:scale(.96);opacity:.2}to{transform:none;opacity:1}}
.new{animation:pop .45s cubic-bezier(.2,.7,.2,1)}
@media (prefers-reduced-motion:reduce){.new{animation:none}}
`;

// Base class: a glass window with its own shadow root that redraws from bus events.
export class GlassPanel extends HTMLElement {
  constructor() { super(); this.root = this.attachShadow({mode: "open"}); }
  connectedCallback() {
    this.root.innerHTML = `<style>${BASE_CSS}${this.css || ""}</style><section class="panel">${this.template()}</section>`;
    this.$ = (s) => this.root.querySelector(s);
    this.reset();
    // apply() updates state; render() redraws. A seek replays history with instant=true and
    // redraws once at the closing tick, so scrubbing stays fast.
    this._ev = (x) => { this.apply(x.detail); if (!x.detail.instant) this.render(x.detail); };
    this._tick = (x) => { this.onTick?.(x.detail); if (x.detail.instant) this.render(); };
    this._reset = () => { this.reset(); this.render(); };
    NS.bus.addEventListener("ev", this._ev); NS.bus.addEventListener("tick", this._tick); NS.bus.addEventListener("reset", this._reset);
    this.mount?.(); this.render();
  }
  disconnectedCallback() {
    NS.bus.removeEventListener("ev", this._ev); NS.bus.removeEventListener("tick", this._tick); NS.bus.removeEventListener("reset", this._reset);
  }
  reset() {}
  apply() {}
  render() {}
}
