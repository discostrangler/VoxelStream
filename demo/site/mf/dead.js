import {GlassPanel, esc, nf, REASON, who} from "../lib/ns-ui.js";

class Dead extends GlassPanel {
  get css() { return `
    .bars{display:grid;gap:6px;margin-bottom:12px}
    .b{display:grid;grid-template-columns:minmax(0,9em) minmax(0,1fr) 2.5em;gap:8px;align-items:center;font-size:13px}
    .track{height:10px;border-radius:5px;background:var(--well);overflow:hidden}
    .track i{display:block;height:100%;background:var(--bad);border-radius:0 5px 5px 0}
    .b .num{text-align:right;font-variant-numeric:tabular-nums}
    .item .why{color:var(--bad);font-weight:600}
  `; }
  template() { return `<h2>Dead-letter queue</h2><p class="sub">Nothing disappears silently: each failure keeps its stage and reason</p><div class="bars" id="b"></div><ul class="list" id="l"></ul>`; }
  reset() { this.by = {}; this.recent = []; }
  apply({type, e}) {
    if (type !== "dead") return;
    this.by[e.reason] = (this.by[e.reason] || 0) + 1;
    this.recent.unshift(e); this.recent.length = Math.min(this.recent.length, 3);
  }
  render(d) {
    const rows = Object.entries(this.by).sort((a, b) => b[1] - a[1]), max = Math.max(1, ...rows.map((r) => r[1]));
    this.$("#b").innerHTML = rows.length ? rows.map(([r, n]) => `<div class="b"><span>${esc(REASON[r] || r)}</span><div class="track"><i style="width:${n / max * 100}%"></i></div><span class="num">${nf(n)}</span></div>`).join("")
      : `<p class="empty">Empty so far</p>`;
    this.$("#l").innerHTML = this.recent.map((e, i) => `<li class="item${i === 0 && d ? " new" : ""}"><b>${esc(e.id)}</b> · ${esc(who(e))}<br><span class="why">✗ ${esc(REASON[e.reason] || e.reason)}</span> <span class="muted">at ${esc(e.stage)}</span></li>`).join("");
  }
}
customElements.define("ns-dead", Dead);
