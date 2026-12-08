import {GlassPanel, esc, nf, TASK} from "../lib/ns-ui.js";

class Lake extends GlassPanel {
  get css() { return `
    .scroll{overflow-x:auto;border-radius:14px;background:var(--well)}
    table{border-collapse:collapse;width:100%;font-size:13px}
    th,td{text-align:left;padding:6px 8px;border-bottom:1px solid var(--line);white-space:nowrap}
    th{color:var(--ink2);font-weight:600}
    td.num{text-align:right;font-variant-numeric:tabular-nums}
    tr.new td{background:color-mix(in srgb,var(--coral) 14%,transparent)}
  `; }
  template() { return `<h2>Delta Lake</h2><p class="sub">MERGE on request_id keeps one row per request, however often a draft arrives</p>
    <div class="figs" id="f"></div><div class="scroll"><table><thead><tr><th>request</th><th>type</th><th>worker</th><th class="num">attempt</th></tr></thead><tbody id="r"></tbody></table></div>`; }
  reset() { this.reports = new Map(); this.history = 0; this.dead = 0; this.rows = []; }
  apply({type, e}) {
    if (type === "dead") { this.dead++; return; }
    if (type !== "gen_end") return;
    this.history++;
    if (!this.reports.has(e.id)) { this.reports.set(e.id, e); this.rows.unshift(e); this.rows.length = Math.min(this.rows.length, 5); }
  }
  render(d) {
    this.$("#f").innerHTML = `<div class="fig"><b>${nf(this.reports.size)}</b><span>reports</span></div>
      <div class="fig"><b>${nf(this.history)}</b><span>history rows</span></div>
      <div class="fig"><b>${nf(this.dead)}</b><span>dead letters</span></div>`;
    this.$("#r").innerHTML = this.rows.length ? this.rows.map((e, i) => `<tr class="${i === 0 && d ? "new" : ""}"><td>${esc(e.id)}</td><td>${esc(TASK[e.task] || "")}</td><td>${esc(e.worker)}</td><td class="num">${e.attempt ?? 0}</td></tr>`).join("")
      : `<tr><td colspan="4" class="muted">Empty table</td></tr>`;
  }
}
customElements.define("ns-lake", Lake);
