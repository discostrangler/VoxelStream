import {GlassPanel, NS, esc, nf, TASK, REASON, who} from "../lib/ns-ui.js";

const CHECKS = ["Format", "Task", "Model", "Scan", "Item"];
const FAILS_AT = {bad_format: 0, unknown_task: 1, unsupported_model: 2, scan_not_found: 3, unknown_item: 4};

class Validate extends GlassPanel {
  get css() { return `
    .checks{display:flex;gap:4px;flex-wrap:wrap;margin-top:6px}
    .ck{font-size:12px;border-radius:999px;padding:1px 8px;background:var(--well);white-space:nowrap}
    .ck.ok{color:var(--good)} .ck.no{color:#fff;background:var(--bad)} .ck.skip{opacity:.45}
    .why{color:var(--bad);font-weight:600}
  `; }
  template() { return `<h2>Spark validation</h2><p class="sub">Structured Streaming, 1 s micro-batches, checkpointed</p>
    <div class="figs" id="f"></div><ul class="list" id="l"></ul><p class="sub" id="n" style="margin:10px 0 0"></p>`; }
  mount() {
    const dup = NS.data.meta.replay.reduce((s, r) => s + (r.duplicate || 0), 0);
    this.$("#n").textContent = `Re-sent uploads dropped before the GPU in the whole run: ${dup}`;
  }
  reset() { this.ok = 0; this.bad = 0; this.recent = []; }
  apply({type, e}) {
    if (type === "validated") { this.ok++; this.recent.unshift({e, fail: null}); }
    else if (type === "dead" && e.stage !== "generate") { this.bad++; this.recent.unshift({e, fail: e.reason}); }
    else return;
    this.recent.length = Math.min(this.recent.length, 4);
  }
  render(d) {
    this.$("#f").innerHTML = `<div class="fig"><b>${nf(this.ok)}</b><span>passed</span></div><div class="fig"><b>${nf(this.bad)}</b><span>rejected</span></div>`;
    this.$("#l").innerHTML = this.recent.length ? this.recent.map(({e, fail}, i) => {
      const at = fail ? FAILS_AT[fail] ?? 4 : 99;
      const cks = CHECKS.map((c, j) => j < at ? `<span class="ck ok">✓ ${c}</span>` : j === at ? `<span class="ck no">✗ ${c}</span>` : `<span class="ck skip">${c}</span>`).join("");
      return `<li class="item${i === 0 && d ? " new" : ""}"><b>${esc(e.id)}</b> · ${esc(who(e))}${e.task && !fail ? " · " + esc(TASK[e.task]) : ""}
        <div class="checks">${cks}</div>${fail ? `<div class="why">${esc(REASON[fail] || fail)} → dead-letter</div>` : ""}</li>`;
    }).join("") : `<li class="empty">No requests checked yet</li>`;
  }
}
customElements.define("ns-validate", Validate);
