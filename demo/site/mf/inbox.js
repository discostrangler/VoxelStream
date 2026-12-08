import {GlassPanel, esc, TASK, heatSVG, who} from "../lib/ns-ui.js";

class Inbox extends GlassPanel {
  get css() { return `
    .card{display:grid;grid-template-columns:52px minmax(0,1fr);gap:10px;background:var(--well);border-radius:16px;padding:10px;margin-bottom:8px}
    .card .heat{border-radius:6px;aspect-ratio:1/1}
    .t{font-size:13px;font-weight:600} .t span{font-weight:400;color:var(--ink2)}
    .q{font-size:13px;margin:3px 0;white-space:pre-line}
    .draft{font-size:13px;color:var(--ink2);font-style:italic;margin:3px 0}
    .key{font-size:13px} .key b{font-weight:600;color:var(--good)}
    .you{outline:2px solid var(--cyan);outline-offset:-2px}
    a{color:var(--cyan)}
  `; }
  template() { return `<h2>Radiologist inbox</h2><p class="sub">Drafts waiting for review, newest first.</p><div id="c"></div>`; }
  reset() { this.items = []; }
  apply({type, e}) {
    if (type !== "gen_end") return;
    this.items.unshift(e); this.items.length = Math.min(this.items.length, 3);
  }
  render(d) {
    this.$("#c").innerHTML = this.items.length ? this.items.map((e, i) => `
      <div class="card${e.sim ? " you" : ""}${i === 0 && d ? " new" : ""}">
        ${heatSVG(`${e.subject}/${e.sample}`, "scan")}
        <div><div class="t">${esc(TASK[e.task] || e.task)} <span>· ${esc(who(e))}${e.sim ? " · your upload" : ` · <a href="#report-${esc(e.id)}">open</a>`}</span></div>
          ${e.question ? `<div class="q">${esc(e.question.split("\n")[0])}</div>` : ""}
          <div class="draft">${esc(e.draft || (e.sim ? "Your upload is a simulation: no model runs in the browser" : "–"))}</div>
          <div class="key"><b>Answer key</b> (grading only): ${esc((e.answers || [])[0] || "–")}</div></div>
      </div>`).join("") : `<p class="empty">No drafts yet. Press play or upload a scan.</p>`;
  }
}
customElements.define("ns-inbox", Inbox);
