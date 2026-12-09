import {Page, esc, nf, bytes, rel, clock, setT0, SERIES, labelStack} from "../lib/ns-page.js";

const ORDER = ["requests", "results_history", "reports", "dead_letters"];
const added = (h) => h.metrics.numTargetRowsInserted ?? h.metrics.numOutputRows ?? 0;

class LakePage extends Page {
  get needs() { return ["lake"]; }
  get css() { return `
    .tabs{display:flex;flex-wrap:wrap;gap:8px;margin:0 0 12px}
    .tcards{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:10px}
    .tcard{all:unset;cursor:pointer;background:var(--well);border-radius:18px;padding:12px 14px;border:2px solid transparent;font-size:13px;color:var(--ink2)}
    .tcard b{display:block;font:600 16px var(--display);color:var(--ink);margin-bottom:4px}
    .tcard em{font-style:normal;display:block;margin-top:8px;color:var(--ink);font-variant-numeric:tabular-nums}
    .tcard[aria-pressed=true]{border-color:var(--cyan)}
    .tcard:focus-visible{outline:2px solid var(--cyan)}
    .lanes{position:relative;height:250px}
    .lanes>svg{position:absolute;inset:0;width:100%;height:100%;overflow:visible}
    .lanes text{fill:var(--ink2);font:12px var(--display)}.lanes .ln{fill:var(--ink);font-weight:600}
    .lanes .dot{cursor:pointer;stroke:var(--env);stroke-width:2}
    .lanes .dot.sel{stroke:var(--ink);stroke-width:2.5}
    tr.sel td{background:color-mix(in srgb,var(--cyan) 16%,transparent)}
    .sql{margin-top:10px}
    @media (max-width:900px){.tcards{grid-template-columns:repeat(2,minmax(0,1fr))}}
  `; }
  template() {
    const L = this.d.lake;
    setT0(Math.min(...L.reports.map((r) => r.ts).filter(Number.isFinite)) * 1000);
    this.tables = ORDER.map((n) => L.tables.find((t) => t.name === n));
    const commits = this.tables.reduce((s, t) => s + t.history.length, 0), size = this.tables.reduce((s, t) => s + t.bytes, 0);
    const rep = this.tables[2], hist = this.tables[1], twice = L.reports.filter((r) => r.n_deliveries > 1).length;
    return `
    <div class="head"><h1>Delta Lake: ${nf(rep.rows)} reports, one row each, every version kept</h1>
      <p>Four Delta tables on shared storage took <b>${nf(commits)} commits</b> during the run (${bytes(size)} of Parquet). Each commit is a numbered version with its own log entry, so any earlier state of a table can be read back. The reports table is written with MERGE on the request id, so a draft that arrives twice still makes one report: ${nf(hist.rows)} draft messages, ${nf(rep.rows)} reports, ${nf(twice)} delivered twice in this run (the crash test on the Reliability page forces one).</p></div>
    ${this.glass(`<h2>Tables</h2><p class="sub">Select a table to see its schema and version history.</p><div class="tcards">${this.tables.map((t, i) => `
      <button class="tcard" data-i="${i}" aria-pressed="${i === 2}"><b>${esc(t.name)}</b>${esc(t.role)}<em>${nf(t.rows)} rows · v${t.version} · ${t.files} files · ${bytes(t.bytes)}</em></button>`).join("")}</div>`)}
    ${this.glass(`<h2>Commits over the run</h2><p class="sub">One dot per version, sized by rows added. Spark commits once per micro-batch that has data. Select a dot.</p><div class="lanes" id="lanes"></div><div class="tip" id="ltip"></div>`)}
    <div class="grid2">
      ${this.glass(`<h2 id="hh">Version history</h2><p class="sub" id="hs"></p><div class="tbl" id="hist"></div>`)}
      ${this.glass(`<h2 id="sh">Schema</h2><p class="sub">Columns and types as Delta stores them</p><div class="tbl" id="schema"></div>
        <div class="sql"><h3>Read an earlier version</h3><pre id="sql"></pre><p class="note">Time travel: the same query against version N returns the table exactly as it was after that commit.</p></div>`)}
    </div>`;
  }
  mount() {
    this.sel = 2; this.ver = this.tables[2].version;
    this.root.querySelector(".tcards").addEventListener("click", (ev) => { const b = ev.target.closest(".tcard"); if (b) this.pick(+b.dataset.i); });
    const ro = new ResizeObserver(() => this.drawLanes()); ro.observe(this.$("#lanes"));
    this.pick(2);
  }
  pick(i, ver) {
    this.sel = i; const t = this.tables[i]; this.ver = ver ?? t.version;
    this.$$(".tcard").forEach((b) => b.setAttribute("aria-pressed", +b.dataset.i === i));
    let cum = 0;
    const rows = t.history.map((h) => { cum += added(h); return {...h, cum}; });
    this.$("#hh").textContent = `Version history of ${t.name}`;
    this.$("#hs").textContent = `${t.history.length} versions. Rows after each commit are the running total of rows added.`;
    this.$("#hist").innerHTML = `<table class="stack"><thead><tr><th class="n">Version</th><th class="n">Committed</th><th>Operation</th><th class="n">Rows added</th><th class="n">Rows after</th><th class="n">Time</th></tr></thead><tbody>${rows.slice().reverse().map((h) =>
      `<tr class="${h.version === this.ver ? "sel" : ""}"><td class="n">v${h.version}</td><td class="n">${clock(h.ts)}</td><td>${esc(h.operation)}${h.params.mode ? ` (${esc(h.params.mode)})` : ""}</td><td class="n">${nf(added(h))}</td><td class="n">${nf(h.cum)}</td><td class="n">${h.metrics.executionTimeMs != null ? nf(h.metrics.executionTimeMs) + " ms" : "–"}</td></tr>`).join("")}</tbody></table>`;
    this.$("#sh").textContent = `Schema of ${t.name}`;
    this.$("#schema").innerHTML = `<table><thead><tr><th>Column</th><th>Type</th></tr></thead><tbody>${t.schema.map((f) => `<tr><td><code>${esc(f.name)}</code></td><td>${esc(f.type)}</td></tr>`).join("")}</tbody></table>`;
    const at = rows.find((h) => h.version === this.ver);
    this.$("#sql").textContent = `SELECT * FROM delta.\`lake/${t.name}\` VERSION AS OF ${this.ver};\n-- ${nf(at?.cum ?? t.rows)} rows, as committed ${at ? clock(at.ts) : ""} into the run`;
    labelStack(this.root);
    this.drawLanes();
  }
  drawLanes() {
    const host = this.$("#lanes"), tip = this.$("#ltip"); if (!host) return;
    const W = host.clientWidth, H = host.clientHeight, narrow = W < 520, Lp = narrow ? 8 : 130, R = 16, T = 12, B = 30;
    if (W < 60 || H < 40) return;
    const all = this.tables.flatMap((t) => t.history.map((h) => rel(h.ts)));
    const x0 = Math.floor(Math.min(...all) / 10) * 10, x1 = Math.ceil(Math.max(...all) / 10) * 10;
    const X = (x) => Lp + (x - x0) / (x1 - x0) * (W - Lp - R), lh = (H - T - B) / 4;
    const maxAdd = Math.max(...this.tables.flatMap((t) => t.history.map(added)), 1);
    let g = "";
    for (let v = x0; v <= x1; v += 10) g += `<line x1="${X(v)}" x2="${X(v)}" y1="${T}" y2="${H - B}" stroke="var(--line)"/><text x="${X(v)}" y="${H - 8}" text-anchor="middle">${!narrow || v % 20 === 0 ? `${v} s` : ""}</text>`;
    this.tables.forEach((t, i) => {
      const y = T + lh * (i + .5);
      g += `<line x1="${Lp}" x2="${W - R}" y1="${y}" y2="${y}" stroke="var(--line)" stroke-width="${i === this.sel ? 2 : 1}"/>`;
      g += narrow ? `<text class="ln" x="${Lp}" y="${y - 12}">${esc(t.name)}</text>` : `<text class="ln" x="${Lp - 12}" y="${y + 4}" text-anchor="end">${esc(t.name)}</text>`;
      for (const h of t.history) {
        const r = 4 + 9 * Math.sqrt(added(h) / maxAdd);
        g += `<circle class="dot ${i === this.sel && h.version === this.ver ? "sel" : ""}" data-t="${i}" data-v="${h.version}" cx="${X(rel(h.ts))}" cy="${y}" r="${r}" fill="${SERIES[i]}" tabindex="0" role="button" aria-label="${esc(t.name)} version ${h.version}"/>`;
      }
    });
    host.innerHTML = `<svg>${g}</svg>`;
    for (const c of host.querySelectorAll(".dot")) {
      const t = this.tables[+c.dataset.t], h = t.history.find((x) => x.version === +c.dataset.v);
      c.onpointermove = (ev) => {
        const pb = host.parentElement.getBoundingClientRect();
        tip.innerHTML = `<b>${esc(t.name)} v${h.version}</b><div>${esc(h.operation)} at ${clock(h.ts)}</div><div>${nf(added(h))} rows added</div>${h.metrics.executionTimeMs != null ? `<div>${nf(h.metrics.executionTimeMs)} ms</div>` : ""}`;
        tip.style.display = "block"; tip.style.left = `${Math.min(pb.width - tip.offsetWidth - 8, ev.clientX - pb.left + 14)}px`; tip.style.top = `${ev.clientY - pb.top - 10}px`;
      };
      c.onpointerleave = () => { tip.style.display = "none"; };
      const go = () => this.pick(+c.dataset.t, h.version);
      c.onclick = go; c.onkeydown = (ev) => { if (ev.key === "Enter" || ev.key === " ") { ev.preventDefault(); go(); } };
    }
  }
}
customElements.define("ns-page-lake", LakePage);
