import {Page, NS, esc, nf, labelStack} from "../lib/ns-page.js";
import {TASK, heatSVG} from "../lib/ns-ui.js";

const STAGES = [["Upload → validated", "t_upload", "t_valid", "Kafka + Spark checks", "var(--s1)"],
                ["Waiting for a GPU", "t_valid", "t_gen_start", "in the validated topic", "var(--s2)"],
                ["Draft generated", "t_gen_start", "t_gen_end", "GPU worker", "var(--s3)"],
                ["Stored in Delta", "t_gen_end", "t_stored", "lake writer MERGE", "var(--s4)"]];
const sampleNo = (s) => `#${String(s || "").replace("sample", "").replace(/^0+/, "")}`;

class ReportsPage extends Page {
  get needs() { return ["demo", "lake", "kafka", "scans"]; }
  get css() { return `
    .rlist td a{font-weight:600;text-decoration:none}
    @media (min-width:601px){.rlist td:nth-child(2){white-space:nowrap}}
    .rlist tbody tr{cursor:pointer}.rlist tbody tr:hover td{background:color-mix(in srgb,var(--cyan) 10%,transparent)}
    .count{font-size:13px;color:var(--ink2);margin-left:auto}
    .det{display:grid;grid-template-columns:minmax(0,1fr) minmax(0,1.2fr);gap:22px;align-items:start}
    .heat{aspect-ratio:2/1}
    .scale{display:flex;justify-content:space-between;font-size:12px;color:var(--ink2);margin-top:4px}
    dl.meta{display:grid;grid-template-columns:auto minmax(0,1fr);gap:4px 14px;font-size:14px;margin:12px 0 0}
    dl.meta dt{color:var(--ink2)}dl.meta dd{margin:0;overflow-wrap:anywhere}
    .box{background:var(--well);border-radius:16px;padding:12px 14px;margin-bottom:10px}
    .box h3{margin:0 0 4px;font-size:13px;color:var(--ink2);font-family:Inter,sans-serif}
    .box p{margin:0;font-size:16px}
    .box.draft p{font-style:italic;color:var(--ink2)}
    .box.key b{color:var(--good)}
    .wf{display:grid;gap:8px}
    .wf .r{display:grid;grid-template-columns:11em minmax(0,1fr) 4.5em;gap:10px;align-items:center;font-size:13px}
    .wf .bar{position:relative;height:18px;background:var(--well);border-radius:6px}
    .wf .bar i{position:absolute;top:0;bottom:0;border-radius:4px;min-width:3px}
    .wf .r>span:last-child{text-align:right;font-variant-numeric:tabular-nums}
    .wf small{display:block;color:var(--ink2)}
    .nav{display:flex;gap:8px;flex-wrap:wrap;align-items:center;margin-bottom:14px}
    .nav a.pill{display:inline-flex;align-items:center;min-height:44px;padding:0 16px;border-radius:999px;background:var(--well);border:1px solid var(--line);text-decoration:none;color:var(--ink);font:600 14px Inter,sans-serif}
    @media (max-width:900px){.det{grid-template-columns:minmax(0,1fr)}.wf .r{grid-template-columns:8em minmax(0,1fr) 4em}}
  `; }
  template() { return `<div id="view"></div>`; }
  mount() {
    const {demo, lake, kafka, scans} = this.d;
    NS.data ??= demo; NS.scans ??= scans;
    const byId = new Map(lake.reports.map((r) => [r.id, r]));
    this.voxels = Object.fromEntries(demo.picks.map((p) => [p.subject, p.n_voxels]));
    this.rows = demo.timeline.filter((e) => e.outcome === "report").map((e) => {
      const r = byId.get(e.id) || {};
      return {...e, draft: r.draft, n_deliveries: r.n_deliveries, gpu_seconds: r.gpu_seconds, request_id: r.request_id,
              ...this.commitOf(r, e)};
    }).sort((a, b) => b.t_upload - a.t_upload);
    this.kmsgs = kafka.messages;
    this.f = {q: "", subject: "", task: "", worker: ""};
  }
  // The lake writer's MERGE that stored a report is the first reports commit after its draft was published.
  commitOf(r, e) {
    this.merges ??= this.d.lake.tables.find((t) => t.name === "reports").history.filter((h) => h.operation === "MERGE");
    const pub = r.stored_ts, c = pub != null ? this.merges.find((h) => h.ts / 1000 >= pub) : null;
    return c && r.ts != null ? {t_stored: e.t_upload + (c.ts / 1000 - r.ts), version: c.version} : {t_stored: e.t_published, version: null};
  }
  route(arg) {
    const id = arg.startsWith("report-") ? arg.slice(7) : "";
    if (id) this.detail(id); else this.list();
  }
  list() {
    const subj = [...new Set(this.rows.map((r) => r.subject))].sort((a, b) => a - b), workers = [...new Set(this.rows.map((r) => r.worker))].sort();
    const waits = this.rows.map((r) => r.t_stored - r.t_upload).sort((a, b) => a - b), q = (p) => waits[Math.min(waits.length - 1, Math.floor(waits.length * p))];
    const retried = this.rows.filter((r) => r.attempt > 0).length;
    this.$("#view").innerHTML = `
    <div class="head"><h1>Reports: ${nf(this.rows.length)} drafts ready for a radiologist</h1>
      <p>Every request that passed the checks became exactly one report. <b>Median ${nf(q(.5), 1)} s</b> from upload to stored report, ${nf(q(.95), 1)} s for the slowest 5%. ${nf(retried)} needed a second GPU attempt. Drafts were written by MindLLM on one H100 from real NSD scans; the answer keys (COCO) are for grading only and never reach the model.</p></div>
    ${this.glass(`<div class="ctl">
        <input type="search" id="q" placeholder="Search request id, question or answer" aria-label="Search reports">
        <select id="subject" aria-label="Subject"><option value="">All subjects</option>${subj.map((s) => `<option value="${s}">Subject ${s}</option>`).join("")}</select>
        <select id="task" aria-label="Draft type"><option value="">All draft types</option>${Object.entries(TASK).map(([k, v]) => `<option value="${esc(k)}">${esc(v)}</option>`).join("")}</select>
        <select id="worker" aria-label="Worker"><option value="">All workers</option>${workers.map((w) => `<option>${esc(w)}</option>`).join("")}</select>
        <span class="count" id="count"></span></div>
      <div class="tbl"><table class="stack rlist"><thead><tr><th>Report</th><th>Scan</th><th>Draft type</th><th>Question</th><th>Worker</th><th class="n">Upload → stored</th><th class="n">Attempts</th></tr></thead><tbody id="rb"></tbody></table></div>
      <div class="ctl" style="margin:12px 0 0"><button class="pill" id="prev" type="button">Newer</button><button class="pill" id="next" type="button">Older</button><span class="count" id="pg"></span></div>`)}`;
    for (const k of ["q", "subject", "task", "worker"]) {
      const el = this.$(`#${k}`); el.value = this.f[k];
      el.addEventListener("input", () => { this.f[k] = el.value; this.page = 0; this.fill(); });
    }
    this.$("#rb").addEventListener("click", (ev) => { const tr = ev.target.closest("tr[data-id]"); if (tr && !ev.target.closest("a")) location.hash = `report-${tr.dataset.id}`; });
    this.$("#prev").onclick = () => { this.page--; this.fill(); };
    this.$("#next").onclick = () => { this.page++; this.fill(); };
    this.fill();
  }
  fill() {
    const {q, subject, task, worker} = this.f, ql = q.toLowerCase();
    const rows = this.rows.filter((r) => (!subject || r.subject === +subject) && (!task || r.task === task) && (!worker || r.worker === worker) &&
      (!ql || [r.id, r.request_id, r.question, ...(r.answers || [])].some((s) => String(s || "").toLowerCase().includes(ql))));
    this.$("#count").textContent = `${nf(rows.length)} of ${nf(this.rows.length)}`;
    const PER = 25, pages = Math.max(1, Math.ceil(rows.length / PER));
    this.page = Math.max(0, Math.min(pages - 1, this.page || 0));
    this.$("#prev").disabled = this.page === 0; this.$("#next").disabled = this.page >= pages - 1;
    this.$("#pg").textContent = `Page ${this.page + 1} of ${pages}, newest first`;
    const shown = rows.slice(this.page * PER, this.page * PER + PER);
    this.$("#rb").innerHTML = shown.length ? shown.map((r) => `<tr data-id="${esc(r.id)}"><td><a href="#report-${esc(r.id)}">${esc(r.id)}</a></td><td>Subject ${r.subject} · ${esc(sampleNo(r.sample))}</td><td>${esc(TASK[r.task])}</td>
      <td>${esc((r.question || "–").split("\n")[0])}</td><td>${esc(r.worker)}</td><td class="n">${nf(r.t_stored - r.t_upload, 1)} s</td><td class="n">${r.attempt + 1}</td></tr>`).join("")
      : `<tr><td colspan="7" class="muted">No report matches these filters.</td></tr>`;
    labelStack(this.root);
  }
  detail(id) {
    const i = this.rows.findIndex((r) => r.id === id), r = this.rows[i];
    if (!r) { this.$("#view").innerHTML = this.glass(`<h2>No report ${esc(id)}</h2><p><a href="#reports">Back to all reports</a></p>`); return; }
    const msgs = this.kmsgs.filter((m) => m.value?.request_id === r.request_id);
    const t0 = r.t_upload, total = Math.max(0.001, r.t_stored - t0), prev = this.rows[i + 1], next = this.rows[i - 1];
    this.$("#view").innerHTML = `
    <nav class="nav" aria-label="Report navigation"><a class="pill" href="#reports">← All reports</a>
      ${next ? `<a class="pill" href="#report-${esc(next.id)}">Newer</a>` : ""}${prev ? `<a class="pill" href="#report-${esc(prev.id)}">Older</a>` : ""}
      <a class="pill" href="#kafka-${esc(r.id)}">Trace in Kafka</a></nav>
    <div class="head"><h1>${esc(TASK[r.task])} · Subject ${r.subject} · ${esc(sampleNo(r.sample))}</h1>
      <p>Report <b>${esc(r.id)}</b>: uploaded ${nf(r.t_upload, 1)} s into the run, stored ${nf(total, 1)} s later by ${esc(r.worker)}${r.attempt ? ` on its second attempt (the first failed on purpose and went back on the queue)` : ""}.</p></div>
    <div class="det">
      ${this.glass(`<h2>fMRI scan</h2><p class="sub">Visual-cortex voxel responses for this trial, averaged into ${NS.data.meta.grid[0] * NS.data.meta.grid[1]} blocks</p>
        ${heatSVG(`${r.subject}/${r.sample}`, `Voxel responses, subject ${r.subject}`)}<div class="scale"><span>lower</span><span>higher</span></div>
        <dl class="meta"><dt>Subject</dt><dd>${r.subject} of 8 (Natural Scenes Dataset)</dd><dt>Trial</dt><dd>${esc(r.sample)}, test split</dd>
        <dt>Voxels</dt><dd>${nf(this.voxels[r.subject])} in the visual cortex mask</dd><dt>Image shown</dt><dd>COCO ${esc(r.coco_id)}</dd>
        <dt>Request id</dt><dd><code>${esc(r.request_id)}</code></dd></dl>`)}
      ${this.glass(`<h2>Report</h2><p class="sub">What the radiologist sees</p>
        <div class="box"><h3>Asked</h3><p>${esc(r.question ? r.question.split("\n")[0] : TASK[r.task])}</p></div>
        <div class="box draft"><h3>Draft (MindLLM)</h3><p>${esc(r.draft || "–")}</p></div>
        <div class="box key"><h3>Answer key, used only for grading</h3><p>${(r.answers || []).slice(0, 3).map((a) => `<b>✓</b> ${esc(a)}`).join("<br>") || "–"}</p></div>
        <h3>Where the time went</h3><div class="wf">${STAGES.map(([n, a, b, who, c]) => {
          const s = r[a] - t0, d = Math.max(0, r[b] - r[a]);
          return `<div class="r"><span>${esc(n)}<small>${esc(who)}</small></span><div class="bar"><i style="left:${s / total * 100}%;width:${d / total * 100}%;background:${c}"></i></div><span>${nf(d, d < 1 ? 2 : 1)} s</span></div>`;
        }).join("")}</div>`)}
    </div>
    ${this.glass(`<h2>Its messages in Kafka</h2><p class="sub">Every copy of this request on every topic, from the broker snapshot</p>
      <div class="tbl"><table class="stack"><thead><tr><th>Topic</th><th class="n">Partition</th><th class="n">Offset</th><th>Attempt</th><th>Notes</th></tr></thead><tbody>${msgs.map((m) =>
        `<tr><td>${esc(m.topic)}</td><td class="n">${m.partition}</td><td class="n">${m.offset}</td><td>${m.value.attempt ?? "–"}</td><td>${m.topic === "results" ? `draft by ${esc(m.value.worker)}` : m.topic === "validated" ? "passed all five checks" : "upload"}</td></tr>`).join("")}</tbody></table></div>
      <p class="note">Delivered to the lake ${nf(r.n_deliveries ?? 1)} time${r.n_deliveries > 1 ? "s" : ""}; the reports table keeps one row per request id. ${r.version != null ? `Stored by the MERGE that made <a href="#lake">reports version ${r.version}</a>.` : ""}</p>`)}`;
    labelStack(this.root);
  }
}
customElements.define("ns-page-reports", ReportsPage);
