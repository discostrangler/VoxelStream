import {Page, esc, nf, bytes, clock, setT0, SERIES, barChart, legend} from "../lib/ns-page.js";
import {REASON} from "../lib/ns-ui.js";

const CHECKS = [
  ["Format", "bad_format", "Valid JSON with every required field: request id, attempt, subject, split, sample, task, item, model, time."],
  ["Draft type", "unknown_task", "One of the four draft types the model was trained for."],
  ["Model", "unsupported_model", "The model version the GPU pool is serving (mindllm-base)."],
  ["Scan", "scan_not_found", "The subject's scan is in the storage manifest, so a GPU worker can load it."],
  ["Item", "unknown_item", "The scan has that prompt in the catalog, so the draft can be graded later."],
];

class SparkPage extends Page {
  get needs() { return ["lake", "kafka"]; }
  get css() { return `
    .flow{display:grid;grid-template-columns:repeat(5,minmax(0,1fr));gap:10px;counter-reset:c}
    .step{background:var(--well);border-radius:16px;padding:10px 12px;font-size:13px}
    .step b{display:block;font:600 14px "Inter Tight",sans-serif;margin-bottom:2px}
    .step .hit{display:block;margin-top:8px;font:600 20px "Inter Tight",sans-serif;font-variant-numeric:tabular-nums}
    .step .hit small{font:400 12px Inter,sans-serif;color:var(--ink2)}
    .step.dd{grid-column:1/-1;display:flex;gap:14px;align-items:baseline;flex-wrap:wrap}
    .step.dd .hit{margin:0}
    .q{display:grid;gap:4px;font-size:14px}.q div{display:flex;justify-content:space-between;gap:12px;border-bottom:1px solid var(--line);padding:5px 0}.q div:last-child{border:0}
    .q span{color:var(--ink2)}
    @media (max-width:900px){.flow{grid-template-columns:repeat(2,minmax(0,1fr))}}
  `; }
  template() {
    const {lake, kafka} = this.d, [v, s] = ["validate", "sink"].map((n) => lake.spark.find((q) => q.query === n));
    setT0(Math.min(...kafka.messages.filter((m) => m.topic === "requests").map((m) => m.ts)));
    const tin = v.batches.reduce((a, b) => a + b.rows_in, 0), tout = v.batches.reduce((a, b) => a + b.rows_out, 0);
    const rej = v.batches.reduce((a, b) => a + b.rejected, 0), dup = tin - tout;
    const busy = v.batches.filter((b) => b.rows_in > 0);
    const gaps = busy.slice(1).map((b, i) => (b.ts - busy[i].ts) / 1000).sort((a, b) => a - b);
    const reasons = {}; lake.dead.filter((d) => d.stage === "validate").forEach((d) => { reasons[d.reason] = (reasons[d.reason] || 0) + 1; });
    this.v = v; this.s = s;
    return `
    <div class="head"><h1>Spark Structured Streaming: ${nf(tin)} uploads checked, ${nf(dup)} re-sends stopped before the GPU</h1>
      <p>Two streaming queries ran for the whole recording. <b>Validation</b> read ${nf(tin)} upload messages in ${v.batches.length} micro-batches, dropped ${nf(dup)} re-sent copies, rejected ${nf(rej)} with a reason and passed ${nf(tout - rej)} on to the GPUs. The <b>lake writer</b> moved every draft and failure into Delta Lake in ${s.batches.length} micro-batches. Both resume from a checkpoint after a crash.</p></div>
    <div class="grid2 even">
      ${this.glass(`<h2>Validation query</h2><p class="sub">Kafka requests → checks → validated or dead-letter, plus the Delta audit table</p>
        <div class="q"><div><span>Trigger</span><b>every 1 s</b></div><div><span>Micro-batches</span><b>${v.batches.length}, all committed</b></div>
        <div><span>Gap between busy batches</span><b>median ${nf(gaps[Math.floor(gaps.length / 2)] || 0, 1)} s</b></div>
        <div><span>Duplicate guard</span><b>request id + attempt, 10 min watermark</b></div><div><span>State store</span><b>${bytes(v.state_bytes)}, ${v.shuffle_partitions} partitions</b></div>
        <div><span>Query id</span><code>${esc(v.id.slice(0, 18))}…</code></div></div>`)}
      ${this.glass(`<h2>Lake writer query</h2><p class="sub">Kafka results + dead-letter → Delta tables reports, results_history, dead_letters</p>
        <div class="q"><div><span>Trigger</span><b>every 2 s</b></div><div><span>Micro-batches</span><b>${s.batches.length}, all committed</b></div>
        <div><span>Rows read</span><b>${nf(s.batches.reduce((a, b) => a + b.rows_in, 0))}</b></div>
        <div><span>Exactly one report per request</span><b>Delta MERGE on request id</b></div><div><span>Sources</span><b>${Object.keys(s.batches[s.batches.length - 1].offsets).join(" + ")}</b></div>
        <div><span>Query id</span><code>${esc(s.id.slice(0, 18))}…</code></div></div>`)}
    </div>
    ${this.glass(`<h2>The five checks, in order</h2><p class="sub">The first check a request fails becomes its dead-letter reason. Counts are from the recorded run.</p>
      <div class="flow">${CHECKS.map(([n, r, d]) => `<div class="step"><b>${esc(n)}</b>${esc(d)}<span class="hit ${reasons[r] ? "no" : ""}">${nf(reasons[r] || 0)} <small>${esc(REASON[r])}</small></span></div>`).join("")}
      <div class="step dd"><b>Before the checks: duplicate guard</b><span>A hospital that re-sends an upload gets one draft, not two. Copies are dropped here, before they cost GPU time.</span><span class="hit">${nf(dup)} <small>copies dropped</small></span></div></div>`)}
    ${this.glass(`<h2>Validation micro-batches</h2><p class="sub">Rows each batch read from Kafka, split by what happened to them. Select a bar for its offsets.</p>
      ${legend(this.vcats())}<div class="chart" id="vb"></div><div id="vsel" class="note"></div>`)}
    ${this.glass(`<h2>Lake writer micro-batches</h2><p class="sub">Messages moved from Kafka into Delta Lake per batch.</p>
      ${legend(this.scats())}<div class="chart" id="sb" style="height:200px"></div>`)}
    ${this.glass(`<h2>Batch log</h2><div class="tbl"><table class="stack"><thead><tr><th class="n">Batch</th><th class="n">Started</th><th class="n">Read</th><th class="n">Passed</th><th class="n">Rejected</th><th class="n">Copies dropped</th><th>Kafka offsets after the batch (p0 p1 p2 p3)</th></tr></thead><tbody>
      ${v.batches.map((b) => `<tr id="b${b.batch}"><td class="n">${b.batch}</td><td class="n">${clock(b.ts)}</td><td class="n">${b.rows_in}</td><td class="n">${b.rows_out - b.rejected}</td><td class="n">${b.rejected}</td><td class="n">${b.rows_in - b.rows_out}</td><td class="mono">${Object.values(b.offsets.requests || {}).join(" · ")}</td></tr>`).join("")}
      </tbody></table></div><p class="note">From the query's checkpoint folder: offsets/N is written before batch N runs and commits/N after it finishes, which is how a restarted query knows exactly where to resume.</p>`)}`;
  }
  vcats() { return [{key: "pass", name: "Passed to GPU", color: SERIES[0]}, {key: "rej", name: "Rejected", color: SERIES[1]}, {key: "dup", name: "Re-sent copy dropped", color: SERIES[2]}]; }
  scats() { return [{key: "res", name: "Drafts", color: SERIES[0]}, {key: "dl", name: "Dead letters", color: SERIES[3]}]; }
  mount() {
    const rows = this.v.batches.map((b) => ({x: b.batch, pass: b.rows_out - b.rejected, rej: b.rejected, dup: b.rows_in - b.rows_out,
      tip: `<b>Batch ${b.batch}</b> at ${clock(b.ts)}<div>read ${b.rows_in}</div><div>passed ${b.rows_out - b.rejected} · rejected ${b.rejected} · dropped ${b.rows_in - b.rows_out}</div>`}));
    barChart(this.$("#vb"), {cats: this.vcats(), rows, onPick: (i) => {
      const b = this.v.batches[i];
      this.$("#vsel").innerHTML = `Batch ${b.batch} started ${clock(b.ts)} into the run and read requests up to offsets ${esc(JSON.stringify(b.offsets.requests))}.`;
    }});
    const prev = {};
    const srows = this.s.batches.map((b) => {
      const d = {}; for (const [t, ps] of Object.entries(b.offsets)) for (const [p, o] of Object.entries(ps)) { d[t] = (d[t] || 0) + o - (prev[`${t}${p}`] || 0); prev[`${t}${p}`] = o; }
      return {x: b.batch, res: d.results || 0, dl: d["dead-letter"] || 0, tip: `<b>Batch ${b.batch}</b> at ${clock(b.ts)}<div>drafts ${d.results || 0} · dead letters ${d["dead-letter"] || 0}</div>`};
    });
    barChart(this.$("#sb"), {cats: this.scats(), rows: srows});
  }
}
customElements.define("ns-page-spark", SparkPage);
