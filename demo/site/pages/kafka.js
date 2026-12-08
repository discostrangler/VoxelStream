import {Page, esc, nf, bytes, rel, clock, setT0, SERIES, lineChart, legend, labelStack} from "../lib/ns-page.js";

const ORDER = ["requests", "validated", "results", "dead-letter"];
const ROLE = {requests: "Uploads from hospitals, keyed by request id", validated: "Requests Spark passed, waiting for a GPU worker",
              results: "Finished drafts from the GPU workers", "dead-letter": "Failed requests with stage and reason"};

class KafkaPage extends Page {
  get needs() { return ["kafka", "lake"]; }
  get css() { return `
    .tapes{display:grid;gap:14px}
    .topic h4{margin:0 0 6px;font:600 14px "Inter Tight",sans-serif;display:flex;gap:10px;align-items:baseline;flex-wrap:wrap}
    .topic h4 span{font:400 13px Inter,sans-serif;color:var(--ink2)}
    .lane{display:grid;grid-template-columns:2.4em minmax(0,1fr) 3.2em;gap:8px;align-items:center;margin:3px 0}
    .lane>span{font-size:12px;color:var(--ink2);font-variant-numeric:tabular-nums}.lane>span:last-child{text-align:right}
    .tape{position:relative;display:grid;grid-template-columns:repeat(var(--n),minmax(0,1fr));gap:2px;height:22px}
    .tape button{all:unset;cursor:pointer;border-radius:3px;background:var(--cell);height:100%}
    .tape button:hover,.tape button.sel{outline:2px solid var(--ink);outline-offset:0}
    .tape button.re{background:var(--s2)}.tape button.rt{background:var(--s4)}.tape button.bad{background:var(--bad)}
    .tape button:focus-visible{outline:2px solid var(--cyan)}
    .tape .cm{position:absolute;top:-5px;bottom:-5px;width:2px;background:var(--ink);border-radius:2px;pointer-events:none}
    .key i{background:var(--cell)}
    .trace td:first-child{white-space:nowrap}
  `; }
  template() {
    const k = this.d.kafka, msgs = k.messages, reqs = msgs.filter((m) => m.topic === "requests");
    setT0(Math.min(...reqs.map((m) => m.ts)));
    const nParts = k.topics.reduce((s, t) => s + t.partitions.length, 0), size = msgs.reduce((s, m) => s + m.bytes, 0);
    const g = k.groups.find((x) => x.group === "generators"), val = k.topics.find((t) => t.name === "validated");
    const lag = val.partitions.reduce((s, p) => s + p.end - (g?.committed.find((c) => c.partition === p.partition)?.offset ?? 0), 0);
    const ret = +k.topics[0].config["retention.ms"] / 864e5;
    this.status = this.classify(msgs);
    return `
    <div class="head"><h1>Kafka cluster: every hop is a log you can replay</h1>
      <p>One broker in KRaft mode held <b>${nf(msgs.length)} messages</b> across ${k.topics.length} topics after the recorded run. The GPU workers' consumer group has read all of them: <b>lag ${nf(lag)}</b>. Snapshot read from the broker's own data after the run; every cell below is a real message.</p></div>
    ${this.glass(`<div class="kpis">
      <div class="kpi"><b>1 broker</b><span>KRaft, Kafka ${esc(k.cluster.kafka_version)}, node ${k.cluster.controller_id}</span></div>
      <div class="kpi"><b>${k.topics.length} topics</b><span>${nParts} partitions</span></div>
      <div class="kpi"><b>${nf(msgs.length)}</b><span>messages, ${bytes(size)}</span></div>
      <div class="kpi"><b>${nf(ret)} days</b><span>retention, so any hour can be replayed</span></div>
      <div class="kpi"><b>${nf(lag)}</b><span>messages not yet read by GPU workers</span></div></div>`)}
    ${this.glass(`<h2>Partition logs</h2><p class="sub">One row per partition, one cell per offset, oldest on the left. Select a cell to open the message.</p>
      <div class="legend key"><span><i></i>message</span><span><i style="background:var(--s2)"></i>re-sent upload (same request id)</span><span><i style="background:var(--s4)"></i>retry after a worker failure</span><span><i style="background:var(--bad)"></i>later rejected</span><span><i style="background:var(--ink);width:3px"></i>GPU workers' committed offset</span></div>
      <div class="tapes">${k.topics.slice().sort((a, b) => ORDER.indexOf(a.name) - ORDER.indexOf(b.name)).map((t) => this.tape(t, g)).join("")}</div>
      <h3 id="insp-h">Message</h3><div id="insp"><p class="muted">Select a cell above.</p></div>`)}
    <div class="grid2">
      ${this.glass(`<h2>Messages per second</h2><p class="sub">Appended to each topic, 2-second bins. The burst at the end shows the queue absorbing 60 uploads at once.</p>
        ${legend(ORDER.map((n, i) => ({name: n, color: SERIES[i]})))}<div class="chart" id="tput"></div>`)}
      ${this.glass(`<h2>Who reads what</h2><p class="sub">Spark keeps its offsets in its own checkpoint; the GPU workers commit to a consumer group.</p>
        <div class="tbl"><table class="stack"><thead><tr><th>Reader</th><th>Topic</th><th class="n">Read to</th><th class="n">End</th><th class="n">Lag</th></tr></thead><tbody>${this.readers(k, g).join("")}</tbody></table></div>`)}
    </div>
    ${this.glass(`<h2>Trace a request through the topics</h2><p class="sub">Type the start of a request id. Prefilled with one whose first GPU attempt failed on purpose and was put back on the queue.</p>
      <div class="ctl"><input type="search" id="q" aria-label="Request id" placeholder="e.g. 73501fdd"></div><div id="trace"></div>`)}
    ${this.glass(`<h2>Topic settings</h2><div class="tbl"><table class="stack"><thead><tr><th>Topic</th><th>Holds</th><th class="n">Partitions</th><th class="n">Messages</th><th>Cleanup</th><th class="n">Max message</th><th>Timestamps</th></tr></thead><tbody>
      ${k.topics.map((t) => `<tr><td><b>${esc(t.name)}</b></td><td>${esc(ROLE[t.name] || "")}</td><td class="n">${t.partitions.length}</td><td class="n">${nf(t.partitions.reduce((s, p) => s + p.end - p.start, 0))}</td><td>${esc(t.config["cleanup.policy"])}</td><td class="n">${bytes(+t.config["max.message.bytes"])}</td><td>${esc(t.config["message.timestamp.type"])}</td></tr>`).join("")}
      </tbody></table></div><p class="note">Broker: ${Object.entries(k.cluster.config).map(([a, b]) => `${esc(a)} = ${esc(b)}`).join(" · ")}. Cluster id ${esc(k.cluster.cluster_id)}.</p>`)}`;
  }
  classify(msgs) {
    const seen = new Set(), bad = new Set(msgs.filter((m) => m.topic === "dead-letter").map((m) => m.value.request_id)), st = new Map();
    for (const m of msgs) {
      const id = m.value?.request_id, key = `${m.topic}/${m.partition}/${m.offset}`;
      if (m.topic === "requests") { st.set(key, seen.has(id) ? "re" : bad.has(id) ? "bad" : ""); seen.add(id); }
      else if (m.topic === "validated" && m.value.attempt > 0) st.set(key, "rt");
      else st.set(key, "");
    }
    return st;
  }
  tape(t, g) {
    const max = Math.max(...t.partitions.map((p) => p.end), 1);
    return `<div class="topic"><h4>${esc(t.name)} <span>${esc(ROLE[t.name])}</span></h4>${t.partitions.map((p) => {
      const cells = []; for (let o = p.start; o < p.end; o++) cells.push(`<button data-k="${esc(t.name)}/${p.partition}/${o}" class="${this.status.get(`${t.name}/${p.partition}/${o}`) || ""}" aria-label="${esc(t.name)} partition ${p.partition} offset ${o}"></button>`);
      const c = t.name === "validated" ? g?.committed.find((x) => x.partition === p.partition) : null;
      const cm = c ? `<i class="cm" style="left:calc(${c.offset / max * 100}% - 1px)" title="committed ${c.offset}"></i>` : "";
      return `<div class="lane"><span>p${p.partition}</span><div class="tape" style="--n:${max}">${cells.join("")}${cm}</div><span>${p.end}</span></div>`;
    }).join("")}</div>`;
  }
  readers(k, g) {
    const sp = this.d.lake.spark, end = (t, p) => k.topics.find((x) => x.name === t).partitions.find((x) => x.partition === +p).end;
    const rows = [];
    const spark = (q, who) => { const last = q.batches[q.batches.length - 1]; for (const [t, ps] of Object.entries(last.offsets)) for (const [p, o] of Object.entries(ps)) rows.push([who, `${t} p${p}`, o, end(t, p)]); };
    spark(sp.find((q) => q.query === "validate"), "Spark validation");
    for (const c of g.committed.sort((a, b) => a.partition - b.partition)) rows.push(["GPU workers (group generators)", `${c.topic} p${c.partition}`, c.offset, end(c.topic, c.partition)]);
    spark(sp.find((q) => q.query === "sink"), "Spark lake writer");
    return rows.map(([w, tp, o, e]) => `<tr><td>${esc(w)}</td><td>${esc(tp)}</td><td class="n">${nf(o)}</td><td class="n">${nf(e)}</td><td class="n ${e - o ? "no" : "ok"}">${nf(e - o)}</td></tr>`);
  }
  mount() {
    const k = this.d.kafka, msgs = k.messages;
    this.byKey = new Map(msgs.map((m) => [`${m.topic}/${m.partition}/${m.offset}`, m]));
    this.root.querySelector(".tapes").addEventListener("click", (ev) => { const b = ev.target.closest("button[data-k]"); if (b) this.open(b.dataset.k); });
    // throughput, 2 s bins
    const end = Math.ceil(Math.max(...msgs.map((m) => rel(m.ts))) / 2) * 2, bins = end / 2 + 1;
    const series = ORDER.map((n, i) => {
      const c = new Array(bins).fill(0); msgs.filter((m) => m.topic === n).forEach((m) => { c[Math.min(bins - 1, Math.floor(rel(m.ts) / 2))]++; });
      return {name: n, color: SERIES[i], pts: c.map((v, j) => [j * 2, v / 2])};
    });
    lineChart(this.$("#tput"), {series, xFmt: (x) => `${x} s`, yName: "msg/s"});
    const retried = msgs.find((m) => m.topic === "validated" && m.value.attempt > 0);
    const q = this.$("#q"); q.value = retried ? retried.value.request_id.slice(0, 8) : "";
    q.addEventListener("input", () => this.trace(q.value.trim()));
    this.trace(q.value);
    const first = retried ? `validated/${retried.partition}/${retried.offset}` : this.byKey.keys().next().value;
    this.open(first, false);
  }
  route(arg) {  // #kafka-<request id prefix> opens the page with that request traced
    if (!arg.startsWith("kafka-")) return;
    const q = this.$("#q"); q.value = arg.slice(6); this.trace(q.value);
    requestAnimationFrame(() => this.$("#trace").scrollIntoView({block: "center"}));
  }
  open(key, focus = true) {
    const m = this.byKey.get(key); if (!m) return;
    this.$$(".tape button.sel").forEach((b) => b.classList.remove("sel"));
    this.root.querySelector(`.tape button[data-k="${CSS.escape(key)}"]`)?.classList.add("sel");
    this.$("#insp-h").textContent = `Message ${m.topic} p${m.partition} @ ${m.offset}`;
    this.$("#insp").innerHTML = `<div class="kpis" style="margin-bottom:10px">
      <div class="kpi"><b>${clock(m.ts)}</b><span>appended, into the run</span></div>
      <div class="kpi"><b>${bytes(m.bytes)}</b><span>value size</span></div>
      <div class="kpi"><b class="mono" style="font-size:15px">${esc((m.key || "none").slice(0, 18))}</b><span>key, picks the partition</span></div></div>
      <pre>${esc(JSON.stringify(m.value, null, 2))}</pre>`;
    if (focus) this.$("#insp-h").scrollIntoView({block: "nearest", behavior: "smooth"});
  }
  trace(q) {
    const el = this.$("#trace");
    if (q.length < 4) { el.innerHTML = `<p class="muted">Type at least 4 characters.</p>`; return; }
    const hits = this.d.kafka.messages.filter((m) => (m.value?.request_id || "").startsWith(q));
    if (!hits.length) { el.innerHTML = `<p class="muted">No message has a request id starting with ${esc(q)}.</p>`; return; }
    el.innerHTML = `<div class="tbl"><table class="stack trace"><thead><tr><th>Into the run</th><th>Topic</th><th class="n">Partition</th><th class="n">Offset</th><th>What it says</th><th></th></tr></thead><tbody>${hits.map((m) => {
      const v = m.value, what = m.topic === "requests" ? `upload, attempt ${v.attempt}` : m.topic === "validated" ? `passed checks, attempt ${v.attempt}${v.attempt ? " (re-queued after a worker failure)" : ""}` :
        m.topic === "results" ? `draft from ${v.worker}, ${nf(v.gpu_seconds, 2)} s of compute` : `${v.reason} at ${v.stage}`;
      return `<tr><td>${clock(m.ts)}</td><td>${esc(m.topic)}</td><td class="n">${m.partition}</td><td class="n">${m.offset}</td><td>${esc(what)}</td><td><button class="pill" data-open="${esc(`${m.topic}/${m.partition}/${m.offset}`)}">Open</button></td></tr>`;
    }).join("")}</tbody></table></div>${hits.some((m) => m.topic === "results") ? `<p class="note"><a href="#report-${esc(hits[0].value.request_id.slice(0, 8))}">Open this request's report</a></p>` : ""}`;
    for (const b of el.querySelectorAll("[data-open]")) b.onclick = () => this.open(b.dataset.open);
    labelStack(el);
  }
}
customElements.define("ns-page-kafka", KafkaPage);
