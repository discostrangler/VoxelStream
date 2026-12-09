// Workflow page: the event-driven pipeline as a map of stations around the study.events log.
// Every message the broker held in the recorded run is replayed onto the map at its real time, topic,
// partition and offset. Below: live state-machine counts, the event log, and one study traced end to end.
// Routes: #flow, #flow-<request id prefix>.
import {Page, esc, nf} from "../lib/ns-page.js";
import {TASK, REASON} from "../lib/ns-ui.js";

const SVGNS = "http://www.w3.org/2000/svg";
const reduce = matchMedia("(prefers-reduced-motion: reduce)").matches;
const short = (id) => String(id || "").slice(0, 8);
const BAD = new Set(["StudyRejected", "StudyDeadLettered", "TransitionRejected", "Unreadable", "Dead study", "Refused event", "Invalid event", "Invalid job", "DEAD", "ReviewRejected"]);
const WARN = new Set(["DraftFailed", "DraftRetryScheduled", "DraftSkipped", "RETRY_WAIT", "ReviewRequested", "NEEDS_REVIEW", "StudyRequeued", "ReviewEdited"]);
const COL = {ok: "var(--em)", warn: "var(--warn)", bad: "var(--bad)", state: "var(--ink2)"};
const STATES_BASE = ["UPLOADED", "QUEUED", "GENERATING", "GENERATED", "COMPLETED", "RETRY_WAIT", "DEAD"];
const STATE_TXT = {UPLOADED: "Uploaded", QUEUED: "Queued for GPU", GENERATING: "Generating", GENERATED: "Draft ready",
                   COMPLETED: "Stored in Delta", RETRY_WAIT: "Waiting to retry", DEAD: "Dead letter", NEEDS_REVIEW: "Waiting for review"};
const NODE = {
  replay: {t: "Hospital uploads", s: "replay.py, 4/s", info: "Replays Natural Scenes Dataset test trials as hospital uploads, a few of them malformed, pointing at a missing scan, or sent twice.", reads: [], writes: ["uploads"]},
  validator: {t: "Validator", s: "Spark streaming", info: "Checks every upload (format, task, model, scan in storage, catalog) and records the verdict as events. Re-sent uploads are dropped by a watermark.", reads: ["uploads"], writes: ["study.events"]},
  orch: {t: "Orchestrator", s: "Spark, stateful", info: "Owns every study's lifecycle: requests a draft, schedules a retry with backoff, or dead-letters it. Events that break the lifecycle are refused to the DLQ, never applied.", reads: ["study.events"], writes: ["study.events", "draft.jobs", "draft.retry.5s", "draft.retry.30s", "study.state", "study.dlq"]},
  workers: {t: "GPU workers", s: "gpu-a, gpu-b", info: "Pull jobs in batches per subject, skip studies already done (checked against study.state), generate on the GPU, and commit the job only after their events are flushed. gpu-b fails every 9th batch on purpose.", reads: ["draft.jobs", "study.state"], writes: ["study.events"]},
  relay: {t: "Retry relay", s: "holds jobs until due", info: "Pauses each retry partition until the job's not_before time, then re-queues it on draft.jobs with the next attempt number.", reads: ["draft.retry.5s", "draft.retry.30s"], writes: ["draft.jobs"]},
  lake: {t: "Lake writer", s: "Spark → Delta Lake", info: "Builds the Delta read models from the log: one report per study (MERGE on request id), study status, dead letters, DLQ. Each stored report is confirmed with DraftStored, which completes the study.", reads: ["study.events", "study.state", "study.dlq"], writes: ["study.events", "Delta tables"]},
  delta: {t: "Delta Lake", s: "5 tables", info: "The query side: five Delta tables, every write keyed or transactional so a replayed batch changes nothing.", reads: [], writes: []},
  reviewer: {t: "Reviewer", s: "review.py, human", info: "Flagged drafts (empty, repetitive, or a 15% audit sample) wait in NEEDS_REVIEW and stay out of the reports table. A reviewer approves, edits, rejects, or sends the study back to the GPU; dead studies can be redriven too. Every decision is an event with who, when and why. In this recording a simulated reviewer checks drafts against the answer key.", reads: ["Delta tables"], writes: ["study.events"]},
  injector: {t: "Fault injector", s: "at 45 s", info: "Test harness: publishes four forged or broken events straight into study.events while traffic flows, to prove the orchestrator refuses them.", reads: [], writes: ["study.events"]},
};
const RV = {ReviewRequested: "Sent to review", ReviewApproved: "Approved", ReviewEdited: "Edited", ReviewRejected: "Rejected", StudyRequeued: "Sent back to the GPU"};
const FLAG = {audit_sample: "random audit", empty_draft: "empty draft", repetitive_draft: "repetitive draft", after_retry: "needed a retry"};
const PROD_NODE = (p) => p === "replay" ? "replay" : p === "validator" ? "validator" : p === "orchestrator" ? "orch" : p === "retry-relay" ? "relay"
  : p === "lake-writer" ? "lake" : /^gpu|worker/.test(p) ? "workers" : /^reviewer/.test(p) ? "reviewer" : "injector";
const TOPIC_NODE = {"uploads": "uploads", "study.events": "spine", "draft.jobs": "jobs", "draft.retry.5s": "retry", "draft.retry.30s": "retry", "study.state": "state", "study.dlq": "dlq"};

class FlowPage extends Page {
  get needs() { return ["workflow"]; }
  get css() { return `
    .bar{position:sticky;top:52px;z-index:6;display:grid;grid-template-columns:auto auto minmax(0,1fr) auto;gap:10px;align-items:center;padding:8px 0;background:var(--env);border-bottom:1px solid var(--line)}
    .bar button,.bar select{font:600 14px var(--display);color:var(--ink);background:var(--panel);border:1px solid var(--line);border-radius:999px;min-height:44px;padding:0 14px;cursor:pointer}
    .bar button:hover,.bar select:hover{border-color:var(--ink)}
    .bar #play{background:var(--ink);color:var(--env);border-color:var(--ink);min-width:92px}
    .tl{position:relative;height:44px;cursor:pointer;touch-action:none}
    .tl svg{position:absolute;inset:0;width:100%;height:100%;overflow:visible}
    .tl text{font:12px var(--display);fill:var(--ink2)}
    .clock{font:700 15px var(--display);font-variant-numeric:tabular-nums;white-space:nowrap;min-width:9ch;text-align:right}
    .mapwrap{overflow-x:auto;border:1px solid var(--line);border-radius:16px;background:var(--well)}
    .map{position:relative;min-width:1000px;height:520px}
    .map>svg{position:absolute;inset:0;width:100%;height:100%}
    .map text{font:13px var(--display);fill:var(--ink)}
    .map .sub{fill:var(--ink2);font-size:12px}
    .map .cnt{font-weight:700;font-variant-numeric:tabular-nums}
    .map .elab{fill:var(--ink2);font-size:12px;paint-order:stroke;stroke:var(--solid);stroke-width:4px}
    .map .edge{fill:none;stroke:var(--ink2);stroke-opacity:.55;stroke-width:1.5}
    .map .edge.dash{stroke-dasharray:4 4}
    .map .svc rect.box{fill:var(--well);stroke:var(--ink);stroke-width:1.5}
    .map .svc.on rect.box{fill:color-mix(in srgb,var(--em) 22%,var(--well))}
    .map .svc,.map .top{cursor:pointer;outline:none}
    .map .svc:focus-visible rect.box,.map .top:focus-visible rect.box,.map .sel rect.box{stroke:var(--em-ink);stroke-width:3}
    .map .top rect.box{fill:var(--solid);stroke:var(--ink);stroke-width:1}
    .map .lane{stroke:var(--line)}
    .map .tok{stroke:var(--solid);stroke-width:1.5}
    .map .tok.me{stroke:var(--ink);stroke-width:2.5}
    .map .zone{fill:var(--pink);opacity:.55}
    .info{display:grid;grid-template-columns:minmax(0,1fr) minmax(0,1.2fr);gap:8px 24px;padding:14px 16px;border:1px solid var(--line);border-top:0;border-radius:0 0 12px 12px;margin-top:-12px;padding-top:24px;font-size:14px}
    .info h3{margin:0 0 4px;font-size:16px}
    .info p{margin:0;color:var(--ink2)}
    .io{display:flex;flex-wrap:wrap;gap:6px;margin-top:8px}
    .tag{font:600 12px var(--display);padding:3px 8px;border-radius:6px;background:var(--well);white-space:nowrap}
    .tag.r{background:transparent;border:1px solid var(--line)}
    .types{display:flex;flex-wrap:wrap;gap:6px 14px;font-size:13px;align-content:start}
    .types span{white-space:nowrap}.types i{display:inline-block;width:9px;height:9px;border-radius:2px;margin-right:6px}
    .two{display:grid;grid-template-columns:minmax(0,1fr) minmax(0,1fr);gap:22px;align-items:start}
    .sm{position:relative;height:250px}
    @media (max-width:1300px){.sm{height:280px}}
    .sm>svg{position:absolute;inset:0;width:100%;height:100%}
    .sm text{font:13px var(--display);fill:var(--ink)}
    .sm .n{font:800 22px var(--display);font-variant-numeric:tabular-nums}
    .sm .st{cursor:pointer;outline:none}
    .sm .st rect{fill:var(--solid);stroke:var(--ink);stroke-width:1.2}
    .sm .st.sel rect,.sm .st:focus-visible rect{stroke:var(--em-ink);stroke-width:3}
    .sm .arr{fill:none;stroke:var(--ink2);stroke-width:1.4}
    .sm .al{fill:var(--ink2);font-size:12px;paint-order:stroke;stroke:var(--solid);stroke-width:4px}
    .chips{display:flex;flex-wrap:wrap;gap:6px;margin-top:10px;min-height:32px}
    .chips button{font:600 13px ui-monospace,Menlo,monospace;background:var(--well);border:1px solid var(--line);border-radius:6px;min-height:32px;padding:0 8px;cursor:pointer;color:var(--ink)}
    .chips button:hover{border-color:var(--ink)}
    .log{display:grid;gap:0;font-size:13px}
    .log .r{display:grid;grid-template-columns:52px minmax(0,1.3fr) minmax(0,1fr) 74px;gap:10px;align-items:center;padding:7px 4px;border-bottom:1px solid var(--line);cursor:pointer;background:none;border-left:0;border-right:0;border-top:0;text-align:left;color:var(--ink);font:13px var(--display);min-height:40px}
    .log .r:hover{background:var(--well)}
    .log .r.me{background:color-mix(in srgb,var(--em) 14%,transparent)}
    .log .t{font-variant-numeric:tabular-nums;color:var(--ink2);text-align:right}
    .log .ty{font-weight:700;display:flex;align-items:center;gap:6px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
    .log .ty i{flex:none;width:9px;height:9px;border-radius:2px}
    .log .wh{color:var(--ink2);white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
    .log .id{font:12px ui-monospace,Menlo,monospace;color:var(--ink2)}
    .ctl input[type=search]{flex:1 1 160px}
    .trace{position:relative;height:auto}
    .lanes{position:relative;min-width:640px}
    .lanes svg{display:block;width:100%}
    .lanes text{font:12px var(--display);fill:var(--ink2)}
    .lanes .ln{font-size:13px;font-weight:700;fill:var(--ink)}
    .lanes .ev{cursor:pointer}
    .lanes .ev text{fill:var(--ink);font-size:12px;font-weight:600;paint-order:stroke;stroke:var(--solid);stroke-width:4px}
    .lanes .cause{fill:none;stroke:var(--ink2);stroke-width:1.3;stroke-opacity:.7}
    .sgrid{display:grid;grid-template-columns:minmax(0,1.6fr) minmax(0,1fr);gap:22px;align-items:start}
    .box{background:var(--well);border-radius:8px;padding:12px 14px;margin-bottom:10px}
    .box h3{margin:0 0 4px;font-size:13px;color:var(--ink2);font-weight:600}
    .box p{margin:0}
    .draft p{font-size:17px;font-weight:600}
    .refs{margin:0;padding-left:18px}
    .heatw{margin-bottom:10px}
    details{border-bottom:1px solid var(--line)}
    details summary{cursor:pointer;padding:8px 4px;font-size:13px;display:grid;grid-template-columns:56px minmax(0,1fr) minmax(0,1.2fr) 80px;gap:10px;align-items:center;list-style:none}
    details summary::-webkit-details-marker{display:none}
    details[open] summary{background:var(--well)}
    details pre{margin:6px 0 10px;max-height:260px}
    .verdict{display:inline-block;font:700 13px var(--display);padding:3px 10px;border-radius:6px;vertical-align:4px;margin-left:8px;white-space:nowrap}
    .v-ok{background:var(--em);color:#04140d}.v-bad{background:var(--pink);color:var(--ink)}.v-warn{background:color-mix(in srgb,var(--warn) 25%,transparent)}
    .kpis{grid-template-columns:repeat(6,minmax(0,1fr))}
    @media (max-width:1100px){.kpis{grid-template-columns:repeat(3,minmax(0,1fr))}}
    @media (max-width:520px){.kpis{grid-template-columns:repeat(2,minmax(0,1fr))}}
    .kpis .kpi.bad{border-left-color:var(--bad)}.kpis .kpi.warn{border-left-color:var(--warn)}
    @media (max-width:980px){.two,.sgrid,.info{grid-template-columns:minmax(0,1fr)}}
    @media (max-width:640px){.bar{grid-template-columns:auto auto minmax(0,1fr);top:52px}.bar .clock{grid-column:1/-1;text-align:left;order:-1}.log .r{grid-template-columns:44px minmax(0,1fr) 64px}.log .wh{display:none}details summary{grid-template-columns:48px minmax(0,1fr) 70px}details summary .wh{display:none}}
  `; }

  template() {
    const W = this.d.workflow, a = W.meta.accounting, o = a.outcomes || {};
    const dead = Object.entries(o).filter(([k]) => k.startsWith("dead")).reduce((s, [, v]) => s + v, 0);
    const lost = Object.entries(o).filter(([k]) => k.startsWith("UNACC")).reduce((s, [, v]) => s + v, 0);
    const refused = Object.values(a.transition_rejected || {}).reduce((s, v) => s + v, 0);
    const model = W.meta.model === "dry-run" ? "CPU placeholder model (plumbing check)" : `MindLLM on ${W.meta.gpus.join(", ") || "the GPU"}`;
    this.T = Math.ceil(W.meta.t_end + 2);
    return `
    <div class="head"><h1>${lost ? `${nf(lost)} of ${nf(a.sent_unique)} uploads went missing` : `All ${nf(a.sent_unique)} uploads ended as a report or a dead letter`}</h1>
      <p>One recorded run of the event-driven pipeline: ${esc(model)}, ${nf(W.meta.messages)} Kafka messages on ${W.topics.length} topics, with faults injected on purpose. Press play to watch every message land on its topic, partition and offset; select a station, a state or any message to follow a study.</p></div>
    <div class="kpis">
      <div class="kpi"><b>${nf(o.report || 0)}</b><span>reports stored, ${nf(a.duplicate_report_rows || 0)} duplicates</span></div>
      <div class="kpi bad"><b>${nf(dead)}</b><span>dead letters, each with a reason</span></div>
      <div class="kpi warn"><b>${nf(a.retries_scheduled || 0)}</b><span>retries scheduled, ${nf(a.completed_after_retry || 0)} recovered</span></div>
      <div class="kpi bad"><b>${nf(refused)}</b><span>forged or illegal events refused</span></div>
      <div class="kpi"><b>${nf(a.draft_skipped_events || 0)}</b><span>duplicate jobs skipped by workers</span></div>
      <div class="kpi"><b>${a.PASS ? "Pass" : "Fail"}</b><span>accounting gate: ${nf(lost)} unaccounted</span></div>
    </div>
    <div class="bar" role="toolbar" aria-label="Playback">
      <button id="play" type="button">Play</button>
      <select id="speed" aria-label="Playback speed"><option value="1">1×</option><option value="2" selected>2×</option><option value="5">5×</option><option value="10">10×</option></select>
      <div class="tl" id="tl" role="slider" tabindex="0" aria-label="Time in the recorded run" aria-valuemin="0" aria-valuemax="${this.T}"><svg></svg></div>
      <span class="clock" id="clock">0.0 s</span>
    </div>
    <div>
      <div class="mapwrap"><div class="map" id="map"><svg id="mapsvg" role="img" aria-label="Pipeline map: services, Kafka topics and the messages flowing between them"><g id="static"></g><g id="ticks"></g><g id="toks"></g></svg></div></div>
      <div class="info" id="info"></div>
    </div>
    <div class="two">
      ${this.glass(`<h2>Where every study is right now</h2><p class="sub">The orchestrator's state machine, with the number of studies in each state at the playback time. Select a state to list them.</p>
        <div class="sm" id="sm"><svg></svg></div><p class="note" id="smnote">Happy path: uploaded, queued, generating, draft ready, stored. A failure waits 5 s then 30 s and re-queues; a third failure or a rejected upload ends as a dead letter.</p><div class="chips" id="chips"></div>`)}
      ${this.glass(`<h2>Event log</h2><p class="sub">The newest messages at the playback time. Select one to trace its study.</p>
        <div class="ctl"><select id="ftopic" aria-label="Topic"><option value="">All topics</option>${W.topics.map((t, i) => `<option value="${i}">${esc(t.name)}</option>`).join("")}</select>
        <input type="search" id="find" placeholder="Find a study by id" aria-label="Find a study by id" autocomplete="off"></div>
        <div class="log" id="log"></div>`)}
    </div>
    <div id="study"></div>`;
  }

  mount() {
    const W = this.W = this.d.workflow;
    this.hasReview = !!W.meta.review || W.types.includes("ReviewRequested");
    if (this.hasReview) this.$("#smnote").textContent = "Happy path: uploaded, queued, generating, draft ready, stored. A failure waits 5 s then 30 s and re-queues; a third failure or a rejected upload ends as a dead letter. A flagged draft waits for a reviewer, who approves or edits it (then it is stored), rejects it, or sends the study back to the GPU.";
    this.cat = W.msgs.map((m) => {
      const ty = W.types[m[5]], tp = W.topics[m[1]].name;
      if (tp === "study.dlq" || BAD.has(ty)) return "bad";
      if (tp === "study.state") return "state";
      if (WARN.has(ty) || tp.startsWith("draft.retry") || (tp === "draft.jobs" && m[7] > 0)) return "warn";
      return "ok";
    });
    this.byStudy = {};
    W.msgs.forEach((m, i) => { if (m[4] >= 0) (this.byStudy[m[4]] ||= []).push(i); });
    this.eventId = {};  // event_id -> msg index, for causation lines
    W.msgs.forEach((m, i) => { if (W.topics[m[1]].name === "study.events") { try { const j = JSON.parse(W.vals[i]); if (j.event_id && !(j.event_id in this.eventId)) this.eventId[j.event_id] = i; } catch { /* unreadable */ } } });
    this.t = 0; this.cur = 0; this.playing = false; this.sel = -1; this.node = "orch"; this.stateSel = null; this.toks = [];
    this.$("#play").onclick = () => this.play(!this.playing);
    this.$("#speed").onchange = () => {};
    this.$("#ftopic").onchange = () => this.drawLog();
    this.$("#find").oninput = (ev) => {
      const q = ev.target.value.trim().toLowerCase(); if (q.length < 3) return;
      const s = W.studies.findIndex((x) => x.id.startsWith(q)); if (s >= 0) location.hash = `flow-${short(W.studies[s].id)}`;
    };
    const tl = this.$("#tl");
    const scrubTo = (ev) => { const r = tl.getBoundingClientRect(); this.seek((ev.clientX - r.left) / r.width * this.T); };
    tl.onpointerdown = (ev) => { tl.setPointerCapture(ev.pointerId); this.play(false); scrubTo(ev); tl.onpointermove = scrubTo; };
    tl.onpointerup = () => { tl.onpointermove = null; };
    tl.onkeydown = (ev) => { const d = {ArrowRight: 2, ArrowLeft: -2, PageUp: 10, PageDown: -10}[ev.key]; if (d) { ev.preventDefault(); this.seek(this.t + d); } };
    this.mapRO = new ResizeObserver(() => { if (this.$("#map").clientWidth < 100) return; this.layout(); this.seek(this.t); }); this.mapRO.observe(this.$("#map"));
    this.tlRO = new ResizeObserver(() => this.drawTimeline()); this.tlRO.observe(tl);
    this.smRO = new ResizeObserver(() => this.drawStates()); this.smRO.observe(this.$("#sm"));
    this.addEventListener("keydown", (ev) => { if (ev.code === "Space" && !/INPUT|SELECT|BUTTON|TEXTAREA/.test(ev.composedPath()[0].tagName)) { ev.preventDefault(); this.play(!this.playing); } });
    // start at a moment with everything in flight, so the first view is busy
    this.startAt = Math.min(this.T, (W.meta.faults.forged_at || 45) + 8);
    this.layout(); this.drawTimeline();
  }

  route(r) {
    const W = this.W, pre = r.startsWith("flow-") ? r.slice(5) : "";
    const s = pre ? W.studies.findIndex((x) => x.id.startsWith(pre)) : -1;
    this.sel = s;
    if (!this.started) { this.started = true; this.seek(this.startAt); }
    else this.seek(this.t);
    this.drawStudy();
    if (s >= 0) setTimeout(() => this.$("#study").scrollIntoView({behavior: reduce ? "auto" : "smooth", block: "start"}), 50);
  }

  /* ---------- geometry of the map ---------- */
  layout() {
    const el = this.$("#map"), W = el.clientWidth, H = el.clientHeight, pad = 16, cw = (W - 2 * pad) / 6;
    if (W < 100) return;
    const cx = (i) => pad + cw * (i + .5), nw = Math.min(176, cw - 40);
    const box = (id, i, y, h, kind, w = nw) => ({id, x: cx(i) - w / 2, y, w, h, kind, cx: cx(i), cy: y + h / 2});
    const T = this.W.topics, parts = (n) => T.find((t) => t.name === n)?.partitions || 1;
    const N = this.N = {
      retry: box("retry", 3, 14, 70, "topic"), relay: box("relay", 4, 14, 70, "svc"),
      replay: box("replay", 0, 124, 70, "svc"), uploads: box("uploads", 1, 124, 70, "topic"), validator: box("validator", 2, 124, 70, "svc"),
      orch: box("orch", 3, 124, 70, "svc"), jobs: box("jobs", 4, 124, 70, "topic"), workers: box("workers", 5, 124, 70, "svc"),
      state: box("state", 4, 214, 52, "topic"),
      injector: box("injector", 1, 420, 70, "svc"), ...(this.hasReview ? {reviewer: box("reviewer", 2, 420, 70, "svc")} : {}), dlq: box("dlq", 3, 420, 70, "topic"), lake: box("lake", 4, 420, 70, "svc"), delta: box("delta", 5, 420, 70, "svc"),
    };
    const sx = N.uploads.x, sw = N.workers.x + N.workers.w - sx;
    N.spine = {id: "spine", x: sx, y: 302, w: sw, h: 82, kind: "topic", cx: sx + sw / 2, cy: 343};
    // lanes inside each topic box: [topic name, partition] -> {x, y, w, h}
    const lanes = this.lanes = {};
    const fill = (node, list, head = 22) => {
      const lw = node.w - 16, lh = (node.h - head - 6) / list.length;
      list.forEach(([tn, p], k) => { lanes[`${tn}/${p}`] = {x: node.x + 8, y: node.y + head + k * lh, w: lw, h: lh}; });
    };
    fill(N.uploads, [...Array(parts("uploads")).keys()].map((p) => ["uploads", p]));
    fill(N.jobs, [...Array(parts("draft.jobs")).keys()].map((p) => ["draft.jobs", p]));
    fill(N.retry, [["draft.retry.5s", 0], ["draft.retry.30s", 0]]);
    fill(N.state, [...Array(parts("study.state")).keys()].map((p) => ["study.state", p]));
    fill(N.dlq, [...Array(parts("study.dlq")).keys()].map((p) => ["study.dlq", p]));
    fill(N.spine, [...Array(parts("study.events")).keys()].map((p) => ["study.events", p]), 24);
    this.high = {}; for (const t of T) this.high[t.name] = Math.max(1, ...t.high);
    this.drawStatic(W, H);
  }

  drawStatic() {
    const N = this.N, W = this.W, f = this.W.meta.faults;
    const lbl = (x, y, s, anchor = "middle") => `<text class="elab" x="${x}" y="${y}" text-anchor="${anchor}">${esc(s)}</text>`;
    const arrow = (x1, y1, x2, y2, label, side = "above", dash = false) => {
      const mx = (x1 + x2) / 2, my = (y1 + y2) / 2;
      const l = !label ? "" : side === "above" ? lbl(mx, my - 6, label) : side === "right" ? lbl(mx + 8, my + 4, label, "start") : side === "left" ? lbl(mx - 8, my + 4, label, "end") : lbl(mx, my + 16, label);
      return `<line class="edge${dash ? " dash" : ""}" x1="${x1}" y1="${y1}" x2="${x2}" y2="${y2}" marker-end="url(#ah)"/>${l}`;
    };
    const R = (n) => N[n].x + N[n].w, L = (n) => N[n].x, Tp = (n) => N[n].y, B = (n) => N[n].y + N[n].h;
    const sp = N.spine, o = N.orch, k = N.lake;
    let g = `<defs><marker id="ah" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse"><path d="M0,0L10,5L0,10z" fill="var(--ink2)"/></marker></defs>`;
    // fault zone behind the injector
    g += `<rect class="zone" x="${N.injector.x - 6}" y="${N.injector.y - 6}" width="${N.injector.w + 12}" height="${N.injector.h + 12}" rx="10"/>`;
    g += arrow(R("replay"), o.cy, L("uploads") - 2, o.cy, "");
    g += arrow(R("uploads"), o.cy, L("validator") - 2, o.cy, "");
    g += arrow(N.validator.cx, B("validator"), N.validator.cx, sp.y - 2, "verdicts", "right");
    g += arrow(o.cx - 16, sp.y, o.cx - 16, B("orch") + 2, "reads all", "left");
    g += arrow(o.cx + 4, B("orch"), o.cx + 4, sp.y - 2, "decisions", "right");
    g += arrow(R("orch"), o.cy, L("jobs") - 2, o.cy, "");
    g += arrow(R("jobs"), o.cy, L("workers") - 2, o.cy, "");
    g += arrow(o.cx, Tp("orch"), o.cx, B("retry") + 2, "retry", "left");
    g += arrow(R("retry"), N.retry.cy, L("relay") - 2, N.retry.cy, "");
    g += arrow(N.relay.cx, B("relay"), N.relay.cx, Tp("jobs") - 2, "re-queue", "right");
    g += arrow(R("orch") - 10, B("orch"), L("state") - 2, N.state.cy, "");
    g += lbl(L("state") - 10, N.state.cy - 12, "state", "end");
    g += arrow(R("state"), N.state.cy, N.workers.cx - 10, B("workers") + 2, "already done?", "right", true);
    g += arrow(N.workers.cx, B("workers"), N.workers.cx, sp.y - 2, "draft events", "right");
    g += arrow(k.cx - 14, sp.y + sp.h, k.cx - 14, Tp("lake") - 2, "reads", "left");
    g += arrow(k.cx + 14, Tp("lake"), k.cx + 14, sp.y + sp.h + 2, "stored", "right");
    g += `<line class="edge" x1="${o.cx - 40}" y1="${B("orch")}" x2="${o.cx - 40}" y2="${sp.y - 4}"/><line class="edge" x1="${o.cx - 40}" y1="${sp.y + sp.h + 4}" x2="${o.cx - 40}" y2="${Tp("dlq") - 2}" marker-end="url(#ah)"/>` + lbl(o.cx - 48, sp.y + sp.h + 22, "refused, dead", "end");
    g += arrow(R("dlq"), N.dlq.cy, L("lake") - 2, N.dlq.cy, "");
    g += arrow(R("lake"), k.cy, L("delta") - 2, k.cy, "");
    g += arrow(N.injector.cx, Tp("injector"), N.injector.cx, sp.y + sp.h + 2, "forged", "right");
    if (N.reviewer) g += arrow(N.reviewer.cx, Tp("reviewer"), N.reviewer.cx, sp.y + sp.h + 2, "decisions", "right");
    // services
    for (const id of ["replay", "validator", "orch", "workers", "relay", "lake", "delta", "injector", ...(N.reviewer ? ["reviewer"] : [])]) {
      const n = N[id], d = NODE[id];
      g += `<g class="svc" data-n="${id}" tabindex="0" role="button" aria-label="${esc(d.t)}: ${esc(d.s)}"><rect class="box" x="${n.x}" y="${n.y}" width="${n.w}" height="${n.h}" rx="8"/>
        <text x="${n.x + 10}" y="${n.y + 21}" font-weight="700">${esc(d.t)}</text><text class="sub" x="${n.x + 10}" y="${n.y + 38}">${esc(d.s)}</text>
        ${n.h > 64 ? `<text class="sub cnt" id="c-${id}" x="${n.x + 10}" y="${n.y + 58}"></text>` : `<text class="sub cnt" id="c-${id}" x="${n.x + n.w - 10}" y="${n.y + 21}" text-anchor="end"></text>`}</g>`;
    }
    // topics: a box with one lane per partition
    const topicBox = (id, title) => {
      const n = N[id];
      let s = `<g class="top" data-n="${id}" tabindex="0" role="button" aria-label="Kafka topic ${esc(title)}"><rect class="box" x="${n.x}" y="${n.y}" width="${n.w}" height="${n.h}" rx="6"/>
        <text x="${n.x + 8}" y="${n.y + 16}" font-weight="700">${esc(title)}</text><text class="sub cnt" id="c-${id}" x="${n.x + n.w - 8}" y="${n.y + 16}" text-anchor="end"></text>`;
      for (const [key, r] of Object.entries(this.lanes)) {
        if (TOPIC_NODE[key.split("/")[0]] !== id) continue;
        s += `<line class="lane" x1="${r.x}" x2="${r.x + r.w}" y1="${r.y + r.h}" y2="${r.y + r.h}"/>`;
        if (id === "spine" && r.h >= 12) s += `<text class="sub" x="${r.x - 4}" y="${r.y + r.h - 3}" text-anchor="end" font-size="11">p${key.split("/")[1]}</text>`;
      }
      return s + `</g>`;
    };
    g += topicBox("uploads", "uploads") + topicBox("jobs", "draft.jobs") + topicBox("retry", "draft.retry.*") + topicBox("state", "study.state")
       + topicBox("dlq", "study.dlq") + topicBox("spine", "study.events: the event log, keyed by study");
    this.$("#static").innerHTML = g;
    for (const el of this.$$("#static [data-n]")) {
      el.onclick = () => { this.node = el.dataset.n; this.drawInfo(); this.markNode(); };
      el.onkeydown = (ev) => { if (ev.key === "Enter" || ev.key === " ") { ev.preventDefault(); el.onclick(); } };
    }
    this.markNode();
  }

  markNode() { for (const el of this.$$("#static [data-n]")) el.classList.toggle("sel", el.dataset.n === this.node); }

  tickAt(i) {
    const m = this.W.msgs[i], tn = this.W.topics[m[1]].name, r = this.lanes[`${tn}/${m[2]}`];
    if (!r) return null;
    const x = r.x + Math.min(1, m[3] / this.high[tn]) * r.w;
    return {x, y: r.y + 1, h: Math.max(2, r.h - 2), w: Math.max(1.4, Math.min(3, r.w / this.high[tn]))};
  }

  /* ---------- playback ---------- */
  reset() {
    const W = this.W;
    this.count = {}; this.typeCount = {}; this.stateOf = new Array(W.studies.length).fill(null);
    this.$("#toks").innerHTML = ""; this.toks = [];
  }
  apply(i, buf) {
    const W = this.W, m = W.msgs[i], tn = W.topics[m[1]].name, src = PROD_NODE(W.producers[m[6]]), dst = TOPIC_NODE[tn], ty = W.types[m[5]];
    this.count[src] = (this.count[src] || 0) + 1; this.count[dst] = (this.count[dst] || 0) + 1;
    const tc = (this.typeCount[src] ||= {}); tc[`${tn}|${ty}`] = (tc[`${tn}|${ty}`] || 0) + 1;
    const td = (this.typeCount[dst] ||= {}); td[`${tn}|${ty}`] = (td[`${tn}|${ty}`] || 0) + 1;
    if (tn === "study.state" && m[4] >= 0) this.stateOf[m[4]] = ty;
    if (tn === "study.events" && m[4] >= 0 && !this.stateOf[m[4]] && ty === "StudyUploaded") this.stateOf[m[4]] = "UPLOADED";
    const p = this.tickAt(i); if (!p) return;
    const me = m[4] >= 0 && m[4] === this.sel;
    const rect = `<rect x="${p.x.toFixed(1)}" y="${(me ? p.y - 2 : p.y).toFixed(1)}" width="${me ? 3 : p.w.toFixed(2)}" height="${(me ? p.h + 4 : p.h).toFixed(1)}" fill="${me ? "var(--ink)" : COL[this.cat[i]]}"/>`;
    if (buf) buf.push(rect); else this.$("#ticks").insertAdjacentHTML("beforeend", rect);
    return {src, p, me};
  }
  seek(t) {
    this.t = Math.max(0, Math.min(this.T, t)); this.reset();
    const buf = [], ms = this.W.msgs; let i = 0;
    while (i < ms.length && ms[i][0] <= this.t) this.apply(i++, buf);
    this.cur = i;
    const me = [];  // the selected study's ticks go on top
    this.$("#ticks").innerHTML = buf.filter((r) => !r.includes('var(--ink)"')).join("") + buf.filter((r) => r.includes('var(--ink)"')).join("");
    this.paint(true);
  }
  play(on) {
    if (on && this.t >= this.T) this.seek(0);
    this.playing = on; this.$("#play").textContent = on ? "Pause" : this.t >= this.T ? "Replay" : "Play";
    if (on) { this.last = performance.now(); requestAnimationFrame((n) => this.frame(n)); }
  }
  frame(now) {
    if (!this.playing) return;
    if (!this.isConnected || this.offsetParent === null) { this.play(false); return; }
    const sp = +this.$("#speed").value, dt = Math.min(0.1, (now - this.last) / 1000); this.last = now;
    this.t = Math.min(this.T, this.t + dt * sp);
    const ms = this.W.msgs; let n = 0;
    while (this.cur < ms.length && ms[this.cur][0] <= this.t) {
      const r = this.apply(this.cur, null);
      if (r && !reduce && (r.me || (n++ < 6 && this.toks.length < 70))) this.token(this.cur, r, sp);
      this.cur++;
    }
    this.animate(now);
    if (now - (this.lastPaint || 0) > 120) { this.paint(false); this.lastPaint = now; }
    if (this.t >= this.T) { this.paint(true); this.play(false); return; }
    requestAnimationFrame((x) => this.frame(x));
  }
  token(i, {src, p, me}, sp) {
    const n = this.N[src]; if (!n) return;
    const c = document.createElementNS(SVGNS, "circle");
    c.setAttribute("r", me ? 7 : 4.5); c.setAttribute("class", `tok${me ? " me" : ""}`); c.setAttribute("fill", COL[this.cat[i]]);
    this.$("#toks").appendChild(c);
    const tx = p.x, ty = p.y + p.h / 2, sx = Math.max(n.x + 6, Math.min(n.x + n.w - 6, tx)), sy = ty > n.y + n.h ? n.y + n.h : ty < n.y ? n.y : n.cy;
    this.toks.push({c, sx, sy, tx, ty, start: performance.now(), dur: Math.max(350, 1100 / Math.sqrt(sp))});
  }
  animate(now) {
    this.toks = this.toks.filter((k) => {
      const u = Math.min(1, (now - k.start) / k.dur), e = u < .5 ? 2 * u * u : 1 - ((-2 * u + 2) ** 2) / 2;
      k.c.setAttribute("cx", k.sx + (k.tx - k.sx) * e); k.c.setAttribute("cy", k.sy + (k.ty - k.sy) * e);
      if (u >= 1) { k.c.remove(); return false; }
      return true;
    });
  }
  paint(full) {
    this.$("#clock").textContent = `${nf(this.t, 1)} s`;
    this.$("#tl").setAttribute("aria-valuenow", this.t.toFixed(1));
    const cur = this.$("#tl .cur"); if (cur) cur.setAttribute("x", `${(this.t / this.T * 100).toFixed(2)}%`);
    const lbl = {replay: "sent", validator: "emitted", orch: "emitted", workers: "emitted", relay: "re-queued", lake: "emitted", injector: "injected", delta: ""};
    for (const [id, word] of Object.entries(lbl)) { const el = this.$(`#c-${id}`); if (el) el.textContent = id === "delta" ? `${nf(this.count.lake ? (this.typeCount.lake?.["study.events|DraftStored"] || 0) : 0)} reports` : `${nf(this.count[id] || 0)} ${word}`; }
    for (const id of ["uploads", "jobs", "retry", "state", "dlq", "spine"]) { const el = this.$(`#c-${id}`); if (el) el.textContent = nf(this.count[id] || 0); }
    for (const el of this.$$("#static .svc")) el.classList.toggle("on", this.playing && this.recent(el.dataset.n));
    this.drawStates(); this.drawLog(); this.drawInfo();
  }
  recent(node) {  // did this station emit in the last ~0.6 s of run time?
    const ms = this.W.msgs;
    for (let i = this.cur - 1; i >= 0 && ms[i][0] > this.t - 0.6; i--) if (PROD_NODE(this.W.producers[ms[i][6]]) === node) return true;
    return false;
  }

  /* ---------- time strip: messages per second, fault windows ---------- */
  drawTimeline() {
    const el = this.$("#tl"), svg = el.querySelector("svg"), W = el.clientWidth, H = el.clientHeight, ms = this.W.msgs, f = this.W.meta.faults;
    if (!W) return;
    const nb = Math.max(10, Math.floor(W / 4)), bins = new Array(nb).fill(0), bad = new Array(nb).fill(0);
    ms.forEach((m, i) => { const b = Math.min(nb - 1, Math.floor(m[0] / this.T * nb)); bins[b]++; if (this.cat[i] !== "ok" && this.cat[i] !== "state") bad[b]++; });
    const mx = Math.max(...bins), bw = W / nb, X = (s) => s / this.T * W;
    let g = "";
    if (f.scan_away) g += `<rect x="${X(f.scan_away[0])}" y="0" width="${X(f.scan_away[1]) - X(f.scan_away[0])}" height="${H - 14}" fill="var(--pink)"/><text x="${X(f.scan_away[0]) + 4}" y="12">scan away</text>`;
    if (f.forged_at) g += `<line x1="${X(f.forged_at)}" x2="${X(f.forged_at)}" y1="0" y2="${H - 14}" stroke="var(--bad)" stroke-width="2"/>`;
    g += bins.map((v, b) => v ? `<rect x="${b * bw}" y="${H - 14 - v / mx * (H - 18)}" width="${Math.max(1, bw - 1)}" height="${v / mx * (H - 18)}" fill="var(--em)" opacity=".55"/>` : "").join("");
    g += bad.map((v, b) => v ? `<rect x="${b * bw}" y="${H - 14 - v / mx * (H - 18)}" width="${Math.max(1, bw - 1)}" height="${v / mx * (H - 18)}" fill="var(--bad)"/>` : "").join("");
    g += `<line x1="0" x2="${W}" y1="${H - 14}" y2="${H - 14}" stroke="var(--line)"/>`;
    for (let s = 0; s <= this.T; s += this.T > 120 ? 30 : 15) g += `<text x="${X(s)}" y="${H}" text-anchor="${s === 0 ? "start" : "middle"}">${s}s</text>`;
    g += `<rect class="cur" x="${(this.t / this.T * 100).toFixed(2)}%" y="0" width="2" height="${H - 12}" fill="var(--ink)"/>`;
    svg.innerHTML = g;
  }

  /* ---------- station details ---------- */
  drawInfo() {
    const id = this.node, d = NODE[id], tc = this.typeCount[id] || {};
    const topic = this.W.topics.find((t) => TOPIC_NODE[t.name] === id);
    const title = d ? d.t : topic ? (id === "retry" ? "draft.retry.5s / draft.retry.30s" : topic.name) : id;
    const text = d ? d.info : id === "retry" ? "Jobs held back before attempt 1 (5 s) and attempt 2 (30 s). The orchestrator writes them; the relay re-queues them when due." : topic?.role || "";
    const parts = topic ? `${topic.partitions} partition${topic.partitions > 1 ? "s" : ""}${topic.compacted ? ", compacted: only the latest record per key survives" : ""}` : "";
    const io = d ? `${d.reads.map((r) => `<span class="tag r">reads ${esc(r)}</span>`).join("")}${d.writes.map((w) => `<span class="tag">writes ${esc(w)}</span>`).join("")}` : `<span class="tag r">${esc(parts)}</span>`;
    const rows = Object.entries(tc).sort((a, b) => b[1] - a[1]);
    const col = (k) => { const ty = k.split("|")[1], tn = k.split("|")[0]; return tn === "study.dlq" || BAD.has(ty) ? COL.bad : tn === "study.state" ? COL.state : WARN.has(ty) || tn.startsWith("draft.retry") ? COL.warn : COL.ok; };
    this.$("#info").innerHTML = `<div><h3>${esc(title)}</h3><p>${esc(text)}</p><div class="io">${io}</div></div>
      <div><h3>So far, at ${nf(this.t, 1)} s</h3><div class="types">${rows.length ? rows.slice(0, 14).map(([k, v]) => `<span><i style="background:${col(k)}"></i>${esc(k.split("|")[1])} <b>${nf(v)}</b>${d ? ` <span class="muted">→ ${esc(k.split("|")[0])}</span>` : ""}</span>`).join("") : `<span class="muted">Nothing yet. Press play.</span>`}</div></div>`;
  }

  /* ---------- state machine with live counts ---------- */
  drawStates() {
    const host = this.$("#sm"), svg = host.querySelector("svg"), W = host.clientWidth, H = host.clientHeight;
    if (!W) return;
    const n = {}; for (const s of this.stateOf || []) if (s) n[s] = (n[s] || 0) + 1;
    if (!W) return;
    const narrow = W < 680, bw = narrow ? Math.min(150, (W - 24) / 3 - 14) : Math.min(124, (W - 24) / 5 - 12), bh = 58;
    const rv = this.hasReview, STATES = rv ? [...STATES_BASE, "NEEDS_REVIEW"] : STATES_BASE;
    const pos = narrow ? {UPLOADED: [0, 0], QUEUED: [1, 0], GENERATING: [2, 0], GENERATED: [2, 1], COMPLETED: [1, 1], RETRY_WAIT: [1, 2], DEAD: [0, 2], NEEDS_REVIEW: [2, 2]}
      : rv ? {UPLOADED: [0, 0], QUEUED: [1, 0], GENERATING: [2, 0], GENERATED: [3, 0], COMPLETED: [4, 0], RETRY_WAIT: [1, 1.6], NEEDS_REVIEW: [2.5, 1.6], DEAD: [4, 1.6]}
      : {UPLOADED: [0, 0], QUEUED: [1, 0], GENERATING: [2, 0], GENERATED: [3, 0], COMPLETED: [4, 0], RETRY_WAIT: [1.5, 1.6], DEAD: [3.5, 1.6]};
    const gx = narrow ? (W - 24) / 3 : (W - 24) / 5, gy = narrow ? 84 : 110;
    const P = (s) => ({x: 12 + pos[s][0] * gx + (gx - bw) / 2, y: 20 + pos[s][1] * gy});
    const C = (s) => { const p = P(s); return {x: p.x + bw / 2, y: p.y + bh / 2}; };
    const edge = (a, b, label, bend = 0) => {
      const A = C(a), B = C(b), dx = B.x - A.x, dy = B.y - A.y, len = Math.hypot(dx, dy) || 1;
      const k = (q) => Math.min(Math.abs((bw / 2 + 3) / (q.x || 1e-6)), Math.abs((bh / 2 + 3) / (q.y || 1e-6)));
      const u = {x: dx / len, y: dy / len}, ka = k(u), kb = k(u);
      const x1 = A.x + u.x * ka, y1 = A.y + u.y * ka, x2 = B.x - u.x * kb, y2 = B.y - u.y * kb;
      const mx = (x1 + x2) / 2 - u.y * bend, my = (y1 + y2) / 2 + u.x * bend;
      return `<path class="arr" d="M${x1},${y1} Q${mx},${my} ${x2},${y2}" marker-end="url(#sa)"/>${label ? `<text class="al" x="${mx}" y="${my - 4}" text-anchor="middle">${esc(label)}</text>` : ""}`;
    };
    let g = `<defs><marker id="sa" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse"><path d="M0,0L10,5L0,10z" fill="var(--ink2)"/></marker></defs>`;
    g += edge("UPLOADED", "QUEUED", "") + edge("QUEUED", "GENERATING", "") + edge("GENERATING", "GENERATED", "")
       + edge("GENERATED", "COMPLETED", "") + edge("GENERATING", "RETRY_WAIT", narrow ? "" : "failed", narrow ? 0 : 26) + edge("RETRY_WAIT", "QUEUED", narrow ? "" : "re-queued", narrow ? 0 : 26)
       + edge("UPLOADED", "DEAD", narrow ? "" : "rejected", narrow ? 0 : 70) + (rv && !narrow ? edge("RETRY_WAIT", "DEAD", "3 failures", 60) : edge("RETRY_WAIT", "DEAD", narrow ? "" : "3 failures"));
    if (rv) g += edge("GENERATING", "NEEDS_REVIEW", narrow ? "" : "flagged", narrow ? 0 : -10) + edge("NEEDS_REVIEW", "GENERATED", narrow ? "" : "approved / edited", narrow ? 0 : -10)
       + edge("NEEDS_REVIEW", "DEAD", narrow ? "" : "rejected") + edge("NEEDS_REVIEW", "QUEUED", narrow ? "" : "requeued", narrow ? 0 : 20);
    for (const s of STATES) {
      const p = P(s), v = n[s] || 0, col = s === "DEAD" ? "var(--bad)" : s === "RETRY_WAIT" || s === "NEEDS_REVIEW" ? "var(--warn)" : s === "COMPLETED" ? "var(--em-ink)" : "var(--ink)";
      g += `<g class="st${this.stateSel === s ? " sel" : ""}" data-s="${s}" tabindex="0" role="button" aria-label="${esc(STATE_TXT[s])}: ${v} studies"><rect x="${p.x}" y="${p.y}" width="${bw}" height="${bh}" rx="8"/>
        <text class="n" x="${p.x + 10}" y="${p.y + 26}" fill="${col}" style="fill:${col}">${nf(v)}</text><text x="${p.x + 10}" y="${p.y + 46}" font-size="12">${esc(STATE_TXT[s])}</text></g>`;
    }
    svg.innerHTML = g;
    for (const el of svg.querySelectorAll(".st")) {
      el.onclick = () => { this.stateSel = this.stateSel === el.dataset.s ? null : el.dataset.s; this.drawStates(); };
      el.onkeydown = (ev) => { if (ev.key === "Enter" || ev.key === " ") { ev.preventDefault(); el.onclick(); } };
    }
    const chips = this.$("#chips");
    if (!this.stateSel) { chips.innerHTML = `<span class="muted" style="font-size:13px">Select a state to list its studies.</span>`; return; }
    const ids = (this.stateOf || []).map((s, i) => s === this.stateSel ? i : -1).filter((i) => i >= 0);
    chips.innerHTML = ids.length ? ids.slice(0, 48).map((i) => `<button type="button" data-i="${i}">${esc(short(this.W.studies[i].id))}</button>`).join("") + (ids.length > 48 ? `<span class="muted">and ${ids.length - 48} more</span>` : "")
      : `<span class="muted" style="font-size:13px">No study is ${esc(STATE_TXT[this.stateSel].toLowerCase())} at ${nf(this.t, 1)} s.</span>`;
    for (const b of chips.querySelectorAll("button")) b.onclick = () => { location.hash = `flow-${short(this.W.studies[+b.dataset.i].id)}`; };
  }

  /* ---------- event log ---------- */
  drawLog() {
    const W = this.W, f = this.$("#ftopic").value, out = [];
    for (let i = this.cur - 1; i >= 0 && out.length < 12; i--) if (f === "" || W.msgs[i][1] === +f) out.push(i);
    const el = this.$("#log");
    if (!out.length) { el.innerHTML = `<p class="muted" style="font-size:13px">No messages yet at ${nf(this.t, 1)} s. Press play.</p>`; return; }
    el.innerHTML = out.map((i) => {
      const m = W.msgs[i], s = W.studies[m[4]];
      return `<button type="button" class="r${m[4] >= 0 && m[4] === this.sel ? " me" : ""}" data-i="${i}"><span class="t">${nf(m[0], 1)}s</span>
        <span class="ty"><i style="background:${COL[this.cat[i]]}"></i>${esc(W.types[m[5]])}</span>
        <span class="wh">${esc(W.topics[m[1]].name)} p${m[2]} @${m[3]}</span><span class="id">${s ? esc(short(s.id)) : "–"}</span></button>`;
    }).join("");
    for (const b of el.querySelectorAll("button")) b.onclick = () => { const m = W.msgs[+b.dataset.i]; if (m[4] >= 0) { this.openMsg = +b.dataset.i; location.hash = `flow-${short(W.studies[m[4]].id)}`; } };
  }

  /* ---------- one study, end to end ---------- */
  drawStudy() {
    const W = this.W, host = this.$("#study");
    if (this.sel < 0) { host.innerHTML = ""; return; }
    const s = W.studies[this.sel], idx = this.byStudy[this.sel] || [];
    const outcome = s.state === "COMPLETED" ? `<span class="verdict v-ok">Report stored</span>` : s.state === "DEAD" ? `<span class="verdict v-bad">Dead letter: ${esc(REASON[s.dead_reason] || s.dead_reason || "")}</span>`
      : s.kind === "forged" ? `<span class="verdict v-bad">Forged, refused</span>` : `<span class="verdict v-warn">${esc(s.state || "never seen by the orchestrator")}</span>`;
    const what = s.subject ? `Subject ${s.subject} · ${esc(TASK[s.task] || s.task || "")} · trial ${esc(String(s.sample || "").replace("sample", "#").replace(/#0+/, "#"))}` : s.kind === "forged" ? `Forged by the fault injector (${esc(s.forged)})` : "Unreadable upload";
    const ev = idx.filter((i) => ["uploads", "study.events", "study.dlq"].includes(W.topics[W.msgs[i][1]].name));
    host.innerHTML = this.glass(`<h2 style="font-size:24px">Study ${esc(short(s.id))} ${outcome}</h2><p class="sub" style="font-size:14px">${what}. ${s.attempts > 1 ? `${s.attempts} attempts. ` : ""}${idx.length} messages on ${new Set(idx.map((i) => W.msgs[i][1])).size} topics. <a href="#flow">Close</a></p>
      <h3>Who did what, in order</h3><p class="sub">One column per message on uploads, study.events and study.dlq; one row per station. Lines join each event to the event that caused it (its causation id).</p>
      <div style="overflow-x:auto"><div class="lanes" id="lanes"></div></div>
      <div class="sgrid" style="margin-top:14px">
        <div><h3>Every message of this study</h3><div id="msgs"></div></div>
        <div>${this.studyCard(s)}</div>
      </div>`, "trace");
    this.drawLanes(ev);
    const box = this.$("#msgs");
    box.innerHTML = idx.map((i) => {
      const m = W.msgs[i], v = W.vals[i]; let pretty = v; try { pretty = JSON.stringify(JSON.parse(v), null, 2); } catch { /* raw */ }
      return `<details data-i="${i}"${i === this.openMsg ? " open" : ""}><summary><span class="t" style="color:var(--ink2);font-variant-numeric:tabular-nums">${nf(m[0], 2)}s</span>
        <span style="font-weight:700;display:flex;gap:6px;align-items:center"><i style="width:9px;height:9px;border-radius:2px;background:${COL[this.cat[i]]};flex:none"></i>${esc(W.types[m[5]])}</span>
        <span class="wh" style="color:var(--ink2)">${esc(W.topics[m[1]].name)} · p${m[2]} · offset ${m[3]}</span><span style="color:var(--ink2);text-align:right">${esc(W.producers[m[6]])}</span></summary><pre>${esc(pretty)}</pre></details>`;
    }).join("");
    this.openMsg = null;
    for (const d of box.querySelectorAll("details")) d.ontoggle = () => { if (d.open) this.seekToMsg(+d.dataset.i); };
  }
  seekToMsg(i) { if (!this.playing) this.seek(this.W.msgs[i][0] + 0.001); }
  studyCard(s) {
    const W = this.W, key = s.subject ? `${s.subject}/${s.sample}` : null, v = key && W.scans[key];
    let heat = "";
    if (v) {
      const [R, C] = W.meta.grid, lim = Math.max(...v.map(Math.abs)) * 0.9 || 1;
      const col = (x) => { const u = Math.max(-1, Math.min(1, x / lim)), a = Math.abs(u) ** .8; return u < 0 ? `color-mix(in srgb,#1757ac ${Math.round(a * 100)}%,var(--heat-mid))` : `color-mix(in srgb,#c62f30 ${Math.round(a * 100)}%,var(--heat-mid))`; };
      heat = `<div class="heatw"><svg viewBox="0 0 ${C} ${R}" preserveAspectRatio="none" style="width:100%;aspect-ratio:2/1;display:block;border-radius:6px" role="img" aria-label="Voxel responses of this scan">${v.map((x, i) => `<rect x="${i % C}" y="${Math.floor(i / C)}" width=".92" height=".92" fill="${col(x)}"/>`).join("")}</svg>
        <p class="sub" style="margin:4px 0 0">fMRI scan: ${nf(s.n_voxels)} visual-cortex voxels averaged into ${R * C} blocks; blue lower, red higher</p></div>`;
    }
    const head = s.review === "edited" ? `Stored text: edited by ${esc(s.reviewer || "a reviewer")} (model draft by ${esc(s.worker)})` : `Draft by ${esc(s.worker)}`;
    const rvw = s.reviews?.length ? `<div class="box" style="background:color-mix(in srgb,var(--warn) 14%,var(--panel))"><h3>Human review</h3>${s.reviews.map((r) =>
      `<p style="margin:4px 0"><b>${esc(RV[r.type] || r.type)}</b>${r.reviewer ? ` by ${esc(r.reviewer)}` : ""} · attempt ${r.attempt}${r.flags?.length ? ` · flagged: ${esc(r.flags.map((f) => FLAG[f] || f).join(", "))}` : ""}${r.reason ? ` · ${esc(r.reason)}` : ""}${r.note ? `<br><span class="sub">${esc(r.note)}</span>` : ""}</p>`).join("")}
      ${s.review === "edited" && s.model_draft != null ? `<p class="sub" style="margin-top:8px">The model wrote: <s>${esc(s.model_draft || "(empty)")}</s></p>` : ""}</div>` : "";
    const draft = s.draft ? `<div class="box draft"><h3>${s.worker ? head : "Draft"}${s.gpu && s.gpu !== "dry-run" && s.review !== "edited" ? ` on ${esc(s.gpu)}` : ""}</h3><p>${esc(s.draft)}</p>${s.n_deliveries > 1 ? `<p class="sub">Delivered ${s.n_deliveries} times, stored once.</p>` : ""}</div>` : "";
    const ask = s.task ? `<div class="box"><h3>Asked</h3><p>${esc(s.question || TASK[s.task] || s.task)}</p></div>` : "";
    const ans = s.answers?.length ? `<div class="box"><h3>Answer key, for grading only (never sent to the model)</h3><ul class="refs">${s.answers.map((a) => `<li>${esc(a)}</li>`).join("")}</ul></div>` : "";
    const leak = s.kind === "forged" && s.worker ? `<div class="box" style="background:var(--pink)"><h3>Known gap this run exposed</h3><p>The orchestrator refused this forged event, but the lake writer still wrote a row for it into the Delta reports table: it stores every DraftGenerated without checking that the orchestrator accepted it. The accounting gate missed it because it only checks the replayed requests.</p></div>` : "";
    const dead = s.dead_reason ? `<div class="box" style="background:var(--pink)"><h3>Dead letter</h3><p>${esc(REASON[s.dead_reason] || s.dead_reason)} at the ${esc(s.dead_stage)} stage</p></div>` : "";
    return leak + heat + ask + draft + rvw + dead + ans;
  }
  drawLanes(ev) {
    const W = this.W, host = this.$("#lanes");
    const lanes = ["replay", "validator", "orch", "workers", "relay", "reviewer", "lake", "injector"];
    const used = lanes.filter((l) => ev.some((i) => PROD_NODE(W.producers[W.msgs[i][6]]) === l || (l === "orch" && W.topics[W.msgs[i][1]].name === "study.dlq")));
    const lane = (i) => PROD_NODE(W.producers[W.msgs[i][6]]);
    const LW = 120, cw = 76, lh = 46, w = Math.max(host.parentElement.clientWidth || 640, LW + ev.length * cw + 80), h = used.length * lh + 36;
    const X = (k) => LW + 30 + k * ((w - LW - 90) / Math.max(1, ev.length - 1 || 1)), Y = (l) => 18 + used.indexOf(l) * lh + lh / 2;
    let g = used.map((l) => `<line x1="${LW}" x2="${w}" y1="${Y(l)}" y2="${Y(l)}" stroke="var(--line)"/><text class="ln" x="0" y="${Y(l) + 4}">${esc(NODE[l].t)}</text>`).join("");
    const pos = {}; ev.forEach((i, k) => { pos[i] = [ev.length === 1 ? LW + 60 : X(k), Y(lane(i))]; });
    // causation: envelope.causation_id -> the earlier event with that event_id
    ev.forEach((i) => {
      let j; try { j = JSON.parse(W.vals[i]); } catch { return; }
      const c = j && (j.causation_id || j.event?.causation_id), p = c != null ? this.eventId[c] : undefined;
      if (p != null && pos[p]) { const [x1, y1] = pos[p], [x2, y2] = pos[i]; g += `<path class="cause" d="M${x1},${y1} C${(x1 + x2) / 2},${y1} ${(x1 + x2) / 2},${y2} ${x2},${y2}"/>`; }
      else if (W.topics[W.msgs[i][1]].name === "study.events" && j?.causation_id?.startsWith?.("uploads/")) {
        const up = ev.find((q) => W.topics[W.msgs[q][1]].name === "uploads");
        if (up != null) { const [x1, y1] = pos[up], [x2, y2] = pos[i]; g += `<path class="cause" d="M${x1},${y1} C${(x1 + x2) / 2},${y1} ${(x1 + x2) / 2},${y2} ${x2},${y2}"/>`; }
      }
    });
    ev.forEach((i, k) => {
      const [x, y] = pos[i], m = W.msgs[i], up = k % 2 === 0;
      g += `<g class="ev" data-i="${i}" tabindex="0" role="button" aria-label="${esc(W.types[m[5]])} at ${nf(m[0], 2)} seconds"><circle cx="${x}" cy="${y}" r="7" fill="${COL[this.cat[i]]}" stroke="var(--solid)" stroke-width="2"/>
        <text x="${x}" y="${up ? y - 12 : y + 22}" text-anchor="middle">${esc(W.types[m[5]].replace(/^(Draft|Study)/, ""))}</text>
        <text x="${x}" y="${h - 4}" text-anchor="middle" style="font-weight:400;fill:var(--ink2)">${nf(m[0], 1)}s</text></g>`;
    });
    host.style.width = `${w}px`;
    host.innerHTML = `<svg viewBox="0 0 ${w} ${h}" height="${h}" role="img" aria-label="Timeline of this study's events by station">${g}</svg>`;
    for (const el of host.querySelectorAll(".ev")) {
      el.onclick = () => { const d = this.$(`#msgs details[data-i="${el.dataset.i}"]`); if (d) { d.open = true; d.scrollIntoView({block: "nearest"}); } };
      el.onkeydown = (e2) => { if (e2.key === "Enter") el.onclick(); };
    }
  }
}
customElements.define("ns-page-flow", FlowPage);
