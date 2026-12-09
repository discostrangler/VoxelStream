// Browser stand-in for events/review_app.py, used only by the artifact build (events/build_app_demo.py).
// It answers the same API paths with the same shapes, on data.json: a real-model recording of the pipeline.
// New studies move through the same states as the real pipeline on timers; uploads get the server's checks.
// A draft is the model's real output only when the recording has one for that scan and question.
(() => {
  "use strict";
  let D = null;
  const S = new Map();               // id -> study, in the shape /api/study/<id> returns
  const ready = fetch(window.NS_MOCK_DATA || "data.json").then((r) => { if (!r.ok) throw new Error(`data.json: ${r.status}`); return r.json(); }).then((d) => { D = d; init(); });
  const now = () => Date.now() / 1000;
  const clone = (o) => JSON.parse(JSON.stringify(o));
  const rid = () => crypto.randomUUID ? crypto.randomUUID() : "xxxxxxxx-xxxx-4xxx-8xxx-xxxxxxxxxxxx".replace(/x/g, () => (Math.random() * 16 | 0).toString(16));
  const PLACEHOLDER = "[demo placeholder: no GPU is attached to this page, so MindLLM did not run on this scan. Write the report text yourself, or send it back.]";
  const STATE_OF = {StudyUploaded: "UPLOADED", StudyValidated: "VALIDATED", DraftRequested: "QUEUED", DraftStarted: "GENERATING", DraftGenerated: "GENERATED",
    ReviewRequested: "NEEDS_REVIEW", DraftStored: "COMPLETED", StudyDeadLettered: "DEAD", StudyRejected: "DEAD"};

  function status(s) {
    const ev = s.events, last = ev[ev.length - 1] || {ts: now()};
    let state = "UPLOADED";
    for (const e of ev) if (STATE_OF[e.type]) state = STATE_OF[e.type];
    const rq = [...ev].reverse().find((e) => e.type === "ReviewRequested");
    return {request_id: s.id, state, attempt: Math.max(0, ...ev.map((e) => e.attempt)), updated_ts: last.ts, first_ts: ev[0]?.ts,
      review: s.report ? s.report.review : state === "NEEDS_REVIEW" ? "pending" : state === "DEAD" && s.dead?.stage === "review" ? "rejected" : null,
      review_flags: state === "NEEDS_REVIEW" || s.report?.review !== "auto" ? (rq?.payload?.flags || []) : [],
      n_requeues: ev.filter((e) => e.type === "StudyRequeued").length};
  }

  function init() {
    const rewind = new Set(D.rewind);
    for (const r of D.studies) {
      const s = {...r, reviews: r.reviews || [], report: r.report || null, dead: r.dead || null, pending: null, upload: null,
        scan: D.scans[`${r.request.subject}/${r.request.sample}`] || null};
      if (s.scan) s.scan = {grid: [12, 24], ...s.scan};
      if (rewind.has(s.id)) {   // back to the moment the draft was flagged: the visitor decides it
        const k = s.events.findIndex((e) => e.type === "ReviewRequested"), rq = s.events[k], gen = [...s.events.slice(0, k)].reverse().find((e) => e.type === "DraftGenerated");
        s.events = s.events.slice(0, k + 1);
        s.pending = {draft: rq.payload.draft, attempt: rq.attempt, worker: gen?.payload.worker, gpu: gen?.payload.gpu, ts: gen?.ts};
        s.reviews = s.reviews.filter((x) => x.type === "ReviewRequested" && x.attempt === rq.attempt).slice(0, 1);
        s.report = null; s.dead = null;
      }
      S.set(s.id, s);
    }
  }

  function emit(s, type, payload, producer, attempt) {
    s.events.push({type, ts: now(), attempt: attempt ?? status(s).attempt, producer, payload});
  }

  async function sha256hex(buf) {
    if (!crypto.subtle) return null;
    return [...new Uint8Array(await crypto.subtle.digest("SHA-256", buf))].map((b) => b.toString(16).padStart(2, "0")).join("");
  }

  async function audited(id) {   // the orchestrator's random audit: a fixed share of request ids (statemachine.review_flags)
    const h = await sha256hex(new TextEncoder().encode(id));
    return h ? parseInt(h.slice(0, 8), 16) % 10000 < D.policy.sample_pct * 100 : false;
  }

  // validator -> orchestrator -> GPU worker -> orchestrator -> lake writer, on timers
  function run(s, gen, flags, attempt) {
    const steps = [[0.4, () => attempt === 0 && emit(s, "StudyUploaded", {...s.request, model_version: "mindllm-base"}, "validator", 0)],
      [1.0, () => attempt === 0 && emit(s, "StudyValidated", {checks: ["format", "task", "model", "scan", "item"]}, "validator", 0)],
      [1.6, () => emit(s, "DraftRequested", {...s.request, priority: s.request.priority || "routine"}, "orchestrator", attempt)],
      [2.6, () => emit(s, "DraftStarted", {worker: gen.worker, gpu: gen.gpu}, gen.worker, attempt)],
      [4.6, () => { emit(s, "DraftGenerated", {worker: gen.worker, gpu: gen.gpu, draft: gen.draft, model_version: "mindllm-base"}, gen.worker, attempt);
        s.pending = {draft: gen.draft, attempt, worker: gen.worker, gpu: gen.gpu, ts: now()}; }],
      [5.1, () => {
        if (flags.length) {
          emit(s, "ReviewRequested", {flags, draft: gen.draft}, "orchestrator", attempt);
          s.reviews.push({type: "ReviewRequested", ts: now(), attempt, flags, draft: gen.draft});
        } else store(s, "auto", null, gen.draft);
      }]];
    for (const [t, f] of steps) setTimeout(f, t * 1000);
  }

  function store(s, review, reviewer, text) {
    const p = s.pending, a = status(s).attempt;
    setTimeout(() => {
      emit(s, "DraftStored", {table: "reports"}, "lake-writer", a);
      s.report = {request_id: s.id, attempt: a, draft: text, model_draft: p.draft, review, reviewer, worker: p.worker, gpu: p.gpu,
        model_version: "mindllm-base", ts: now(), ...s.request};
      s.pending = null;
    }, review === "auto" ? 400 : 1200);
  }

  function recorded(subject, sample, task, question) {   // the recording's own output for this scan and question, if any
    const r = D.studies.find((x) => x.report && x.request.subject === subject && x.request.sample === sample && x.request.task === task &&
      (!["coco-qa", "a-okvqa"].includes(task) || (x.question || "").trim().toLowerCase() === (question || "").trim().toLowerCase()));
    if (!r) return null;
    const rq = (r.reviews || []).find((x) => x.type === "ReviewRequested");
    return {draft: rq?.draft ?? (r.report.review === "edited" ? r.report.model_draft : r.report.draft), worker: r.report.worker, gpu: `${r.report.gpu} (recorded run)`};
  }

  // ---- uploads: the same checks as pipeline/uploads.py
  function parseNpy(buf) {
    const u8 = new Uint8Array(buf), dv = new DataView(buf);
    const major = u8[6], hl = major === 1 ? dv.getUint16(8, true) : dv.getUint32(8, true), off = major === 1 ? 10 : 12;
    const head = new TextDecoder().decode(u8.slice(off, off + hl));
    const descr = /'descr':\s*'([^']+)'/.exec(head)?.[1], shape = (/'shape':\s*\(([^)]*)\)/.exec(head)?.[1] || "").split(",").filter((x) => x.trim()).map(Number);
    if (/'fortran_order':\s*True/.test(head) && shape.length > 1) throw new Error("not a readable .npy file (Fortran order)");
    const n = shape.reduce((a, b) => a * b, 1), st = off + hl;
    const T = {"<f4": [4, (i) => dv.getFloat32(st + 4 * i, true)], "<f8": [8, (i) => dv.getFloat64(st + 8 * i, true)],
      "<i4": [4, (i) => dv.getInt32(st + 4 * i, true)], "<i2": [2, (i) => dv.getInt16(st + 2 * i, true)]}[descr];
    if (!T) throw new Error(`not a readable .npy file (unsupported type ${descr})`);
    if (st + T[0] * n > buf.byteLength) throw new Error("not a readable .npy file (truncated)");
    const v = new Float32Array(n);
    for (let i = 0; i < n; i++) v[i] = T[1](i);
    return v;
  }
  function parseScan(buf, name) {
    const u8 = new Uint8Array(buf);
    if (u8[0] === 0x93 && String.fromCharCode(...u8.slice(1, 6)) === "NUMPY") return parseNpy(buf);
    if ((name || "").toLowerCase().endsWith(".npy")) throw new Error("not a readable .npy file");
    const toks = new TextDecoder().decode(u8).replace(/[,;]/g, " ").split(/\s+/).filter(Boolean);
    const v = new Float32Array(toks.length);
    toks.forEach((t, i) => { const x = Number(t); if (t === "" || Number.isNaN(x) && t.toLowerCase() !== "nan") throw new Error("the text file contains something that is not a number (a header row?)"); v[i] = x; });
    return v;
  }
  function validate(subject, v, task, question, choices) {
    const want = D.subjects[subject];
    if (!want) throw new Error(`unknown subject ${subject}: MindLLM is trained on subjects 1 to 8`);
    if (!D.tasks[task]) throw new Error(`unknown draft type ${task}`);
    if (v.length !== want) throw new Error(`subject ${subject} scans have ${want.toLocaleString("en")} visual-cortex voxels; this file has ${v.length.toLocaleString("en")}`);
    const bad = v.filter((x) => !Number.isFinite(x)).length;
    if (bad) throw new Error(`${bad} voxel values are NaN or infinite`);
    let mn = Infinity, mx = -Infinity; for (const x of v) { mn = Math.min(mn, x); mx = Math.max(mx, x); }
    if (mn === mx) throw new Error("every voxel has the same value: this is not a scan");
    question = (question || "").trim().slice(0, 300); choices = (choices || []).map((c) => c.trim().slice(0, 120)).filter(Boolean).slice(0, 4);
    if (["coco-qa", "a-okvqa"].includes(task) && !question) throw new Error("this draft type needs a question");
    if (task === "a-okvqa" && choices.length < 2) throw new Error("a multiple-choice question needs at least two choices");
    return [question || null, choices.length ? choices : null];
  }
  function blocks(v) {   // numpy.array_split into 288 blocks, then means
    const k = 288, q = Math.floor(v.length / k), r = v.length % k, out = [];
    let i = 0;
    for (let b = 0; b < k; b++) { const n = q + (b < r ? 1 : 0); let t = 0; for (let j = 0; j < n; j++) t += v[i + j]; out.push(Math.round(t / n * 1000) / 1000); i += n; }
    return {grid: [12, 24], values: out, n_voxels: v.length};
  }

  function newStudy(request, extra) {
    const s = {id: rid(), request, events: [], reports: null, report: null, dead: null, pending: null, reviews: [], upload: null, question: null, choices: null, answers: null, scan: null, ...extra};
    S.set(s.id, s);
    return s;
  }

  async function upload(q, body) {
    const subject = +q.get("subject"), task = q.get("task"), filename = (q.get("filename") || "").slice(0, 120);
    const v = parseScan(body, filename);
    const [question, choices] = validate(subject, v, task, q.get("question"), JSON.parse(q.get("choices") || "[]"));
    const sha = await sha256hex(v.buffer);
    const match = Object.entries(D.full_scans).find(([, f]) => f.sha256 === sha);
    const sample = "up" + [...crypto.getRandomValues(new Uint8Array(6))].map((b) => b.toString(16).padStart(2, "0")).join("");
    const real = match ? recorded(+match[0].split("/")[0], match[0].split("/")[1], task, question) : null;
    const who = (q.get("who") || "").slice(0, 40);
    const s = newStudy({subject, split: "upload", sample, task, chat_idx: 0, priority: q.get("priority") || "routine", run_id: `review-app:${who || "anonymous"}`},
      {question, choices, scan: blocks(v), upload: {sha256: sha, filename, uploader: who, matched_trial: match?.[0] || null}});
    run(s, real || {draft: PLACEHOLDER, worker: "demo", gpu: "none (demo)"}, ["uploaded_scan"], 0);
    return {request_id: s.id, sample, sha256: sha};
  }

  async function submit(b) {
    const r = D.studies.find((x) => x.report && x.request.subject === +b.subject && x.request.sample === b.sample && x.request.task === b.task && +x.request.chat_idx === +b.chat_idx);
    if (!r) throw new Error("this trial is not in the recording");
    const s = newStudy({subject: +b.subject, split: "test", sample: b.sample, task: b.task, chat_idx: +b.chat_idx, priority: b.priority || "routine", run_id: `review-app:${b.who || "anonymous"}`},
      {question: r.question, choices: r.choices, answers: r.answers, scan: D.scans[`${b.subject}/${b.sample}`] ? {grid: [12, 24], ...D.scans[`${b.subject}/${b.sample}`]} : null});
    const gen = recorded(+b.subject, b.sample, b.task, r.question);
    run(s, gen, (await audited(s.id)) ? ["audit_sample"] : [], 0);
    return {request_id: s.id};
  }

  function decide(id, b) {
    const ACT = {approve: "ReviewApproved", edit: "ReviewEdited", reject: "ReviewRejected", requeue: "StudyRequeued"};
    const action = b.action, reviewer = (b.reviewer || "").trim().slice(0, 40), s = S.get(id);
    if (!ACT[action]) throw new Error(`unknown action ${action}`);
    if (!reviewer) throw new Error("enter your name: every decision records who made it");
    if (!s) throw new Error("unknown study");
    const st = status(s);
    const allowed = {NEEDS_REVIEW: ["approve", "edit", "reject", "requeue"], DEAD: ["requeue"]}[st.state] || [];
    if (!allowed.includes(action)) throw new Error(`this study is ${st.state}: ${action} is not possible now`);
    const draft = (b.draft || "").trim().slice(0, 2000), note = (b.note || "").trim().slice(0, 500) || null;
    if (action === "edit" && !draft) throw new Error("write the corrected text");
    if (action === "requeue" && st.n_requeues >= 3) throw new Error("sent back 3 times already: the limit");
    const payload = {reviewer, note, ...(action === "edit" ? {draft} : {}), ...(action === "reject" ? {reason: (b.reason || "rejected_by_reviewer").slice(0, 80)} : {})};
    emit(s, ACT[action], payload, `reviewer:${reviewer}`, st.attempt);
    s.reviews.push({type: ACT[action], ts: now(), attempt: st.attempt, reviewer, note, draft: payload.draft || null, reason: payload.reason || null, flags: []});
    if (action === "approve") store(s, "approved", reviewer, s.pending.draft);
    if (action === "edit") store(s, "edited", reviewer, draft);
    if (action === "reject") setTimeout(() => { emit(s, "StudyDeadLettered", {stage: "review", reason: payload.reason}, "orchestrator", st.attempt);
      s.dead = {stage: "review", reason: payload.reason, ts: now()}; s.pending = null; }, 800);
    if (action === "requeue") {
      const flags = s.request.split === "upload" ? ["uploaded_scan"] : (s.reviews.find((x) => x.type === "ReviewRequested")?.flags || []).filter((f) => f === "audit_sample");
      const gen = s.request.split === "upload"
        ? (s.upload?.matched_trial ? recorded(+s.upload.matched_trial.split("/")[0], s.upload.matched_trial.split("/")[1], s.request.task, s.question) : null) || {draft: PLACEHOLDER, worker: "demo", gpu: "none (demo)"}
        : recorded(s.request.subject, s.request.sample, s.request.task, s.question) || {draft: PLACEHOLDER, worker: "demo", gpu: "none (demo)"};
      s.dead = null; s.pending = null;
      run(s, gen, flags, st.attempt + 1);
    }
    return {type: ACT[action]};
  }

  function overview() {
    const studies = [...S.values()].filter((s) => s.events.length).map((s) => {
      const st = status(s);
      return {id: s.id, state: st.state, attempt: st.attempt, updated_ts: st.updated_ts, first_ts: st.first_ts, review: st.review, flags: st.review_flags,
        subject: s.request.subject, split: s.request.split, sample: s.request.sample, task: s.request.task, source: s.request.run_id,
        draft: s.report ? s.report.draft : s.pending ? s.pending.draft : null};
    }).sort((a, b) => b.updated_ts - a.updated_ts);
    const counts = {};
    for (const s of studies) counts[s.state] = (counts[s.state] || 0) + 1;
    return {counts, studies, policy: D.policy, lake: "your browser (demo, recorded run)", server_ts: now(), tasks: D.tasks, subjects: D.subjects};
  }

  function study(id) {
    const s = S.get(id);
    if (!s || !s.events.length) { const e = new Error("No such study yet. A new upload takes a few seconds to reach the lake."); e.code = 404; throw e; }
    const st = status(s);
    return clone({id, status: {...st, n_requeues: st.n_requeues}, events: s.events, request: s.request, report: s.report, dead: s.dead, pending: s.pending,
      reviews: s.reviews, question: s.question, choices: s.choices, answers: s.answers, upload: s.upload, scan: s.scan});
  }

  function catalog(subject, task) {
    const seen = new Set(), rows = [];
    for (const r of D.studies) {
      const q = r.request, k = `${q.sample}/${q.chat_idx}`;
      if (!r.report || q.split !== "test" || q.subject !== subject || q.task !== task || seen.has(k)) continue;
      seen.add(k);
      rows.push({subject: q.subject, split: q.split, sample: q.sample, task: q.task, chat_idx: q.chat_idx, question: r.question, choices: r.choices,
        has_scan: !!D.full_scans[`${q.subject}/${q.sample}`]});
    }
    rows.sort((a, b) => (b.has_scan - a.has_scan) || (Math.random() - 0.5));   // trials that can be uploaded first
    return rows.slice(0, 12);
  }

  function npyBytes(f32) {
    let head = `{'descr': '<f4', 'fortran_order': False, 'shape': (${f32.length},), }`;
    head += " ".repeat(63 - ((10 + head.length) % 64)) + "\n";
    const out = new Uint8Array(10 + head.length + f32.byteLength);
    out.set([0x93, 78, 85, 77, 80, 89, 1, 0, head.length & 255, head.length >> 8]);
    out.set(new TextEncoder().encode(head), 10);
    out.set(new Uint8Array(f32.buffer), 10 + head.length);
    return out;
  }

  window.NS_MOCK = {
    banner: "<b>Demo.</b> The review app without the cluster: the pipeline is simulated in your browser, on a recorded run of MindLLM on an NVIDIA L40S. Drafts of catalog trials are the model's real output from that run; an uploaded scan gets a marked placeholder draft, because no GPU is attached to this page (the live version runs MindLLM). Nothing leaves this page, and a reload starts over.",
    async api(path, opt = {}) {
      await ready;
      const u = new URL(path, "https://demo.invalid"), q = u.searchParams, post = (opt.method || "GET") === "POST";
      if (!post && u.pathname === "/api/overview") return overview();
      if (!post && u.pathname.startsWith("/api/study/")) return study(u.pathname.split("/").pop());
      if (!post && u.pathname === "/api/catalog") return catalog(+q.get("subject"), q.get("task"));
      if (post && u.pathname === "/api/upload") return upload(q, opt.body);
      if (post && u.pathname === "/api/submit") return submit(JSON.parse(opt.body || "{}"));
      if (post && u.pathname.startsWith("/api/review/")) return decide(u.pathname.split("/").pop(), JSON.parse(opt.body || "{}"));
      throw new Error("not found");
    },
    async scanFile(subject, sample) {
      await ready;
      const f = D.full_scans[`${subject}/${sample}`];
      if (!f) throw new Error("this trial's full scan is not included in the demo");
      const bin = atob(f.b64), u8 = new Uint8Array(bin.length);
      for (let i = 0; i < bin.length; i++) u8[i] = bin.charCodeAt(i);
      return new File([npyBytes(new Float32Array(u8.buffer))], `subject${subject}_${sample}.npy`);
    },
  };
})();
