// Review desk: the human-review app as a page of the site. Served by events/review_app.py (window.NS_LIVE) it talks
// to the running pipeline (Kafka, Spark, GPU workers) through the app's API; in the artifact it runs on
// lib/desk-mock.js, which simulates the pipeline in the browser on a recorded real-model run (data/desk.json).
// Routes: #desk (new study), #desk-queue, #desk-studies, #desk-study-<id>, #desk-report-<id>.
// The view code is ported from events/review_app.html (the standalone first version).
import {Page} from "../lib/ns-page.js";

const CSS = `
:host{display:block}
h1{font:800 clamp(28px,3.6vw,40px)/1.08 var(--display);letter-spacing:-.02em;margin:0 0 6px;text-wrap:balance}
h2{font:700 18px/1.2 var(--display);margin:0 0 10px}h3{font:600 14px var(--display);margin:14px 0 6px;color:var(--ink2)}
p.sub{color:var(--ink2);margin:0 0 18px;max-width:72ch;font-size:15px}
.subnav{display:flex;flex-wrap:wrap;align-items:center;gap:4px;padding:6px;margin:0 0 20px;border-radius:999px;width:fit-content;max-width:100%;
  background:linear-gradient(155deg,var(--glass-hi),var(--glass-lo));border:1px solid var(--glass-edge);box-shadow:inset 0 1px 0 var(--glass-rim),0 16px 36px -24px var(--shadow);
  -webkit-backdrop-filter:blur(24px) saturate(160%);backdrop-filter:blur(24px) saturate(160%)}
.subnav a{display:inline-flex;align-items:center;min-height:40px;padding:0 14px;border-radius:999px;text-decoration:none;color:var(--ink2);font:600 14px var(--display)}
.subnav a:hover{color:var(--ink);background:var(--well)}
.subnav a[aria-current=page]{color:var(--ink);background:var(--panel);box-shadow:inset 0 1px 0 var(--glass-rim),0 4px 14px -8px var(--shadow)}
.subnav .n{display:inline-block;min-width:20px;padding:0 6px;margin-left:6px;border-radius:9px;background:var(--warn);color:#fff;font-size:12px;text-align:center}
.who{display:flex;gap:8px;align-items:center;padding:0 6px 0 12px;font-size:14px;color:var(--ink2);white-space:nowrap}
.who input{width:170px;min-height:40px;border-radius:999px}
#demo{margin:0 0 18px;padding:10px 16px;border-radius:16px;font-size:14px;background:color-mix(in srgb,var(--warn) 16%,transparent);border:1px solid color-mix(in srgb,var(--warn) 40%,transparent)}
#main:focus{outline:none}
.panel{margin-bottom:18px}
.grid2{display:grid;grid-template-columns:minmax(0,1fr) minmax(0,1fr);gap:20px;align-items:start}
.grid3{display:grid;grid-template-columns:minmax(0,5fr) minmax(0,7fr);gap:20px;align-items:start}
label{display:block;font-weight:600;font-size:14px;margin:12px 0 4px}
.hint{font-weight:400;color:var(--ink2);font-size:13px}
input[type=text],select,textarea{width:100%;font:16px var(--display);color:var(--ink);background:var(--panel);border:1px solid var(--line);border-radius:12px;padding:8px 12px;min-height:44px}
textarea{min-height:96px;resize:vertical;line-height:1.45}
input:focus-visible,select:focus-visible,textarea:focus-visible,button:focus-visible,a:focus-visible,.drop:focus-visible{outline:2px solid var(--cyan);outline-offset:2px}
button{font:600 14px var(--display);border-radius:999px;padding:0 18px;min-height:44px;cursor:pointer;border:1px solid var(--line);background:var(--panel);color:var(--ink);box-shadow:inset 0 1px 0 var(--glass-rim)}
button:hover{border-color:var(--ink2)}
button.primary{background:linear-gradient(180deg,color-mix(in srgb,var(--em) 85%,#fff),var(--em));border-color:transparent;color:#04140d;box-shadow:inset 0 1px 0 rgba(255,255,255,.5),0 8px 20px -10px var(--em)}
button.danger{color:var(--bad);border-color:currentColor}
button:disabled{opacity:.45;cursor:not-allowed}
a{color:var(--cyan)}
.row{display:flex;gap:10px;flex-wrap:wrap;align-items:center}
.drop{border:1.5px dashed var(--ink2);border-radius:18px;padding:24px;text-align:center;color:var(--ink2);cursor:pointer;background:var(--well);transition:background .2s,border-color .2s}
.drop.over{border-color:var(--em);background:color-mix(in srgb,var(--em) 12%,transparent)}
.drop b{color:var(--ink)}
.msg{padding:10px 14px;border-radius:12px;margin-top:12px;font-size:14px;background:var(--well);border:1px solid var(--line)}
.msg.err{background:color-mix(in srgb,var(--bad) 14%,transparent);border-color:color-mix(in srgb,var(--bad) 40%,transparent);color:var(--bad)}
.msg.ok{background:color-mix(in srgb,var(--good) 14%,transparent);border-color:color-mix(in srgb,var(--good) 40%,transparent)}
table{width:100%;border-collapse:collapse;font-size:14px}
th,td{text-align:left;padding:8px 10px;border-bottom:1px solid var(--line);vertical-align:top}
th{color:var(--ink2);font-weight:600;font-size:13px}
tbody tr:hover{background:var(--well)}
.tag{display:inline-block;font-size:12px;font-weight:600;padding:2px 10px;border-radius:999px;background:var(--well);border:1px solid var(--line);white-space:nowrap}
.s-COMPLETED{background:color-mix(in srgb,var(--good) 18%,transparent);color:var(--good)}
.s-DEAD{background:color-mix(in srgb,var(--bad) 15%,transparent);color:var(--bad)}
.s-NEEDS_REVIEW{background:color-mix(in srgb,var(--warn) 18%,transparent);color:var(--warn)}
.steps{display:flex;margin:8px 0 4px;flex-wrap:wrap;gap:6px}
.step{flex:1;min-width:90px;padding:8px 10px;border-radius:12px;font-size:13px;color:var(--ink2);background:var(--well);border:1px solid var(--line)}
.step.done{color:var(--ink);background:color-mix(in srgb,var(--good) 16%,transparent);border-color:color-mix(in srgb,var(--good) 40%,transparent)}
.step.now{color:var(--ink);font-weight:600;background:color-mix(in srgb,var(--warn) 18%,transparent);border-color:color-mix(in srgb,var(--warn) 45%,transparent)}
.step.fail{color:var(--bad);font-weight:600;background:color-mix(in srgb,var(--bad) 12%,transparent)}
.draft{font-size:17px;line-height:1.45;padding:14px 16px;background:var(--well);border:1px solid var(--line);border-radius:14px;white-space:pre-wrap;box-shadow:inset 0 1px 0 var(--glass-rim)}
.draft s{color:var(--ink2)}
.cards{display:grid;grid-template-columns:repeat(auto-fill,minmax(300px,1fr));gap:16px}
.card{display:flex;flex-direction:column;gap:6px;padding:14px 16px;border-radius:20px;text-decoration:none;color:inherit;position:relative;overflow:hidden;
  background:linear-gradient(155deg,var(--glass-hi),var(--glass-lo));border:1px solid var(--glass-edge);box-shadow:inset 0 1px 0 var(--glass-rim),0 20px 40px -26px var(--shadow);
  -webkit-backdrop-filter:blur(22px) saturate(160%);backdrop-filter:blur(22px) saturate(160%);
  transform:perspective(1200px) rotateX(var(--rx,0deg)) rotateY(var(--ry,0deg));transition:transform .5s cubic-bezier(.2,.7,.2,1),box-shadow .5s}
.card::before{content:"";position:absolute;inset:0;border-radius:inherit;pointer-events:none;background:radial-gradient(360px circle at var(--mx,20%) var(--my,-30%),var(--sheen),transparent 45%)}
.card>*{position:relative}
.card:hover{box-shadow:inset 0 1px 0 var(--glass-rim),0 30px 50px -26px var(--shadow)}
.card .meta{color:var(--ink2);font-size:13px}
.ev{font-size:13px}.ev td{padding:5px 8px}
details summary{cursor:pointer;color:var(--cyan);font-size:13px}
pre{white-space:pre-wrap;word-break:break-word;font-size:12px;background:var(--well);padding:8px;border-radius:10px;margin:4px 0}
.heat svg{width:100%;display:block;border-radius:10px}
.muted{color:var(--ink2)}
.kv{display:grid;grid-template-columns:max-content minmax(0,1fr);gap:4px 14px;font-size:14px}
.kv dt{color:var(--ink2)}.kv dd{margin:0;overflow-wrap:anywhere}
.report{max-width:780px;margin:0 auto}
.report .warn{border:1px solid var(--warn);color:var(--warn);border-radius:12px;padding:8px 12px;font-size:13px;margin:12px 0}
.sign{margin-top:18px;padding-top:12px;border-top:1px solid var(--line);font-size:14px}
@media (max-width:860px){.grid2,.grid3{grid-template-columns:minmax(0,1fr)}.subnav{border-radius:22px}.who{padding:4px 6px;width:100%}.who input{flex:1;width:auto}}
@media (prefers-reduced-motion:reduce){.card{transition:none}}
@media print{.subnav,#demo,.noprint{display:none!important}.panel,.card{background:#fff!important;box-shadow:none!important;backdrop-filter:none!important;transform:none!important;border-color:#ccc}}
`;

function makeApp(host, R) {
const $ = (s) => R.querySelector(s);
const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({"&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;"}[c]));
const TASK = {"coco-caption": "Describe the scene", "coco-caption-previous": "Describe the previous scene", "coco-qa": "Short-answer question", "a-okvqa": "Multiple-choice question"};
const FLAG = {uploaded_scan: "Uploaded scan (always reviewed)", audit_sample: "Random audit", empty_draft: "Empty draft", repetitive_draft: "Repetitive draft", after_retry: "Needed a retry"};
const STATE = {UPLOADED: "Uploaded", VALIDATED: "Validated", QUEUED: "Queued for the GPU", GENERATING: "Generating", RETRY_WAIT: "Waiting to retry",
  GENERATED: "Draft ready, storing", NEEDS_REVIEW: "Waiting for review", COMPLETED: "Report stored", DEAD: "Dead letter", NEW: "New"};
const REASON = {bad_format: "Malformed request", unknown_task: "Unknown draft type", unsupported_model: "Model not served", scan_not_found: "Scan not in storage",
  unknown_item: "Question missing for this scan", scan_file_missing: "Scan file missing", scan_checksum_mismatch: "Scan checksum mismatch",
  too_many_retries: "Failed three times", rejected_by_reviewer: "Rejected by the reviewer", not_diagnostic: "Not diagnostic"};
const ago = (ts) => { if (!ts) return ""; const s = Math.max(0, Date.now() / 1000 - ts); return s < 60 ? `${Math.round(s)} s ago` : s < 3600 ? `${Math.round(s / 60)} min ago` : `${Math.round(s / 3600)} h ago`; };
const when = (ts) => ts ? new Date(ts * 1000).toLocaleString() : "";
const short = (id) => String(id || "").slice(0, 8);
const me = $("#me"); try { me.value = localStorage.getItem("ns-reviewer") || ""; } catch { /* storage blocked */ }
me.onchange = () => { try { localStorage.setItem("ns-reviewer", me.value.trim()); } catch { /* storage blocked */ } };
const MOCK = window.NS_LIVE ? null : window.NS_MOCK;   // artifact: the pipeline is simulated in the browser
if (MOCK) { $("#demo").hidden = false; $("#demo").innerHTML = MOCK.banner; }

async function api(path, opt = {}) {
  if (MOCK) return MOCK.api(path, opt);
  const r = await fetch(path, {...opt, headers: {"X-NS": "1", ...(opt.headers || {})}});
  const j = r.headers.get("content-type")?.includes("json") ? await r.json() : {error: await r.text()};
  if (!r.ok) throw new Error(j.error || r.statusText);
  return j;
}

async function scanFile(subject, sample) {   // a catalog scan as a File, to try the upload path
  if (MOCK) return MOCK.scanFile(subject, sample);
  const r = await fetch(`/api/scan.npy?subject=${subject}&sample=${encodeURIComponent(sample)}`, {headers: {"X-NS": "1"}});
  if (!r.ok) throw new Error("could not fetch the scan");
  return new File([await r.arrayBuffer()], `subject${subject}_${sample}.npy`);
}

let timer = null, OV = null;
function poll(fn, ms) { clearTimeout(timer); const go = async () => { try { await fn(); } finally { timer = setTimeout(go, ms); } }; go(); }

async function overview() {
  OV = await api("/api/overview");
  if (OV.public && !MOCK && $("#demo").hidden) { $("#demo").hidden = false; $("#demo").textContent = "Public link. A research prototype on a university cluster: uploads are rate-limited, and the text is decoded from brain activity by a language model, not a medical finding. Upload only scans you are allowed to share."; }
  const n = OV.counts.NEEDS_REVIEW || 0, b = $("#nq"); b.hidden = !n; b.textContent = n;
  return OV;
}

function heat(scan) {
  if (!scan || scan.error) return `<p class="muted">Scan not readable: ${esc(scan?.error || "unknown")}</p>`;
  const [R, C] = scan.grid, v = scan.values, lim = Math.max(...v.map(Math.abs)) * 0.9 || 1;
  const col = (x) => { const u = Math.max(-1, Math.min(1, x / lim)), a = Math.round(Math.abs(u) ** .8 * 100); return `color-mix(in srgb,${u < 0 ? "#1757ac" : "#c62f30"} ${a}%,var(--heat-mid))`; };
  return `<div class="heat"><svg viewBox="0 0 ${C} ${R}" preserveAspectRatio="none" style="aspect-ratio:2/1" role="img" aria-label="Voxel responses, ${scan.n_voxels} voxels in ${R * C} blocks">${v.map((x, i) => `<rect x="${i % C}" y="${Math.floor(i / C)}" width=".93" height=".93" fill="${col(x)}"><title>block ${i + 1}: ${x}</title></rect>`).join("")}</svg>
    <p class="muted" style="font-size:13px;margin:4px 0 0">${scan.n_voxels.toLocaleString()} visual-cortex voxels averaged into ${R * C} blocks; blue lower, red higher.</p></div>`;
}

// ---------------- New study
async function viewNew() {
  await overview();
  const subj = Object.entries(OV.subjects).map(([s, n]) => `<option value="${s}">Subject ${s} (${Number(n).toLocaleString()} voxels)</option>`).join("");
  const tasks = Object.entries(TASK).map(([k, v]) => `<option value="${k}">${v}</option>`).join("");
  $("#main").innerHTML = `<h1>New study</h1><p class="sub">Upload one fMRI scan, or pick a trial from the test catalog. The study goes through the same pipeline as hospital uploads: Kafka, the Spark validator, the orchestrator, a GPU worker. Drafts of uploaded scans always wait for a reviewer.</p>
  <div class="grid2">
   <section class="panel" aria-labelledby="h-up"><h2 id="h-up">Upload a scan</h2>
    <label for="u-subj">Subject <span class="hint">MindLLM has a voxel layout for each of the 8 NSD subjects</span></label><select id="u-subj">${subj}</select>
    <label for="u-task">Draft type</label><select id="u-task">${tasks}</select>
    <div id="u-q" hidden><label for="u-question">Question</label><input id="u-question" type="text" maxlength="300" placeholder="What is the man holding?"></div>
    <div id="u-ch" hidden><label>Choices <span class="hint">at least two</span></label>${[0, 1, 2, 3].map((i) => `<input type="text" class="u-choice" aria-label="Choice ${"ABCD"[i]}" placeholder="${"ABCD"[i]}." maxlength="120" style="margin-bottom:6px">`).join("")}</div>
    <label for="u-file">Scan file <span class="hint">.npy, or a CSV / text file of numbers: one value per voxel, in the subject's voxel order</span></label>
    <div class="drop" id="drop" tabindex="0" role="button" aria-describedby="fname"><b>Choose a file</b> or drop it here<div id="fname" class="hint"></div></div>
    <input id="u-file" type="file" accept=".npy,.csv,.txt" hidden>
    <div class="row" style="margin-top:14px"><label style="margin:0;font-weight:500"><input type="checkbox" id="u-urgent"> Urgent</label><button class="primary" id="u-send" disabled>Upload and generate</button></div>
    <div id="u-msg" aria-live="polite"></div>
   </section>
   <section class="panel" aria-labelledby="h-cat"><h2 id="h-cat">Or use a catalog trial</h2>
    <p class="muted" style="margin-top:0">Test-set trials the pipeline already stores. Each has an answer key, so you can judge the draft. ${OV.public ? "" : `"Use as upload" puts a trial's scan in the upload form, to try the upload path with real data${MOCK ? "" : "; the .npy link downloads it"}.`}</p>
    <div class="row"><select id="c-subj" aria-label="Subject" style="flex:1">${subj}</select><select id="c-task" aria-label="Draft type" style="flex:1">${tasks}</select><button id="c-more">Other trials</button></div>
    <div id="c-list" style="margin-top:10px"></div>
   </section>
  </div>`;
  let file = null;
  const task = $("#u-task"), send = $("#u-send");
  const sync = () => { $("#u-q").hidden = !["coco-qa", "a-okvqa"].includes(task.value); $("#u-ch").hidden = task.value !== "a-okvqa"; send.disabled = !file; };
  task.onchange = sync; sync();
  const pick = (f) => { file = f; $("#fname").textContent = f ? `${f.name}, ${(f.size / 1024).toFixed(0)} KB` : ""; sync(); };
  const drop = $("#drop"), inp = $("#u-file");
  drop.onclick = () => inp.click(); drop.onkeydown = (e) => { if (e.key === "Enter" || e.key === " ") { e.preventDefault(); inp.click(); } };
  inp.onchange = () => pick(inp.files[0]);
  drop.ondragover = (e) => { e.preventDefault(); drop.classList.add("over"); }; drop.ondragleave = () => drop.classList.remove("over");
  drop.ondrop = (e) => { e.preventDefault(); drop.classList.remove("over"); pick(e.dataTransfer.files[0]); };
  send.onclick = async () => {
    const m = $("#u-msg"); send.disabled = true; m.innerHTML = `<div class="msg">Checking and uploading…</div>`;
    const q = new URLSearchParams({subject: $("#u-subj").value, task: task.value, filename: file.name, who: me.value.trim(),
      priority: $("#u-urgent").checked ? "urgent" : "routine", question: $("#u-question").value,
      choices: JSON.stringify([...R.querySelectorAll(".u-choice")].map((i) => i.value).filter(Boolean))});
    try {
      const r = await api(`/api/upload?${q}`, {method: "POST", body: await file.arrayBuffer(), headers: {"Content-Type": "application/octet-stream"}});
      location.hash = `#desk-study-${r.request_id}`;
    } catch (e) { m.innerHTML = `<div class="msg err">${esc(e.message)}</div>`; send.disabled = false; }
  };
  const list = async () => {
    const s = $("#c-subj").value, t = $("#c-task").value, box = $("#c-list");
    box.innerHTML = `<p class="muted">Loading…</p>`;
    const rows = await api(`/api/catalog?subject=${s}&task=${t}`);
    box.innerHTML = `<table><thead><tr><th>Trial</th><th>Asked</th><th></th></tr></thead><tbody>${rows.map((r, i) => `<tr><td>${esc(r.sample.replace("sample", "#").replace(/#0+/, "#"))}</td>
      <td>${esc(r.question || TASK[r.task])}${r.choices ? `<div class="muted" style="font-size:13px">${r.choices.map((c, k) => `${"ABCD"[k]}. ${esc(c)}`).join(" · ")}</div>` : ""}</td>
      <td><div class="row" style="gap:6px;flex-wrap:nowrap"><button data-i="${i}" class="primary">Send</button>${r.has_scan === false ? "" : `<button data-u="${i}">Use as upload</button>`}${MOCK || OV?.public ? "" : ` <a href="/api/scan.npy?subject=${r.subject}&sample=${encodeURIComponent(r.sample)}" download>.npy</a>`}</div></td></tr>`).join("")}</tbody></table><div id="c-msg" aria-live="polite"></div>`;
    box.querySelectorAll("button[data-i]").forEach((b) => b.onclick = async () => {
      b.disabled = true;
      try { const r = await api("/api/submit", {method: "POST", body: JSON.stringify({...rows[+b.dataset.i], who: me.value.trim()})}); location.hash = `#desk-study-${r.request_id}`; }
      catch (e) { b.disabled = false; $("#c-msg").innerHTML = `<div class="msg err">${esc(e.message)}</div>`; }
    });
    box.querySelectorAll("button[data-u]").forEach((b) => b.onclick = async () => {
      const r = rows[+b.dataset.u];
      try {
        const f = await scanFile(r.subject, r.sample);
        $("#u-subj").value = String(r.subject); task.value = r.task; sync();
        $("#u-question").value = r.question || "";
        R.querySelectorAll(".u-choice").forEach((inp, k) => inp.value = r.choices?.[k] || "");
        pick(f); $("#u-send").scrollIntoView({block: "center", behavior: "smooth"}); $("#u-send").focus({preventScroll: true});
      } catch (e) { $("#c-msg").innerHTML = `<div class="msg err">${esc(e.message)}</div>`; }
    });
  };
  $("#c-subj").onchange = $("#c-task").onchange = $("#c-more").onclick = list; list();
}

// ---------------- Review queue
async function viewQueue() {
  poll(async () => {
    await overview();
    const q = OV.studies.filter((s) => s.state === "NEEDS_REVIEW").sort((a, b) => a.updated_ts - b.updated_ts);
    const dead = OV.studies.filter((s) => s.state === "DEAD").slice(0, 30);
    const card = (s) => `<a class="card tilt" href="#desk-study-${s.id}" style="text-decoration:none;color:inherit">
      <div class="row" style="justify-content:space-between"><code>${short(s.id)}</code><span class="tag s-${s.state}">${esc(STATE[s.state] || s.state)}</span></div>
      <div class="meta">Subject ${s.subject ?? "?"} · ${esc(TASK[s.task] || s.task || "")} · waiting ${ago(s.updated_ts).replace(" ago", "")}</div>
      ${s.flags.length ? `<div class="row" style="gap:6px">${s.flags.map((f) => `<span class="tag">${esc(FLAG[f] || f)}</span>`).join("")}</div>` : ""}
      ${s.draft != null ? `<div class="draft" style="font-size:15px">${esc(s.draft || "(empty draft)")}</div>` : ""}</a>`;
    $("#main").innerHTML = `<h1>Review queue</h1><p class="sub">Oldest first. Open a study to approve, correct, reject, or send it back to the GPU. Refreshes every 3 s.</p>
      ${q.length ? `<div class="cards">${q.map(card).join("")}</div>` : `<div class="panel">Nothing is waiting for review.</div>`}
      <h2 style="margin-top:26px">Dead studies</h2><p class="sub">A dead study can be sent back to the GPU from its page (at most 3 times).</p>
      ${dead.length ? `<div class="panel" style="padding:0"><table><thead><tr><th>Study</th><th>Subject</th><th>Draft type</th><th>Ended</th></tr></thead><tbody>${dead.map((s) => `<tr><td><a href="#desk-study-${s.id}"><code>${short(s.id)}</code></a></td><td>${s.subject ?? "?"}</td><td>${esc(TASK[s.task] || s.task || "unreadable upload")}</td><td>${ago(s.updated_ts)}</td></tr>`).join("")}</tbody></table></div>` : `<p class="muted">None.</p>`}`;
  }, 3000);
}

// ---------------- All studies
async function viewStudies() {
  let filter = "all";
  const draw = () => {
    const states = ["all", ...Object.keys(OV.counts)], rows = OV.studies.filter((s) => filter === "all" || s.state === filter).slice(0, 300);
    $("#main").innerHTML = `<h1>All studies</h1><p class="sub">${OV.studies.length} studies${OV.lake ? ` in <code>${esc(OV.lake)}</code>` : ""}. Refreshes every 5 s.</p>
      <div class="row" role="group" aria-label="Filter by state" style="margin-bottom:12px">${states.map((s) => `<button data-s="${s}" aria-pressed="${s === filter}" ${s === filter ? 'class="primary"' : ""}>${esc(s === "all" ? "All" : STATE[s] || s)} ${s === "all" ? OV.studies.length : OV.counts[s]}</button>`).join("")}</div>
      <div class="panel" style="padding:0;overflow-x:auto"><table><thead><tr><th>Study</th><th>State</th><th>Subject</th><th>Draft type</th><th>Source</th><th>Draft</th><th>Updated</th></tr></thead><tbody>
      ${rows.map((s) => `<tr><td><a href="#desk-study-${s.id}"><code>${short(s.id)}</code></a></td><td><span class="tag s-${s.state}">${esc(STATE[s.state] || s.state)}</span></td><td>${s.subject ?? "?"}</td>
        <td>${esc(TASK[s.task] || s.task || "")}</td><td>${s.split === "upload" ? "Uploaded scan" : s.source?.startsWith("review-app") ? "Catalog, from this app" : "Catalog"}</td><td>${esc((s.draft || "").slice(0, 90))}</td><td style="white-space:nowrap">${ago(s.updated_ts)}</td></tr>`).join("")}</tbody></table></div>`;
    R.querySelectorAll("button[data-s]").forEach((b) => b.onclick = () => { filter = b.dataset.s; draw(); });
  };
  poll(async () => { await overview(); draw(); }, 5000);
}

// ---------------- One study
const STEPS = [["UPLOADED", "Uploaded"], ["VALIDATED", "Validated"], ["QUEUED", "Queued"], ["GENERATING", "Generating"], ["REVIEW", "Review"], ["COMPLETED", "Report stored"]];
function steps(s) {
  const st = s.status?.state || "UPLOADED", types = new Set(s.events.map((e) => e.type)), reviewed = types.has("ReviewRequested");
  const reached = {UPLOADED: types.has("StudyUploaded"), VALIDATED: types.has("StudyValidated"), QUEUED: types.has("DraftRequested"),
    GENERATING: types.has("DraftGenerated"), REVIEW: types.has("ReviewApproved") || types.has("ReviewEdited"), COMPLETED: st === "COMPLETED"};
  const now = {UPLOADED: "UPLOADED", VALIDATED: "VALIDATED", QUEUED: "QUEUED", RETRY_WAIT: "QUEUED", GENERATING: "GENERATING", GENERATED: "COMPLETED", NEEDS_REVIEW: "REVIEW"}[st];
  return `<div class="steps" role="list">${STEPS.filter(([k]) => k !== "REVIEW" || reviewed || st === "NEEDS_REVIEW").map(([k, t]) => {
    const cls = st === "DEAD" && !reached[k] ? "fail" : reached[k] ? "done" : k === now ? "now" : "";
    return `<div role="listitem" class="step ${cls}">${t}${cls === "now" ? " …" : ""}</div>`; }).join("")}</div>`;
}
function reviewBox(s) {
  const st = s.status?.state;
  if (st !== "NEEDS_REVIEW" && st !== "DEAD") return "";
  const draft = s.pending?.draft ?? "";
  if (st === "DEAD") return `<section class="panel noprint"><h2>Send back to the GPU?</h2><p class="muted">This study is a dead letter${s.dead ? `: ${esc(REASON[s.dead.reason] || s.dead.reason)} at the ${esc(s.dead.stage)} stage` : ""}. It has been sent back ${s.status.n_requeues || 0} of 3 times.</p>
    <label for="r-note">Note <span class="hint">optional</span></label><input id="r-note" type="text" maxlength="500"><div class="row" style="margin-top:12px"><button class="primary" data-a="requeue">Send back to the GPU</button></div><div id="r-msg" aria-live="polite"></div></section>`;
  return `<section class="panel noprint" aria-labelledby="h-rv"><h2 id="h-rv">Your decision</h2>
    <p class="muted" style="margin-top:0">Flagged: ${s.status.review_flags.map((f) => esc(FLAG[f] || f)).join(", ") || "?"}. Nothing is stored until you decide.</p>
    <label for="r-draft">Report text <span class="hint">edit it to correct the model; unchanged text counts as approval</span></label>
    <textarea id="r-draft">${esc(draft)}</textarea>
    <label for="r-reason">Reason, if you reject</label><select id="r-reason"><option value="not_diagnostic">Not diagnostic</option><option value="wrong_scan">Wrong scan or subject</option><option value="poor_quality">Scan quality too poor</option><option value="other">Other (explain in the note)</option></select>
    <label for="r-note">Note <span class="hint">optional, stored with the decision</span></label><input id="r-note" type="text" maxlength="500">
    <div class="row" style="margin-top:14px"><button class="primary" data-a="approve" id="r-ok">Approve</button><button data-a="requeue">Send back to the GPU</button><button class="danger" data-a="reject">Reject</button></div>
    <div id="r-msg" aria-live="polite"></div></section>`;
}
async function viewStudy(id) {
  let decided = null;
  poll(async () => {
    let s;
    try { s = await api(`/api/study/${id}`); }
    catch (e) { $("#main").innerHTML = `<h1>Study ${short(id)}</h1><div class="panel">${esc(e.message)} Retrying every 2 s.</div>`; return; }
    const st = s.status?.state || "UPLOADED", r = s.request || {}, rep = s.report;
    const keep = R.activeElement && (["r-draft", "r-note", "r-reason"].includes(R.activeElement.id) || R.activeElement.dataset?.armed);
    if (keep) return; // never redraw under a reviewer who is typing
    const final = rep ? `<div class="draft">${esc(rep.draft)}</div>${rep.review === "edited" ? `<p class="muted" style="font-size:14px">The model wrote: <s>${esc(rep.model_draft || "(empty)")}</s></p>` : ""}` :
      s.pending ? `<div class="draft">${esc(s.pending.draft || "(empty draft)")}</div><p class="muted" style="font-size:14px">Draft, not yet a report: waiting for review.</p>` :
      st === "DEAD" ? `<p>${esc(REASON[s.dead?.reason] || s.dead?.reason || "Ended as a dead letter")}${s.dead ? ` at the ${esc(s.dead.stage)} stage` : ""}.</p>` : `<p class="muted">No draft yet.</p>`;
    $("#main").innerHTML = `<div class="row noprint" style="justify-content:space-between"><h1>Study <code>${short(id)}</code> <span class="tag s-${st}" style="font-size:14px;vertical-align:middle">${esc(STATE[st] || st)}</span></h1>
        <div class="row">${rep ? `<a href="#desk-report-${id}"><button>Report</button></a>` : ""}</div></div>
      ${steps(s)}${decided ? `<div class="msg ok">${esc(decided)} sent. The orchestrator applies it in a few seconds.</div>` : ""}
      <div class="grid3" style="margin-top:16px">
        <div>
          <section class="panel"><h2>Request</h2><dl class="kv"><dt>Subject</dt><dd>${r.subject ?? "?"}</dd><dt>Scan</dt><dd>${r.split === "upload" ? `Uploaded${s.upload?.filename ? `: ${esc(s.upload.filename)}` : ""}${s.upload?.uploader ? ` by ${esc(s.upload.uploader)}` : ""}` : `Catalog trial ${esc(r.sample || "?")}`}</dd>
            <dt>Draft type</dt><dd>${esc(TASK[r.task] || r.task || "?")}</dd>${s.question ? `<dt>Asked</dt><dd>${esc(s.question)}${s.choices ? `<br>${s.choices.map((c, k) => `${"ABCD"[k]}. ${esc(c)}`).join("<br>")}` : ""}</dd>` : ""}
            <dt>Priority</dt><dd>${esc(r.priority || "routine")}</dd><dt>Study id</dt><dd><code style="font-size:12px">${esc(id)}</code></dd></dl>
            ${s.scan ? `<h3>Scan</h3>${heat(s.scan)}` : ""}
            ${s.answers ? `<h3>Answer key (catalog trials only, never shown to the model)</h3><ul style="margin:0;padding-left:18px;font-size:14px">${s.answers.map((a) => `<li>${esc(a)}</li>`).join("")}</ul>` : ""}</section>
        </div>
        <div>
          <section class="panel"><h2>${rep ? "Report" : "Draft"}</h2>${final}
            ${rep ? `<p class="muted" style="font-size:13px">${esc(rep.worker)} on ${esc(rep.gpu)} · ${rep.review && rep.review !== "auto" ? `${esc(rep.review)} by ${esc(rep.reviewer)}` : "stored without review"}</p>` : ""}</section>
          ${reviewBox(s)}
          <section class="panel"><h2>Events</h2><p class="muted" style="margin-top:0;font-size:13px">${MOCK ? "Simulated in your browser, with the same event types and producers as the real pipeline." : "From the Delta events table, a few seconds behind Kafka. Refreshes every 2 s."}</p>
            <table class="ev"><tbody>${s.events.map((e) => `<tr><td style="white-space:nowrap" class="muted">${new Date(e.ts * 1000).toLocaleTimeString()}</td><td><b>${esc(e.type)}</b>${e.attempt ? ` <span class="muted">attempt ${e.attempt}</span>` : ""}</td><td class="muted">${esc(e.producer)}</td>
              <td><details><summary>payload</summary><pre>${esc(JSON.stringify(e.payload, null, 1))}</pre></details></td></tr>`).join("")}</tbody></table></section>
        </div>
      </div>`;
    R.querySelectorAll("button[data-a]").forEach((b) => b.onclick = async () => {
      const who = me.value.trim(); if (!who) { me.focus(); $("#r-msg").innerHTML = `<div class="msg err">Enter your name at the top first: every decision records who made it.</div>`; return; }
      let action = b.dataset.a; const txt = $("#r-draft")?.value.trim();
      if (action === "approve" && txt != null && txt !== (s.pending?.draft ?? "").trim()) action = "edit";
      if (action === "reject" && !b.dataset.armed) {   // two clicks instead of confirm(), which sandboxed pages cannot show
        b.dataset.armed = "1"; b.textContent = "Click again to reject"; $("#r-msg").innerHTML = `<div class="msg">Rejecting ends the study as a dead letter. It can still be sent back to the GPU later.</div>`; return;
      }
      R.querySelectorAll("button[data-a]").forEach((x) => x.disabled = true);
      try {
        await api(`/api/review/${id}`, {method: "POST", body: JSON.stringify({action, reviewer: who, draft: txt, reason: $("#r-reason")?.value, note: $("#r-note")?.value})});
        decided = {approve: "Approval", edit: "Correction", reject: "Rejection", requeue: "Send-back"}[action]; R.activeElement?.blur();
      } catch (e) { $("#r-msg").innerHTML = `<div class="msg err">${esc(e.message)}</div>`; R.querySelectorAll("button[data-a]").forEach((x) => x.disabled = false); }
    });
    const ta = $("#r-draft"), ok = $("#r-ok");
    if (ta && ok) ta.oninput = () => { ok.textContent = ta.value.trim() !== (s.pending?.draft ?? "").trim() ? "Save correction" : "Approve"; };
    if (["COMPLETED", "DEAD"].includes(st) && !decided) clearTimeout(timer);
  }, 2000);
}

// ---------------- Printable report
async function viewReport(id) {
  clearTimeout(timer);
  const s = await api(`/api/study/${id}`), r = s.request || {}, rep = s.report;
  if (!rep) { $("#main").innerHTML = `<div class="panel">No report stored for this study yet. <a href="#desk-study-${id}">Back to the study</a></div>`; return; }
  const ev = (t) => s.events.find((e) => e.type === t);
  const dec = [...s.reviews].reverse().find((x) => ["ReviewApproved", "ReviewEdited"].includes(x.type));
  $("#main").innerHTML = `<div class="row noprint" style="justify-content:space-between;max-width:780px;margin:0 auto 12px"><a href="#desk-study-${id}">← Study</a>${MOCK ? "" : `<button class="primary" onclick="print()">Print or save as PDF</button>`}</div>
  <article class="report panel"><h1>fMRI decoding report</h1><p class="muted" style="margin:0">NeuroStream · study ${esc(id)}</p>
    <div class="warn">Research prototype. The text is decoded from brain activity by a language model (MindLLM) and describes what the subject was likely seeing; it is not a medical finding.</div>
    <dl class="kv" style="margin-top:16px"><dt>Subject</dt><dd>${r.subject}</dd><dt>Scan</dt><dd>${r.split === "upload" ? `Uploaded scan ${esc(r.sample)}${s.upload?.filename ? ` (${esc(s.upload.filename)})` : ""}, sha256 ${esc((s.upload?.sha256 || "").slice(0, 16))}…` : `Catalog trial ${esc(r.sample)} (${esc(r.split)})`}</dd>
      <dt>Requested</dt><dd>${esc(TASK[r.task] || r.task)}${s.question ? `: ${esc(s.question)}` : ""}</dd>${s.choices ? `<dt>Choices</dt><dd>${s.choices.map((c, k) => `${"ABCD"[k]}. ${esc(c)}`).join("; ")}</dd>` : ""}
      <dt>Uploaded</dt><dd>${when(ev("StudyUploaded")?.ts)}</dd><dt>Model</dt><dd>${esc(rep.model_version)} on ${esc(rep.gpu)} (${esc(rep.worker)}), attempt ${rep.attempt + 1}</dd></dl>
    <h3>Result</h3><div class="draft">${esc(rep.draft)}</div>
    ${rep.review === "edited" ? `<p class="muted" style="font-size:13px">Corrected by the reviewer. Model output: “${esc(rep.model_draft || "")}”</p>` : ""}
    ${s.scan && !s.scan.error ? `<h3>Scan overview</h3>${heat(s.scan)}` : ""}
    <div class="sign">${rep.review && rep.review !== "auto" ? `<b>${rep.review === "edited" ? "Corrected and signed off" : "Reviewed and approved"}</b> by ${esc(rep.reviewer)}${dec ? `, ${when(dec.ts)}${dec.note ? `. Note: ${esc(dec.note)}` : ""}` : ""}.` : "Stored without human review (no review flag)."} Stored ${when(rep.ts)}.</div>
  </article>`;
}

function route(h) {
  clearTimeout(timer);
  const m = /^desk(?:-(queue|studies|study|report)(?:-(.+))?)?$/.exec(h || "desk") || [];
  const v = m[1] || "new", id = m[2];
  for (const a of R.querySelectorAll(".subnav a")) a.setAttribute("aria-current", a.dataset.v === v ? "page" : "false");
  ({new: viewNew, queue: viewQueue, studies: viewStudies, study: () => viewStudy(id), report: () => viewReport(id)}[v] || viewNew)();
}
return {route};
}

class DeskPage extends Page {
  get needs() { return []; }
  get css() { return CSS; }
  template() {
    return `<nav class="subnav" aria-label="Review desk"><a href="#desk" data-v="new">New study</a><a href="#desk-queue" data-v="queue">Review queue<span class="n" id="nq" hidden></span></a><a href="#desk-studies" data-v="studies">All studies</a>
      <span class="who"><label for="me" style="margin:0;font-weight:500">Your name</label><input id="me" type="text" placeholder="e.g. dr-rao" autocomplete="name"></span></nav>
      <div id="demo" hidden></div><div id="main" tabindex="-1"></div>`;
  }
  async mount() {
    if (!window.NS_LIVE && !window.NS_MOCK) { window.NS_MOCK_DATA = "data/desk.json"; await import("../lib/desk-mock.js"); }
    this.app = makeApp(this, this.root);
    this.app.route(this.dataset.route || "desk");
  }
  route(r) { this.app?.route(r); }
}
customElements.define("ns-page-desk", DeskPage);
