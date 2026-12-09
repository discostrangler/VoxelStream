// Review page: the human-review workflow of the recorded run. Which drafts were flagged and why, what the
// reviewer decided for each (approve, edit, reject, send back to the GPU), redrives of dead studies, and what
// `review.py learn` concluded from those decisions. Reads the same workflow.json as the Event pipeline page.
// Route: #review.
import {Page, esc, nf} from "../lib/ns-page.js";
import {TASK, REASON} from "../lib/ns-ui.js";

const DEC = {ReviewApproved: ["Approved", "var(--em)"], ReviewEdited: ["Edited", "var(--warn)"],
             ReviewRejected: ["Rejected", "var(--bad)"], StudyRequeued: ["Sent back to the GPU", "var(--ink2)"], pending: ["Still waiting", "var(--line)"]};
const FLAG = {audit_sample: "Random audit", empty_draft: "Empty draft", repetitive_draft: "Repetitive draft", after_retry: "Needed a retry"};
const short = (id) => String(id || "").slice(0, 8);

class ReviewPage extends Page {
  get needs() { return ["workflow"]; }
  get css() { return `
    .kpis{display:grid;grid-template-columns:repeat(6,minmax(0,1fr));gap:10px;margin:6px 0 4px}
    .kpi{border:1px solid var(--line);border-radius:10px;padding:10px 12px;background:var(--panel)}
    .kpi b{display:block;font:700 26px/1.1 var(--display);font-variant-numeric:tabular-nums}
    .kpi span{font-size:13px;color:var(--ink2)}
    .two{display:grid;grid-template-columns:minmax(0,1.15fr) minmax(0,1fr);gap:22px}
    .bars{display:grid;gap:12px;margin-top:8px}
    .bar .lab{display:flex;justify-content:space-between;font-size:14px;margin-bottom:4px}
    .bar .lab b{font-weight:600}
    .stack{display:flex;height:26px;border-radius:6px;overflow:hidden;gap:2px;background:var(--well)}
    .stack i{display:grid;place-items:center;color:#fff;font:600 12px var(--display);font-style:normal;min-width:22px}
    .legend{display:flex;flex-wrap:wrap;gap:6px 14px;font-size:13px;margin-top:10px}
    .legend span{display:flex;gap:6px;align-items:center}.legend i{width:10px;height:10px;border-radius:2px;display:inline-block}
    .pol{display:grid;grid-template-columns:auto minmax(0,1fr) minmax(0,1fr);gap:6px 14px;font-size:14px;margin-top:8px}
    .pol .h{font-weight:600;color:var(--ink2);font-size:13px}
    .chg{color:var(--em-ink);font-weight:600}
    .filters{display:flex;flex-wrap:wrap;gap:8px;margin:6px 0 12px}
    .filters button{font:600 13px var(--display);border:1px solid var(--line);background:var(--panel);color:var(--ink);border-radius:999px;min-height:36px;padding:0 14px;cursor:pointer}
    .filters button[aria-pressed="true"]{background:var(--ink);color:var(--env);border-color:var(--ink)}
    .cards{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:14px}
    .card{border:1px solid var(--line);border-radius:10px;padding:12px 14px;background:var(--panel);font-size:14px}
    .card h3{display:flex;gap:8px;align-items:center;justify-content:space-between;margin:0 0 6px;font-size:15px}
    .card .tag{font:600 12px var(--display);color:#fff;border-radius:5px;padding:2px 9px;white-space:nowrap}
    .card .meta{color:var(--ink2);font-size:13px}
    .card .txt{margin:6px 0 0}.card .txt s{color:var(--ink2)}
    .card .k{font-weight:600;color:var(--ink2);font-size:12px;text-transform:none;display:block;margin-top:8px}
    .more{margin-top:12px}
    @media (max-width:1000px){.kpis{grid-template-columns:repeat(3,minmax(0,1fr))}.two,.cards{grid-template-columns:minmax(0,1fr)}}
    @media (max-width:520px){.kpis{grid-template-columns:repeat(2,minmax(0,1fr))}.pol{grid-template-columns:minmax(0,1fr)}}
  `; }

  items() {
    // one item per review request (study, attempt) with the decision that followed; plus redrives of dead studies
    const out = [];
    for (const s of this.d.workflow.studies) {
      const rs = s.reviews || [];
      rs.forEach((r, k) => {
        if (r.type === "ReviewRequested") {
          const d = rs.slice(k + 1).find((x) => x.type !== "ReviewRequested" && x.attempt === r.attempt);
          out.push({s, req: r, dec: d, kind: d ? d.type : "pending"});
        } else if (r.type === "StudyRequeued" && !rs.slice(0, k).some((x) => x.type === "ReviewRequested" && x.attempt === r.attempt)) {
          out.push({s, req: null, dec: r, kind: "redrive"});
        }
      });
    }
    return out.sort((a, b) => (a.dec?.t ?? 1e9) - (b.dec?.t ?? 1e9));
  }

  template() {
    const W = this.d.workflow, a = W.meta.accounting || {}, rv = a.review || {}, L = W.meta.learn, it = this.all = this.items();
    if (!it.length) return `<div class="head"><h1>Human review</h1><p>This recording ran without the review workflow.</p></div>`;
    const c = (k) => it.filter((x) => x.kind === k).length;
    const redrive = it.filter((x) => x.kind === "redrive");
    const reqs = it.filter((x) => x.req);
    const waits = reqs.filter((x) => x.dec).map((x) => x.dec.t - x.req.t).sort((p, q) => p - q);
    const med = waits.length ? waits[Math.floor(waits.length / 2)] : null;
    const real = W.meta.model !== "dry-run";
    this.filter = "all";
    return `
    <div class="head"><h1>Human review: flagged drafts wait for a person</h1>
      <p>${real ? "MindLLM" : "Placeholder (dry-run)"} drafts that trip a review flag do not go into the reports table. They wait in <b>NEEDS_REVIEW</b> until a reviewer approves them, corrects them, rejects them, or sends the study back to the GPU. Dead studies can be sent back too. Every decision is an event on study.events, so it is replayable and audited. In this run <b>${nf(reqs.length)} drafts were flagged</b>, and <b>${nf(rv.unreviewed_flagged_reports ?? 0)}</b> of them reached the reports table without a decision.</p></div>
    <div class="kpis">
      <div class="kpi"><b>${nf(reqs.length)}</b><span>drafts flagged</span></div>
      <div class="kpi"><b style="color:var(--em-ink)">${nf(c("ReviewApproved"))}</b><span>approved as written</span></div>
      <div class="kpi"><b style="color:var(--warn)">${nf(c("ReviewEdited"))}</b><span>corrected by the reviewer</span></div>
      <div class="kpi"><b style="color:var(--bad)">${nf(c("ReviewRejected"))}</b><span>rejected (dead letter)</span></div>
      <div class="kpi"><b>${nf(c("StudyRequeued") + redrive.length)}</b><span>sent back to the GPU${redrive.length ? `, ${redrive.length} of them dead studies` : ""}</span></div>
      <div class="kpi"><b>${med == null ? "–" : `${nf(med, 0)} s`}</b><span>median wait for a decision</span></div>
    </div>
    <div class="two">
      ${this.glass(`<h2>Why drafts were flagged, and what the reviewer did</h2><p class="sub">One bar per flag; a draft can carry more than one flag.</p>
        <div class="bars">${this.flagBars(reqs)}</div>
        <div class="legend">${["ReviewApproved", "ReviewEdited", "ReviewRejected", "StudyRequeued", "pending"].map((k) => `<span><i style="background:${DEC[k][1]}"></i>${DEC[k][0]}</span>`).join("")}</div>
        <p class="note">${real ? "" : "Dry-run drafts are placeholders, so the simulated reviewer approves or edits them half and half. "}The reviewer in this recording is simulated: it checks each draft against the answer key, which the model never sees. A QA answer that matches, or a caption sharing a content word with a reference, is approved; otherwise the reviewer edits it to the first reference. Empty drafts are sent back to the GPU, and every 12th draft is rejected to exercise that path.</p>`)}
      ${this.glass(`<h2>What the system learned from the reviews</h2><p class="sub"><code>review.py learn</code> after the run: outcomes per flag, a policy suggestion, and a feedback set for fine-tuning.</p>
        ${L ? this.learnPanel(L) : `<p class="muted">No learn output in this recording.</p>`}`)}
    </div>
    ${this.glass(`<h2>Every review in this run</h2><p class="sub">Oldest decision first. Select a study id to trace all of its events on the Event pipeline page.</p>
      <div class="filters" id="filters">${[["all", "All"], ["ReviewApproved", "Approved"], ["ReviewEdited", "Edited"], ["ReviewRejected", "Rejected"], ["StudyRequeued", "Sent back"], ["redrive", "Dead, redriven"], ["pending", "Waiting"]]
        .filter(([k]) => k === "all" || c(k) || (k === "redrive" && redrive.length)).map(([k, t]) => `<button type="button" data-f="${k}" aria-pressed="${k === "all"}">${t} <span class="muted">${k === "all" ? it.length : k === "redrive" ? redrive.length : c(k)}</span></button>`).join("")}</div>
      <div class="cards" id="cards"></div><div class="more" id="more"></div>`)}`;
  }

  flagBars(reqs) {
    const by = {};
    for (const x of reqs) for (const f of x.req.flags || ["?"]) ((by[f] ||= {})[x.kind] = (by[f][x.kind] || 0) + 1);
    return Object.entries(by).sort((p, q) => sum(q[1]) - sum(p[1])).map(([f, d]) => {
      const n = sum(d);
      return `<div class="bar"><div class="lab"><b>${esc(FLAG[f] || f)}</b><span>${nf(n)} drafts${d.ReviewApproved != null || n ? ` · ${Math.round(100 * (d.ReviewApproved || 0) / n)}% approved` : ""}</span></div>
        <div class="stack" role="img" aria-label="${esc(FLAG[f] || f)}: ${Object.entries(d).map(([k, v]) => `${DEC[k][0]} ${v}`).join(", ")}">${["ReviewApproved", "ReviewEdited", "ReviewRejected", "StudyRequeued", "pending"].filter((k) => d[k])
          .map((k) => `<i style="flex:${d[k]};background:${DEC[k][1]}" title="${DEC[k][0]}: ${d[k]}">${d[k]}</i>`).join("")}</div></div>`;
    }).join("");
  }

  learnPanel(L) {
    const now = L.policy_now || {}, sug = L.policy_suggested || {}, fb = L.feedback_rows || {};
    const auto = (p) => (p.auto_approve || []).map((f) => FLAG[f] || f).join(", ") || "none";
    const row = (k, a, b) => `<span>${k}</span><span>${a}</span><span class="${a !== b ? "chg" : ""}">${b}</span>`;
    return `<div class="pol"><span class="h">Setting</span><span class="h">During the run</span><span class="h">Suggested next</span>
        ${row("Random audit", `${nf(now.sample_pct ?? 0, 0)}% of drafts`, `${nf(sug.sample_pct ?? 0, 0)}% of drafts`)}
        ${row("Flags that skip review", esc(auto(now)), esc(auto(sug)))}</div>
      <p class="note" style="margin-top:10px">${esc(L.sample_pct_change || "")}. A flag stops being reviewed only after at least the minimum number of decisions with 95% or more approved; "empty draft" is never auto-approved. The orchestrator reads the policy file when it starts.</p>
      <p style="font-size:14px;margin-top:10px"><b>Feedback set:</b> ${nf(fb.edited || 0)} corrected and ${nf(fb.approved || 0)} approved drafts, each with the model's own text, saved as Parquet next to the lake. With enough of them this is training data for a LoRA fine-tune of MindLLM (not run here).</p>`;
  }

  mount() {
    const draw = () => {
      const f = this.filter, list = this.all.filter((x) => f === "all" || x.kind === f);
      const lim = this.lim || 24;
      this.$("#cards").innerHTML = list.slice(0, lim).map((x) => this.card(x)).join("");
      this.$("#more").innerHTML = list.length > lim ? `<button type="button" class="btn" id="mb" style="min-height:40px">Show ${Math.min(24, list.length - lim)} more of ${list.length - lim}</button>` : "";
      const mb = this.$("#mb"); if (mb) mb.onclick = () => { this.lim = lim + 24; draw(); };
    };
    for (const b of this.$$("#filters button")) b.onclick = () => {
      this.filter = b.dataset.f; this.lim = 24;
      for (const o of this.$$("#filters button")) o.setAttribute("aria-pressed", String(o === b));
      draw();
    };
    draw();
  }

  card({s, req, dec, kind}) {
    const [label, col] = kind === "redrive" ? ["Dead study sent back", "var(--ink2)"] : DEC[kind];
    const what = `Subject ${s.subject} · ${esc(TASK[s.task] || s.task || "")}`;
    const model = req ? req.draft : null;
    const final = kind === "ReviewEdited" ? dec.draft : null;
    const wait = req && dec ? `decided after ${nf(dec.t - req.t, 0)} s` : req ? "no decision yet" : "";
    const out = s.state === "COMPLETED" ? `final: report stored${s.review === "edited" ? " (edited text)" : ""}` : s.state === "DEAD" ? `final: dead letter${s.dead_reason ? `, ${esc(REASON[s.dead_reason] || s.dead_reason)}` : ""}` : `final: ${esc(s.state || "?")}`;
    return `<div class="card"><h3><a href="#flow-${short(s.id)}"><code>${esc(short(s.id))}</code></a><span class="tag" style="background:${col}">${esc(label)}</span></h3>
      <div class="meta">${what} · attempt ${req ? req.attempt : dec.attempt}${req?.flags ? ` · ${esc(req.flags.map((f) => FLAG[f] || f).join(", "))}` : ""}</div>
      ${s.question ? `<span class="k">Asked</span><div class="txt">${esc(s.question)}</div>` : ""}
      ${req ? `<span class="k">The model wrote</span><div class="txt">${final != null ? `<s>${esc(model || "(empty)")}</s>` : esc(model || "(empty)")}</div>` : `<span class="k">Why it was dead</span><div class="txt">${esc(dec.note || "")}</div>`}
      ${final != null ? `<span class="k">Reviewer's correction</span><div class="txt">${esc(final)}</div>` : ""}
      ${kind === "ReviewRejected" ? `<span class="k">Reason</span><div class="txt">${esc(dec.reason || "")}</div>` : ""}
      ${s.answers?.length ? `<span class="k">Answer key (grading only)</span><div class="txt meta">${esc(s.answers.slice(0, 2).join(" · "))}</div>` : ""}
      <div class="meta" style="margin-top:8px">${[dec?.reviewer ? `by ${esc(dec.reviewer)}` : "", wait, out].filter(Boolean).join(" · ")}</div></div>`;
  }
}
const sum = (d) => Object.values(d).reduce((p, q) => p + q, 0);
customElements.define("ns-page-review", ReviewPage);
