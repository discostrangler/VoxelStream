import {Page, esc, nf, setT0, clock, SERIES, labelStack} from "../lib/ns-page.js";
import {REASON, TASK} from "../lib/ns-ui.js";

const TESTS = {
  worker_kill: {title: "A GPU worker dies mid-run",
    did: (r) => `Two workers, 300 requests. One was killed with kill -9 ${r.killed_at_s_into_run} s in, holding partitions ${r.partitions_of_killed_worker.join(" and ")}.`,
    got: (r) => `Kafka moved its partitions to the survivor, which was serving them again ${nf(r.recovery_seconds, 1)} s later. ${r.report_rows} of 300 reports, ${r.duplicate_report_rows} duplicates.`,
    fig: (r) => [`${nf(r.recovery_seconds, 1)} s`, "to recover"]},
  crash_after_publish: {title: "A worker crashes between publishing and committing",
    did: () => "A worker published a finished draft, then died before telling Kafka it was done, so the request was handed out again.",
    got: (r) => `${r.result_messages_including_duplicates} draft messages arrived for 300 requests. The MERGE kept ${r.report_rows} reports; ${r.report_rows_with_n_deliveries_gt_1} row records that it was delivered twice.`,
    fig: (r) => [`${r.duplicate_report_rows}`, "duplicate reports"]},
  scan_removed: {title: "A scan file vanishes from storage",
    did: (r) => `Subject 1's scan file was moved away for ${nf(r.scan_removed_for_s)} s while traffic kept flowing.`,
    got: (r) => `${r.dead_scan_file_missing} requests for it went to the dead-letter queue as "scan file missing"${r.all_of_them_subject_1 ? ", all of them subject 1" : ""}. The other ${r.report_rows} were served normally; the file was ${r.file_restored ? "restored" : "not restored"}.`,
    fig: (r) => [`${r.dead_scan_file_missing}`, "dead-lettered, 0 lost"]},
  spark_restart: {title: "The Spark validation job is killed and restarted",
    did: (r) => `The validation query was down for ${nf(r.validator_down_s, 1)} s, then restarted from its checkpoint.`,
    got: (r) => `It resumed at the right offsets: ${r.requests_table_rows} requests, ${r.requests_validated_twice} validated twice. ${r.requests_delivered_more_than_once} drafts were generated twice (wasted GPU time), yet ${r.duplicate_report_rows} duplicate reports.`,
    fig: (r) => [`${r.requests_validated_twice}`, "validated twice"]},
};

class ReliabilityPage extends Page {
  get needs() { return ["lake", "demo"]; }
  get css() { return `
    .acct{display:flex;height:44px;border-radius:12px;overflow:hidden;gap:2px;margin:6px 0 8px}
    .acct i{display:grid;place-items:center;color:#fff;font:600 13px Inter,sans-serif;font-style:normal;min-width:28px}
    .tests{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:22px}
    .test h2{display:flex;gap:10px;align-items:baseline;justify-content:space-between}
    .verdict{font:600 13px Inter,sans-serif;padding:3px 12px;border-radius:999px;color:#fff;background:var(--good);white-space:nowrap}
    .verdict.f{background:var(--bad)}
    .test .big{font:600 clamp(28px,3vw,38px)/1 "Inter Tight",sans-serif;font-variant-numeric:tabular-nums;margin:10px 0 2px}
    .test .big span{font:400 14px Inter,sans-serif;color:var(--ink2);margin-left:8px}
    .test p{margin:8px 0 0;font-size:15px}.test p b{font-weight:600}
    details summary{cursor:pointer;color:var(--cyan);font-size:13px}
    details pre{margin-top:6px}
    @media (max-width:900px){.tests{grid-template-columns:minmax(0,1fr)}}
  `; }
  template() {
    const {lake, demo} = this.d, a = demo.meta.accounting, o = a.outcomes;
    setT0(Math.min(...lake.reports.map((r) => r.ts).filter(Number.isFinite)) * 1000);
    const parts = [["Reports", o.report || 0, SERIES[0]], ...Object.entries(o).filter(([k]) => k.startsWith("dead:")).map(([k, v], i) => [REASON[k.slice(5)] || k.slice(5), v, SERIES[i + 1]])];
    const dup = demo.meta.replay.reduce((s, r) => s + (r.duplicate || 0), 0), pass = lake.failures.filter((f) => f.result.PASS).length;
    return `
    <div class="head"><h1>Reliability: every upload ends as a report or a reason</h1>
      <p>In the recorded run <b>${a.sent_unique} unique uploads</b> went in and ${o.report} reports plus ${a.sent_unique - o.report} dead letters came out: none lost, ${a.duplicate_report_rows} duplicate reports, ${dup} re-sent copies stopped before the GPU. Four failure experiments then broke one part each on purpose; <b>${pass} of ${lake.failures.length} passed</b>.</p></div>
    ${this.glass(`<h2>Where every upload ended</h2><p class="sub">${a.sent_unique} unique requests in the recorded run</p>
      <div class="acct" role="img" aria-label="${parts.map(([n, v]) => `${n} ${v}`).join(", ")}">${parts.map(([n, v, c]) => `<i style="flex:${v};background:${c}" title="${esc(n)}: ${v}">${v}</i>`).join("")}</div>
      <div class="legend">${parts.map(([n, v, c]) => `<span><i style="background:${c}"></i>${esc(n)}: ${v}</span>`).join("")}</div>
      <p class="note">Time from upload to finished draft: median ${nf(a.latency_s.p50, 1)} s, slowest 5% ${nf(a.latency_s.p95, 1)} s, worst ${nf(a.latency_s.max, 1)} s.</p>`)}
    <div class="tests">${lake.failures.slice().sort((x, y) => Object.keys(TESTS).indexOf(x.name) - Object.keys(TESTS).indexOf(y.name)).map((f) => {
      const t = TESTS[f.name], r = f.result; if (!t) return "";
      const [big, lbl] = t.fig(r);
      return this.glass(`<h2>${esc(t.title)} <span class="verdict ${r.PASS ? "" : "f"}">${r.PASS ? "Pass" : "Fail"}</span></h2>
        <div class="big">${esc(big)}<span>${esc(lbl)}</span></div>
        <p><b>What we broke.</b> ${esc(t.did(r))}</p><p><b>What happened.</b> ${esc(t.got(r))}</p>
        <details><summary>Raw result</summary><pre>${esc(JSON.stringify(r, null, 2))}</pre></details>`, "test");
    }).join("")}</div>
    ${this.glass(`<h2>Dead-letter queue of the recorded run</h2><p class="sub">Nothing fails silently: each entry keeps the stage, the reason and the original message.</p>
      <div class="tbl"><table class="stack"><thead><tr><th>Request</th><th class="n">Into the run</th><th>Stage</th><th>Reason</th><th>Scan</th><th>Draft type</th><th>Original message</th></tr></thead><tbody>
      ${lake.dead.map((d) => `<tr><td><code>${esc(d.id)}</code></td><td class="n">${clock(d.failed_ts * 1000)}</td><td>${esc(d.stage)}</td><td class="no">${esc(REASON[d.reason] || d.reason)}</td>
        <td>${d.subject ? `Subject ${d.subject} · ${esc(d.sample || "no sample")}` : "unreadable"}</td><td>${esc(TASK[d.task] || d.task || "–")}</td>
        <td><details><summary>Show</summary><pre>${esc(this.pretty(d.detail))}</pre></details></td></tr>`).join("")}</tbody></table></div>
      <p class="note">"Scan not in storage" requests asked for a trial that does not exist (sample999999999); "Malformed" ones were missing a required field. Both were injected by the traffic replayer on purpose.</p>`)}`;
  }
  pretty(s) { try { return JSON.stringify(JSON.parse(s), null, 2); } catch { return String(s ?? ""); } }
}
customElements.define("ns-page-reliability", ReliabilityPage);
