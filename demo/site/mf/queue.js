import {GlassPanel, esc, nf} from "../lib/ns-ui.js";

const MAX_DOTS = 36;
class Queue extends GlassPanel {
  get css() { return `
    .topics{display:grid;gap:10px}
    .topic{display:grid;grid-template-columns:8.5em minmax(0,1fr) auto;gap:10px;align-items:center;background:var(--well);border-radius:16px;padding:10px 12px}
    .name{font:600 14px "Inter Tight",sans-serif}
    .name small{display:block;font:400 12px Inter,sans-serif;color:var(--ink2)}
    .lanes{display:grid;gap:5px}
    .lane{display:grid;grid-template-columns:2em minmax(0,1fr);gap:6px;align-items:center;font-size:12px;color:var(--ink2)}
    .dots{display:flex;flex-wrap:wrap;gap:4px;min-height:12px;align-items:center}
    .dot{width:10px;height:10px;border-radius:50%;background:var(--coral);box-shadow:0 0 8px color-mix(in srgb,var(--coral) 60%,transparent)}
    .dot.you{background:var(--cyan);box-shadow:0 0 10px var(--cyan);width:12px;height:12px}
    .more{font-size:12px;color:var(--ink2)}
    .off{font:600 20px "Inter Tight",sans-serif;font-variant-numeric:tabular-nums;text-align:right;white-space:nowrap}
    .off small{display:block;font:400 12px Inter,sans-serif;color:var(--ink2)}
    .tail{margin-top:12px}
    .tail h3{font:600 13px Inter,sans-serif;color:var(--ink2);margin:0 0 6px}
    .log{display:grid;gap:4px;margin:0;padding:0;list-style:none;font-size:13px}
    .log li{display:grid;grid-template-columns:7.5em minmax(0,1fr);gap:8px;padding:4px 10px;border-radius:10px;background:var(--well)}
    .log .tp{font-weight:600;white-space:nowrap}
    .log .tp.dl{color:var(--bad)}
    @media (max-width:520px){.topic{grid-template-columns:minmax(0,1fr) auto}.topic .lanes,.topic>.dots{grid-column:1/-1;order:3}}
  `; }
  template() { return `<h2>Kafka topics</h2><p class="sub">Every hop is a durable, replayable log. Dots are requests waiting; numbers are end offsets.</p><div class="topics" id="t"></div>
    <div class="tail"><h3>Log tail, newest first</h3><ul class="log" id="log"></ul></div>`; }
  reset() { this.tail = []; this.wait = new Map(); this.lanes = [new Map(), new Map(), new Map(), new Map()]; this.n = {req: 0, val: 0, res: 0, dl: 0}; }
  apply({type, e}) {
    const at = e.partition != null ? `p${e.partition}${e.offset != null ? " @ " + e.offset : ""}` : "";
    const line = {upload: ["requests", `${e.id} appended`], validated: ["validated", `${e.id} appended to ${at}`],
                  gen_start: ["validated", `${e.id} at ${at} read by ${e.worker}`], gen_end: ["results", `${e.id} draft from ${e.worker}`],
                  dead: ["dead-letter", `${e.id} appended at ${e.stage}`]}[type];
    if (line) { this.tail.unshift(line); this.tail.length = Math.min(this.tail.length, 6); }
    if (type === "upload") { this.n.req++; this.wait.set(e.id, e); }
    else if (type === "validated") { this.wait.delete(e.id); this.n.val++; this.lanes[e.partition ?? 0].set(e.id, e); }
    else if (type === "dead") { this.wait.delete(e.id); this.n.dl++; }
    else if (type === "gen_start") { this.lanes.forEach((l) => l.delete(e.id)); }
    else if (type === "gen_end") { this.n.res++; }
  }
  dots(m) {
    const arr = [...m.values()], shown = arr.slice(-MAX_DOTS);
    return shown.map((e) => `<span class="dot${e.sim ? " you" : ""}" title="${e.id}"></span>`).join("") + (arr.length > MAX_DOTS ? `<span class="more">+${arr.length - MAX_DOTS}</span>` : "");
  }
  render() {
    const waitingGpu = this.lanes.reduce((s, l) => s + l.size, 0);
    this.$("#t").innerHTML = `
      <div class="topic"><div class="name">requests<small>${nf(this.wait.size)} waiting for Spark</small></div>
        <div class="dots">${this.dots(this.wait)}</div><div class="off">${nf(this.n.req)}<small>uploads</small></div></div>
      <div class="topic"><div class="name">validated<small>${nf(waitingGpu)} waiting for a GPU</small></div>
        <div class="lanes">${this.lanes.map((l, i) => `<div class="lane"><span>p${i}</span><div class="dots">${this.dots(l)}</div></div>`).join("")}</div>
        <div class="off">${nf(this.n.val)}<small>passed</small></div></div>
      <div class="topic"><div class="name">results<small>finished drafts</small></div><div></div><div class="off">${nf(this.n.res)}<small>drafts</small></div></div>
      <div class="topic"><div class="name">dead-letter<small>with a reason</small></div><div></div><div class="off">${nf(this.n.dl)}<small>requests</small></div></div>`;
    this.$("#log").innerHTML = this.tail.length ? this.tail.map(([tp, txt]) => `<li><span class="tp${tp === "dead-letter" ? " dl" : ""}">${tp}</span><span>${esc(txt)}</span></li>`).join("") : `<li class="empty">No messages yet</li>`;
  }
}
customElements.define("ns-queue", Queue);
