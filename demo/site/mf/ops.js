import {GlassPanel, NS, nf, secs} from "../lib/ns-ui.js";

const q = (xs, p) => { if (!xs.length) return null; const s = [...xs].sort((a, b) => a - b); return s[Math.min(s.length - 1, Math.floor(p * s.length))]; };

class Ops extends GlassPanel {
  get css() { return `
    .grid{display:grid;grid-template-columns:minmax(0,1.1fr) minmax(0,1.6fr);gap:16px;align-items:stretch}
    .figs{grid-template-columns:repeat(3,minmax(0,1fr));margin:0}
    .fig.bad b{color:var(--bad)}
    .chart{position:relative;min-height:150px}
    .chart svg{position:absolute;inset:0;width:100%;height:100%;overflow:visible}
    .chart text{fill:var(--ink2);font:12px var(--display);font-variant-numeric:tabular-nums}
    .ct{font-size:13px;color:var(--ink2);margin-bottom:4px}
    .tip{position:absolute;pointer-events:none;display:none;background:var(--env2);color:var(--ink);border:1px solid var(--line);border-radius:10px;padding:4px 8px;font-size:12px;white-space:nowrap}
    @media (max-width:760px){.grid{grid-template-columns:minmax(0,1fr)}.figs{grid-template-columns:repeat(2,minmax(0,1fr))}}
  `; }
  template() { return `<h2>Operations</h2><p class="sub">Volume, wait times and failures for the recorded run, computed from the events as they arrive</p>
    <div class="grid"><div class="figs" id="f"></div>
    <div><div class="ct">Requests in the system (received, not yet finished or dead-lettered)</div><div class="chart" id="c"><svg id="s"></svg><div class="tip" id="tip"></div></div></div></div>`; }
  mount() {
    const tl = NS.data.timeline;
    this.T = Math.ceil(Math.max(...tl.map((e) => e.t_gen_end ?? e.t_dead ?? e.t_upload)) + 1);
    this.ro = new ResizeObserver(() => this.draw()); this.ro.observe(this.$("#c"));
    const s = this.$("#s");
    s.addEventListener("pointermove", (ev) => this.hover(ev));
    s.addEventListener("pointerleave", () => { this.$("#tip").style.display = "none"; this.draw(); });
  }
  reset() { this.n = {recv: 0, done: 0, dead: 0}; this.wait = []; this.pts = [[0, 0]]; this.now = 0; this.you = 0; }
  apply({type, e, t}) {
    if (e.sim) { if (type === "upload") this.you++; return; }
    if (type === "upload") this.n.recv++;
    else if (type === "gen_end") { this.n.done++; this.wait.push(e.t_gen_end - e.t_upload); }
    else if (type === "dead") this.n.dead++;
    else return;
    this.pts.push([t, this.n.recv - this.n.done - this.n.dead]);
  }
  onTick({t}) { this.now = t; }
  render() {
    const inSys = this.n.recv - this.n.done - this.n.dead;
    this.$("#f").innerHTML = `
      <div class="fig"><b>${nf(this.n.recv)}</b><span>uploads</span></div>
      <div class="fig"><b>${nf(this.n.done)}</b><span>drafts</span></div>
      <div class="fig bad"><b>${nf(this.n.dead)}</b><span>✗ dead-lettered</span></div>
      <div class="fig"><b>${nf(inSys)}</b><span>in the system</span></div>
      <div class="fig"><b>${secs(q(this.wait, .5))}</b><span>median wait</span></div>
      <div class="fig"><b>${secs(q(this.wait, .95))}</b><span>slowest 5%</span></div>`;
    this.draw();
  }
  geom() {
    const s = this.$("#s"), W = s.clientWidth, H = s.clientHeight, m = {l: 34, r: 10, t: 8, b: 22};
    const ymax = Math.max(10, Math.ceil(Math.max(...this.pts.map((p) => p[1])) / 10) * 10);
    return {s, W, H, m, ymax, X: (x) => m.l + x / this.T * (W - m.l - m.r), Y: (y) => H - m.b - y / ymax * (H - m.t - m.b)};
  }
  draw(hi) {
    if (!this.pts) return;
    const {s, W, H, m, ymax, X, Y} = this.geom();
    if (W < 60 || H < 40) return;
    let d = `M${X(0)},${Y(0)}`;
    for (let i = 1; i < this.pts.length; i++) d += `H${X(this.pts[i][0]).toFixed(1)}V${Y(this.pts[i][1]).toFixed(1)}`;
    const end = this.pts[this.pts.length - 1];
    const ticks = [0, ymax / 2, ymax].map((v) => `<line x1="${m.l}" x2="${W - m.r}" y1="${Y(v)}" y2="${Y(v)}" stroke="var(--line)"/><text x="${m.l - 6}" y="${Y(v) + 4}" text-anchor="end">${v}</text>`).join("");
    const xt = [0, this.T / 2, this.T].map((v, i) => `<text x="${X(v)}" y="${H - 4}" text-anchor="${["start", "middle", "end"][i]}">${Math.round(v)} s</text>`).join("");
    s.innerHTML = `${ticks}${xt}<path d="${d}H${X(end[0])}V${Y(0)}Z" fill="var(--coral)" opacity=".14"/><path d="${d}" fill="none" stroke="var(--coral)" stroke-width="2" stroke-linejoin="round"/>
      ${hi ? `<line x1="${X(hi[0])}" x2="${X(hi[0])}" y1="${m.t}" y2="${H - m.b}" stroke="var(--ink2)"/><circle cx="${X(hi[0])}" cy="${Y(hi[1])}" r="5" fill="var(--coral)" stroke="var(--env)" stroke-width="2"/>` : ""}`;
  }
  hover(ev) {
    const {s, m, W} = this.geom(), r = s.getBoundingClientRect(), x = (ev.clientX - r.left - m.l) / (W - m.l - m.r) * this.T;
    let p = this.pts[0]; for (const q2 of this.pts) if (q2[0] <= x) p = q2;
    if (x < 0 || x > this.pts[this.pts.length - 1][0] + 0.5) { this.$("#tip").style.display = "none"; this.draw(); return; }
    this.draw([x, p[1]]);
    const tip = this.$("#tip"); tip.textContent = `${x.toFixed(1)} s: ${p[1]} in the system`; tip.style.display = "block";
    tip.style.left = `${Math.min(ev.clientX - r.left + 10, r.width - tip.offsetWidth)}px`; tip.style.top = "0px";
  }
}
customElements.define("ns-ops", Ops);
