import {GlassPanel, NS, esc, nf, TASK, who} from "../lib/ns-ui.js";

class Gpu extends GlassPanel {
  get css() { return `
    .w{background:var(--well);border-radius:16px;padding:10px 12px;margin-bottom:8px}
    .top{display:flex;justify-content:space-between;gap:8px;align-items:baseline}
    .top b{font:600 15px "Inter Tight",sans-serif}
    .state{font-size:12px;color:var(--ink2)} .state.on{color:var(--coral);font-weight:600}
    .job{font-size:13px;margin:4px 0 6px;min-height:1.4em}
    .bar{height:6px;border-radius:3px;background:var(--line);overflow:hidden}
    .bar i{display:block;height:100%;width:0;background:var(--coral);border-radius:3px}
    .foot{display:flex;gap:12px;font-size:12px;color:var(--ink2);margin-top:6px;flex-wrap:wrap}
  `; }
  template() { return `<h2>GPU generators</h2><p class="sub" id="mode"></p><div id="w"></div>`; }
  mount() { this.$("#mode").textContent = `Model loaded once per worker. ${NS.data.meta.generator_mode}.`; }
  reset() {
    this.ws = {};
    for (const n of NS.data.meta.workers) this.ws[n] = {job: null, served: 0, retries: 0};
  }
  apply({type, e, instant, speed}) {
    if ((type !== "gen_start" && type !== "gen_end") || !e.worker) return;
    const w = this.ws[e.worker] || (this.ws[e.worker] = {job: null, served: 0, retries: 0});
    if (type === "gen_start") {
      w.job = e;
      // wall-clock start and length of this draft at the current playback speed, for the progress bar
      w.wall = instant ? null : performance.now();
      w.ms = Math.max(150, (e.t_gen_end - e.t_gen_start) * 1000 / (speed || 1));
    }
    if (type === "gen_end") { w.served++; if (e.attempt > 0) w.retries++; if (w.job && w.job.id === e.id) w.job = null; }
  }
  render() {
    this.$("#w").innerHTML = Object.entries(this.ws).map(([n, w]) => `
      <div class="w"><div class="top"><b>${esc(n)}</b><span class="state${w.job ? " on" : ""}">${w.job ? "generating" : "idle"}</span></div>
        <div class="job">${w.job ? `${esc(w.job.id)} · ${esc(who(w.job))} · ${esc(TASK[w.job.task] || "")}${w.job.attempt > 0 ? " · attempt " + (w.job.attempt + 1) : ""}` : `<span class="muted">waiting on the validated topic</span>`}</div>
        <div class="bar"><i data-w="${esc(n)}"></i></div>
        <div class="foot"><span>${nf(w.served)} drafts</span><span>${nf(w.retries)} served after a retry</span>${n === "gpu-b" ? "<span>fails every 9th batch on purpose</span>" : ""}</div></div>`).join("");
    const now = performance.now();
    for (const [n, w] of Object.entries(this.ws)) {
      if (!w.job || w.wall == null) continue;
      const bar = this.root.querySelector(`i[data-w="${CSS.escape(n)}"]`), done = Math.min(1, (now - w.wall) / w.ms);
      bar.style.width = `${done * 100}%`;
      requestAnimationFrame(() => { bar.style.transition = `width ${(1 - done) * w.ms}ms linear`; bar.style.width = "100%"; });
    }
  }
}
customElements.define("ns-gpu", Gpu);
