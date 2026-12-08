import {GlassPanel, NS, esc, nf, TASK, heatSVG, who} from "../lib/ns-ui.js";

const SHORT = {"coco-caption": "Scene", "coco-caption-previous": "Previous scene", "coco-qa": "Short answer", "a-okvqa": "Multiple choice"};

class Upload extends GlassPanel {
  get css() { return `
    label{font-size:13px;color:var(--ink2);display:block;margin-bottom:4px}
    select{width:100%;font:500 16px Inter,sans-serif;color:var(--ink);background:var(--well);border:1px solid var(--line);border-radius:14px;min-height:44px;padding:0 12px}
    .meta{display:grid;grid-template-columns:auto minmax(0,1fr);gap:2px 12px;font-size:13px;margin:10px 0}
    .meta dt{color:var(--ink2)} .meta dd{margin:0;overflow-wrap:anywhere}
    .q{font-size:13px;background:var(--well);border-radius:12px;padding:8px 10px;margin:0 0 10px;white-space:pre-line}
    .faults{display:flex;flex-wrap:wrap;gap:6px;margin:4px 0 12px;border:0;padding:0}
    .faults label{display:inline-flex;align-items:center;gap:6px;margin:0;font-size:13px;color:var(--ink);background:var(--well);border-radius:999px;padding:0 12px;min-height:36px;cursor:pointer}
    .faults input{accent-color:var(--coral);margin:0}
    button{font:600 15px Inter,sans-serif;width:100%;min-height:46px;border:0;border-radius:999px;background:var(--coral);color:#fff;cursor:pointer}
    button:focus-visible,select:focus-visible,input:focus-visible{outline:2px solid var(--cyan);outline-offset:2px}
    .latest{margin-top:10px;font-size:13px;color:var(--ink2)}
    .scale{display:flex;justify-content:space-between;font-size:12px;color:var(--ink2);margin-top:4px}
  `; }
  template() { return `
    <h2>Hospital upload</h2><p class="sub">Pick a real NSD scan and send it in</p>
    <label for="pick">Scan and draft type</label>
    <select id="pick"></select>
    <div id="heat" style="margin-top:12px"></div>
    <div class="scale"><span>lower</span><span>${NS.data.meta.grid[0] * NS.data.meta.grid[1]} blocks of voxel responses</span><span>higher</span></div>
    <dl class="meta" id="meta"></dl>
    <p class="q" id="q" hidden></p>
    <fieldset class="faults" aria-label="Request to send">
      <label><input type="radio" name="f" value="" checked>Valid</label>
      <label><input type="radio" name="f" value="bad_format">Malformed</label>
      <label><input type="radio" name="f" value="missing_scan">Scan not stored</label>
    </fieldset>
    <button id="go" type="button">Upload study</button>
    <p class="latest" id="latest">Recorded run: waiting for the first upload</p>`; }
  mount() {
    const picks = NS.data.picks;
    this.$("#pick").innerHTML = picks.map((p, i) => `<option value="${i}">Subject ${p.subject} · ${esc(SHORT[p.task])} · #${esc(p.sample.replace("sample", "").replace(/^0+/, ""))}</option>`).join("");
    this.$("#pick").addEventListener("change", () => this.show());
    this.$("#go").addEventListener("click", () => {
      const fault = this.root.querySelector("input[name=f]:checked").value;
      NS.emit("cmd", {type: "upload", pick: picks[+this.$("#pick").value], fault});
    });
    this.show();
  }
  show() {
    const p = NS.data.picks[+this.$("#pick").value];
    this.$("#heat").innerHTML = heatSVG(`${p.subject}/${p.sample}`, `Voxel responses, subject ${p.subject}`);
    this.$("#meta").innerHTML = `
      <dt>Voxels</dt><dd>${nf(p.n_voxels)} in the visual cortex mask, float32</dd>
      <dt>Size</dt><dd>${nf(p.bytes / 1000, 1)} kB per study</dd>
      <dt>SHA-256</dt><dd>${esc(p.sha256.slice(0, 16))}…</dd>
      <dt>COCO image</dt><dd>${esc(p.coco_id)}</dd>`;
    const q = this.$("#q"); q.hidden = !p.question; q.textContent = p.question ? `Question: ${p.question}` : "";
  }
  reset() { this.last = null; }
  apply(d) { if (d.type === "upload" && !d.e.sim) this.last = d.e; }
  render() {
    const e = this.last, el = this.$("#latest");
    el.textContent = e ? `Recorded run, latest upload: ${e.id} · ${who(e)}${e.task ? " · " + TASK[e.task] : ""}` : "Recorded run: waiting for the first upload";
  }
}
customElements.define("ns-upload", Upload);
