// Kafka 101 tutorial: copy buttons, lesson progress and the interactive demos.
{
  const $ = (s, el = document) => el.querySelector(s);
  const $$ = (s, el = document) => [...el.querySelectorAll(s)];
  const esc = (t) => String(t).replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));

  // ---------- storage (may be unavailable) ----------
  const KEY = "kafka101-done";
  const load = () => { try { return JSON.parse(localStorage.getItem(KEY) || "[]"); } catch { return []; } };
  const save = (v) => { try { localStorage.setItem(KEY, JSON.stringify(v)); } catch { /* ignore */ } };

  // ---------- table labels for small screens ----------
  for (const c of $$(".stack td")) {
    let i = 0, p = c;
    while ((p = p.previousElementSibling)) i += p.colSpan;
    c.dataset.l = c.closest("table").rows[0].cells[i]?.textContent || "";
  }

  // ---------- copy buttons ----------
  for (const box of $$(".code:not(.plain)")) {
    const btn = document.createElement("button");
    btn.className = "copy"; btn.type = "button"; btn.textContent = "Copy";
    btn.addEventListener("click", async () => {
      const text = $("pre", box).innerText.split("\n").filter((l) => !l.startsWith("#")).join("\n").trim();
      try { await navigator.clipboard.writeText(text); btn.textContent = "Copied"; }
      catch { btn.textContent = "Select and copy"; }
      setTimeout(() => (btn.textContent = "Copy"), 1600);
    });
    box.append(btn);
  }

  // ---------- progress ----------
  const done = new Set(load());
  const page = document.body.dataset.lesson;
  const mark = () => {
    for (const a of $$("[data-l-id]")) a.classList.toggle("done", done.has(a.dataset.lId));
    const b = $(".donebtn");
    if (b) { const on = done.has(page); b.setAttribute("aria-pressed", on); b.textContent = on ? "Done ✓" : "Mark this lesson done"; }
  };
  $(".donebtn")?.addEventListener("click", () => { done.has(page) ? done.delete(page) : done.add(page); save([...done]); mark(); });
  mark();

  // ---------- Kafka's default partitioner: murmur2(key) & 0x7fffffff % partitions ----------
  const murmur2 = (str) => {
    const d = new TextEncoder().encode(str), len = d.length, m = 0x5bd1e995;
    let h = (0x9747b28c ^ len) | 0;
    for (let i = 0; i < len >> 2; i++) {
      const j = i * 4;
      let k = d[j] | (d[j + 1] << 8) | (d[j + 2] << 16) | (d[j + 3] << 24);
      k = Math.imul(k, m); k ^= k >>> 24; k = Math.imul(k, m);
      h = Math.imul(h, m); h ^= k;
    }
    const t = len & ~3;
    switch (len & 3) {
      case 3: h ^= d[t + 2] << 16; // falls through
      case 2: h ^= d[t + 1] << 8; // falls through
      case 1: h ^= d[t]; h = Math.imul(h, m);
    }
    h ^= h >>> 13; h = Math.imul(h, m); h ^= h >>> 15;
    return h;
  };
  const partitionOf = (key, n) => (murmur2(key) & 0x7fffffff) % n;

  for (const w of $$("[data-widget=keys]")) {
    const keys = (w.dataset.keys || "user1,user2,user1,user3,user2").split(",");
    const input = $("input[type=text]", w), sel = $("select", w), lanes = $(".lanes", w), out = $(".out", w);
    const palette = {}; let next = 0;
    const tone = (k) => (palette[k] ??= ["", "hot", "dark"][next++ % 3]);
    const draw = () => {
      const n = +sel.value, by = Array.from({ length: n }, () => []);
      keys.forEach((k, i) => by[partitionOf(k, n)].push(`<span class="msg ${tone(k)}">${esc(k)} #${i + 1}</span>`));
      lanes.innerHTML = by.map((m, p) => `<div class="lane"><b>P${p}</b><div class="msgs">${m.join("") || '<span class="empty">empty</span>'}</div></div>`).join("");
      const last = keys[keys.length - 1];
      out.innerHTML = `murmur2("${esc(last)}") &amp; 0x7fffffff % ${n} = <b>partition ${partitionOf(last, n)}</b>`;
    };
    const add = () => { const k = input.value.trim(); if (k) { keys.push(k); input.value = ""; draw(); } };
    $("form", w).addEventListener("submit", (e) => { e.preventDefault(); add(); });
    sel.addEventListener("change", draw);
    $("[data-act=reset]", w).addEventListener("click", () => { keys.splice(0, keys.length, ...w.dataset.keys.split(",")); draw(); });
    draw();
  }

  // ---------- consumer group simulator ----------
  for (const w of $$("[data-widget=group]")) {
    const P = $("#gp-partitions", w), C = $("#gp-consumers", w), out = $(".members", w), txt = $(".out", w), pv = $(".pval", w), cv = $(".cval", w);
    const draw = () => {
      const p = +P.value, c = +C.value;
      pv.textContent = p; cv.textContent = c;
      const own = Array.from({ length: c }, () => []);
      for (let i = 0; i < p; i++) own[Math.floor((i * c) / p)].push(i); // range-style spread
      out.innerHTML = own.map((ps, i) => `<div class="member ${ps.length ? "" : "idle"}"><b>consumer c${i + 1}</b>${ps.length ? ps.map((x) => `<span class="msg">P${x}</span>`).join("") : '<span class="empty">owns nothing: standby</span>'}</div>`).join("");
      const idle = Math.max(0, c - p);
      txt.innerHTML = idle
        ? `<b>${idle} standby consumer${idle > 1 ? "s" : ""}.</b> A group can't use more consumers than the topic has partitions. Standbys take over if a member stops.`
        : `<b>${p} partitions over ${c} consumer${c > 1 ? "s" : ""}.</b> Each partition has exactly one owner in the group; every message is processed once by the group.`;
    };
    P.addEventListener("input", draw); C.addEventListener("input", draw);
    draw();
  }

  // ---------- offset reset simulator (real end offsets of s-keyed from sample 03) ----------
  for (const w of $$("[data-widget=reset]")) {
    const end = [2, 0, 3];
    let cur = [2, 0, 3];
    const body = $("tbody", w), cmd = $("pre", w);
    const targets = {
      earliest: { args: "--to-earliest", fn: () => end.map(() => 0) },
      latest: { args: "--to-latest", fn: () => [...end] },
      back: { args: "--shift-by -1", fn: () => cur.map((o) => Math.max(0, o - 1)) },
      p0: { args: "--to-offset 0", topic: "s-keyed:0", fn: () => cur.map((o, i) => (i === 0 ? 0 : o)) },
    };
    const draw = (t) => {
      body.innerHTML = cur.map((o, i) => `<tr><td>${i}</td><td>${o}</td><td>${end[i]}</td><td><b style="color:${end[i] - o ? "var(--pinkink)" : "inherit"}">${end[i] - o}</b></td></tr>`).join("");
      if (t) cmd.textContent = `./kafka consumer-groups --group billing --topic ${t.topic || "s-keyed"} \\\n  --reset-offsets ${t.args} --execute`;
    };
    for (const b of $$("[data-t]", w)) b.addEventListener("click", () => {
      const t = targets[b.dataset.t]; cur = t.fn();
      $$("[data-t]", w).forEach((x) => x.classList.toggle("on", x === b)); draw(t);
    });
    draw();
  }

  // ---------- retry simulator ----------
  for (const w of $$("[data-widget=retry]")) {
    const F = $("#rt-fail", w), fv = $(".fval", w), bars = $(".bars", w), out = $(".out", w);
    const draw = () => {
      const f = +F.value / 100; fv.textContent = F.value + "%";
      const blocking = f ** 4, seek = f ** 5;
      const pct = (x) => (x * 100).toFixed(x < 0.1 ? 1 : 0) + "%";
      bars.innerHTML = [["Sleep retry", "4 attempts", blocking], ["Seek + pause", "5 attempts", seek]]
        .map(([n, a, v]) => `<div class="bar hot"><span>${n}<br><small class="mute">${a}</small></span><i style="width:${Math.max(v * 100, 0.5)}%"></i><span>${pct(v)}</span></div>`).join("");
      out.innerHTML = `A <b>flaky</b> message that fails ${F.value}% of the time reaches the DLQ <b>${pct(blocking)}</b> of the time with 4 attempts, <b>${pct(seek)}</b> with 5.`;
    };
    F.addEventListener("input", draw); draw();
  }

  // ---------- reference search ----------
  const q = $("#ref-q");
  if (q) {
    const items = $$(".ref .item"), heads = $$(".ref h3"), count = $("#ref-count");
    const run = () => {
      const s = q.value.trim().toLowerCase(); let n = 0;
      for (const it of items) { const hit = !s || it.textContent.toLowerCase().includes(s); it.classList.toggle("hide", !hit); n += hit; }
      for (const h of heads) {
        let el = h.nextElementSibling, any = false;
        while (el && el.tagName !== "H3") { if (el.classList.contains("item") && !el.classList.contains("hide")) any = true; el = el.nextElementSibling; }
        h.classList.toggle("hide", !any);
      }
      count.textContent = `${n} of ${items.length} commands`;
    };
    q.addEventListener("input", run); run();
    addEventListener("claude:export", (e) => e.detail.setRows("#ref-list", items.map((it) => ({ Task: $("span", it).textContent, Command: $("pre", it).innerText }))));
  }
}
