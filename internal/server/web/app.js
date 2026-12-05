(function () {
  "use strict";
  const $ = (id) => document.getElementById(id);
  const form = $("form"), topicEl = $("topic"), termEl = $("term"), goBtn = $("go");
  const results = $("results"), detail = $("detail"), split = $("split"), empty = $("empty");
  const statusText = $("statusText"), note = $("note"), progress = $("progress");
  const narrow = window.matchMedia("(max-width: 800px)");

  let source = null, matches = [], selected = -1, scanned = 0;
  let indexed = new Map(), modeChosen = false;

  const num = (n) => Number(n || 0).toLocaleString("id-ID");
  const bytes = (b) => b >= 1e9 ? (b / 1e9).toFixed(1) + " GB" : b >= 1e6 ? (b / 1e6).toFixed(1) + " MB" : (b / 1e3).toFixed(1) + " kB";
  const duration = (ms) => {
    const s = Math.round(ms / 1000);
    return s < 60 ? s + "s" : Math.floor(s / 60) + "m" + String(s % 60).padStart(2, "0") + "s";
  };
  const time = (ms) => {
    const d = new Date(ms), p = (n) => String(n).padStart(2, "0");
    return `${d.getFullYear()}-${p(d.getMonth() + 1)}-${p(d.getDate())} ${p(d.getHours())}:${p(d.getMinutes())}:${p(d.getSeconds())}`;
  };
  // Record content is untrusted: it only ever reaches the page as text nodes.
  function el(tag, cls, text) {
    const e = document.createElement(tag);
    if (cls) e.className = cls;
    if (text !== undefined) e.textContent = text;
    return e;
  }
  const radio = (name) => form.querySelector(`input[name=${name}]:checked`).value;
  const setRadio = (name, value) => {
    const r = form.querySelector(`input[name=${name}][value="${CSS.escape(value)}"]`);
    if (r) r.checked = true;
  };

  // formatJSON re-indents the original text token by token, so large numbers are
  // shown exactly as produced, and marks the field that matched.
  function formatJSON(raw, field, target) {
    try { JSON.parse(raw); } catch (e) { return { text: raw, nodes: [document.createTextNode(raw)] }; }
    const tokens = raw.match(/"(?:[^"\\]|\\.)*"|[{}\[\]:,]|[^\s{}\[\]:,"]+/g) || [];
    const nodes = [], stack = [];
    let text = "", depth = 0, key = null, marking = false;
    const push = (s, cls, marked) => {
      text += s;
      if (!cls) { nodes.push(document.createTextNode(s)); return; }
      const span = el("span", cls, s);
      if (marked) { const m = el("mark"); m.append(span); nodes.push(m); } else nodes.push(span);
    };
    const newline = () => push("\n" + "  ".repeat(depth));
    for (let i = 0; i < tokens.length; i++) {
      const t = tokens[i], next = tokens[i + 1];
      if (t === "{" || t === "[") {
        stack.push(key); key = null; push(t);
        if (next === "}" || next === "]") { push(next); stack.pop(); i++; continue; }
        depth++; newline();
      } else if (t === "}" || t === "]") {
        depth--; newline(); push(t); stack.pop();
      } else if (t === ",") { push(t); newline(); }
      else if (t === ":") push(": ");
      else if (next === ":") {
        key = JSON.parse(t);
        const path = stack.filter((k) => k !== null).concat(key).join(".");
        marking = !!field && path === field;
        push(t, "k", marking);
      } else {
        const cls = t[0] === '"' ? "s" : /^-?\d/.test(t) ? "n" : "l";
        const plain = cls === "s" ? JSON.parse(t) : t;
        push(t, cls, marking && (!target || plain.includes(target)));
        marking = false;
      }
    }
    return { text, nodes };
  }

  function select(i, focus) {
    if (i < 0 || i >= matches.length) return;
    selected = i;
    results.querySelectorAll(".row").forEach((row, n) => row.setAttribute("aria-current", String(n === i)));
    const row = results.children[i].firstElementChild;
    const m = matches[i], meta = $("meta");
    meta.replaceChildren();
    const add = (k, v) => meta.append(el("dt", "", k), el("dd", "", v));
    add("topic", m.topic);
    add("posisi", `p${m.partition} · offset ${m.offset}`);
    add("waktu", time(m.timestamp_ms));
    add("key", m.key || "—");
    Object.entries(m.headers || {}).forEach(([k, v]) => add("header " + k, v));
    const out = formatJSON(m.value || "", m.matched_field, m.matched_value);
    $("value").replaceChildren(...out.nodes);
    detail.dataset.copy = out.text;
    place();
    if (focus) row.focus();
    row.scrollIntoView({ block: "nearest" });
  }

  // On narrow screens the detail sits under its row.
  function place() {
    if (narrow.matches && selected >= 0) results.children[selected].append(detail);
    else split.append(detail);
  }
  narrow.addEventListener("change", place);

  function addMatch(m) {
    matches.push(m);
    const i = matches.length - 1, li = el("li"), row = el("button", "row");
    row.type = "button";
    row.append(el("span", "tm", time(m.timestamp_ms)), el("span", "po", `p${m.partition} · ${m.offset}`),
      el("span", "ky", m.key || ""), el("span", "pv", (m.value || "").slice(0, 200).replace(/\s+/g, " ")));
    row.addEventListener("click", () => select(i));
    li.append(row);
    results.append(li);
    split.hidden = false;
    if (i === 0) select(0);
  }

  function message(title, lines, detailText, isError) {
    empty.replaceChildren();
    empty.hidden = false;
    empty.append(el("h2", isError ? "error" : "", title));
    lines.forEach((l) => empty.append(el("p", "", l)));
    if (detailText) empty.append(el("pre", "", detailText));
  }

  function reset() {
    matches = []; selected = -1; scanned = 0;
    split.append(detail);
    results.replaceChildren();
    split.hidden = true; empty.hidden = true; note.hidden = true; progress.hidden = true;
    statusText.textContent = "";
  }

  function running(on) {
    goBtn.textContent = on ? "Stop" : "Cari";
    goBtn.className = on ? "stop" : "";
    progress.hidden = !on;
    if (on) { $("barFill").style.width = "0"; $("progressText").textContent = "menghubungi broker…"; }
  }

  function close() {
    if (source) source.close();
    source = null;
    running(false);
  }

  function showProgress(p) {
    scanned = p.scanned || 0;
    if (!p.total) return;
    const pct = Math.min(100, Math.floor(100 * p.scanned / p.total));
    $("barFill").style.width = pct + "%";
    // The total size is an estimate from the records read so far.
    const estimate = p.scanned ? p.bytes / p.scanned * p.total : 0;
    $("progressText").textContent = `${pct}% · ${bytes(p.bytes)} / ~${bytes(estimate)} · ${bytes(p.rate_bps)}/s` +
      (p.eta_ms ? ` · sisa ${duration(p.eta_ms)}` : "");
  }

  function checkedText(ranges) {
    if (!ranges || !ranges.length) return "";
    const total = ranges.reduce((n, r) => n + r.end - r.start, 0);
    return `${num(total)} offset di ${ranges.length} partition dibaca langsung dari broker.`;
  }

  function finished(info, mode) {
    const parts = [`${num(matches.length)} hasil`, `${num(info.scanned)} pesan dibaca`,
      `${((info.elapsed_ms || 0) / 1000).toFixed(2)}s`, `sumber: ${info.source}`];
    statusText.textContent = parts.join(" · ");
    const notes = [];
    if (info.may_have_newer) notes.push("Index masih backfill: mungkin ada versi yang lebih baru.");
    if (mode === "id" && !info.indexed) notes.push("Topic ini belum ter-index, jadi dicari dengan scan. Tambahkan ke \"index\" di config kg serve.");
    if (notes.length) { note.textContent = notes.join("\n"); note.hidden = false; }
    if (!matches.length) {
      const lines = [checkedText(info.checked) || (info.indexed ? "Tidak ada di index." : "Tidak ada pesan di rentang ini.")];
      if (info.indexed && info.checked && info.checked.length) lines.push("Bagian lain sudah dicek lewat index.");
      if (radio("range") !== "all") lines.push("Coba rentang waktu \"all\".");
      message("Tidak ketemu", lines);
    }
  }

  function failed(info) {
    const title = { broker: "Broker tidak bisa dibaca", topic: "Topic tidak ditemukan", filter: "Input tidak valid" }[info.kind] || "Pencarian gagal";
    message(title, [matches.length ? "Hasil yang tampil belum lengkap." : "Perbaiki lalu cari lagi."], info.message, true);
    statusText.textContent = "Gagal";
  }

  function search() {
    const topic = topicEl.value.trim(), term = termEl.value.trim(), mode = radio("mode"), range = radio("range");
    if (!topic) { topicEl.focus(); return; }
    if (mode === "id" && !term) { termEl.focus(); return; }
    close(); reset(); running(true);
    history.replaceState(null, "", "?" + new URLSearchParams({ topic, q: term, mode, range }));
    document.title = "kg · " + topic;

    const params = new URLSearchParams();
    if (mode === "id") { params.set("topics", topic); params.set("id", term); }
    else {
      if (topic.length > 2 && topic.startsWith("/") && topic.endsWith("/")) params.set("regex", topic.slice(1, -1));
      else params.set("topics", topic);
      params.set("q", term);
    }
    if (range !== "all") params.set("since", range);

    source = new EventSource("/api/search?" + params);
    source.addEventListener("match", (e) => addMatch(JSON.parse(e.data)));
    source.addEventListener("progress", (e) => showProgress(JSON.parse(e.data)));
    source.addEventListener("done", (e) => { close(); finished(JSON.parse(e.data), mode); });
    source.addEventListener("error", (e) => {
      if (!source) return;
      close();
      failed(e.data ? JSON.parse(e.data) : { kind: "broker", message: "koneksi ke server terputus" });
    });
  }

  function stop() {
    if (!source) return;
    close();
    statusText.textContent = `Dihentikan: hasil sebagian · ${num(matches.length)} hasil · ${num(scanned)} pesan dibaca`;
    if (!matches.length) message("Dihentikan", ["Belum ada hasil dari bagian yang sempat dibaca."]);
  }

  function autoMode() {
    if (!modeChosen) setRadio("mode", indexed.has(topicEl.value.trim()) ? "id" : "text");
    placeholder();
  }
  function placeholder() {
    termEl.placeholder = radio("mode") === "id" ? "ID pesan" : 'teks, /regex/, atau value.status == "PAID"';
  }

  async function loadTopics() {
    const box = $("indexStatus");
    try {
      const res = await fetch("/api/topics");
      if (!res.ok) throw new Error((await res.json()).message);
      const topics = await res.json();
      $("topics").replaceChildren(...topics.map((t) => { const o = el("option"); o.value = t.name; return o; }));
      indexed = new Map(topics.filter((t) => t.index).map((t) => [t.name, t.index]));
      box.replaceChildren();
      indexed.forEach((s, name) => {
        const text = s.error ? `${name}: ${s.error}` : `${name} ${Math.floor(s.percent)}% · lag ${num(s.lag)}`;
        box.append(el("div", s.error ? "bad" : "", text));
      });
      if (!indexed.size) box.textContent = "belum ada topic ter-index";
      autoMode();
    } catch (e) {
      box.replaceChildren(el("div", "bad", "status index tidak tersedia"));
    }
  }

  form.addEventListener("submit", (e) => { e.preventDefault(); if (source) stop(); else search(); });
  // Enter in a field always searches; only the button stops.
  [topicEl, termEl].forEach((f) => f.addEventListener("keydown", (e) => {
    if (e.key === "Enter") { e.preventDefault(); search(); }
  }));
  topicEl.addEventListener("input", autoMode);
  form.querySelectorAll("input[name=mode]").forEach((r) => r.addEventListener("change", () => { modeChosen = true; placeholder(); }));
  $("copy").addEventListener("click", async () => {
    const btn = $("copy");
    try { await navigator.clipboard.writeText(detail.dataset.copy || ""); btn.textContent = "Tersalin"; }
    catch (e) { btn.textContent = "Gagal copy"; }
    setTimeout(() => { btn.textContent = "Copy"; }, 1500);
  });
  document.addEventListener("keydown", (e) => {
    const typing = /^(INPUT|TEXTAREA|SELECT)$/.test(e.target.tagName);
    if (e.key === "Escape") { stop(); return; }
    if (e.key === "/" && !typing) { e.preventDefault(); termEl.focus(); return; }
    if ((e.key === "ArrowDown" || e.key === "ArrowUp") && matches.length && e.target.type !== "radio") {
      e.preventDefault();
      select(selected + (e.key === "ArrowDown" ? 1 : -1), true);
    }
  });

  const q = new URLSearchParams(location.search);
  topicEl.value = q.get("topic") || "";
  termEl.value = q.get("q") || "";
  if (q.get("mode")) { setRadio("mode", q.get("mode")); modeChosen = true; }
  setRadio("range", q.get("range") || "all");
  placeholder();
  message("Cari pesan Kafka", ["Isi topic dan ID atau teks, lalu tekan Enter.", "/ untuk fokus ke kolom cari, Esc untuk stop, panah atas dan bawah untuk pindah hasil."]);
  loadTopics();
  setInterval(loadTopics, 5000);
  if (q.get("topic") && q.has("q")) search(); else (topicEl.value ? termEl : topicEl).focus();
})();
