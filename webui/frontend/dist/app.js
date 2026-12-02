const state = {
  filesystems: [],
  fs: "",
  separator: "/",
  root: "/",
  prefix: "",
  page: "view",
  topnTab: "storage",
  treeNodes: new Map(),
  analyzeTimer: null,
  wasRunning: false,
};

const el = (id) => document.getElementById(id);

function formatBytes(n) {
  if (n == null) return "—";
  const units = ["B", "KiB", "MiB", "GiB", "TiB", "PiB"];
  let val = Number(n);
  let i = 0;
  while (val >= 1024 && i < units.length - 1) {
    val /= 1024;
    i++;
  }
  return i === 0 ? `${val} B` : `${val.toFixed(1)} ${units[i]}`;
}

function formatNum(n) {
  return n == null ? "—" : Number(n).toLocaleString();
}

function showBanner(msg) {
  const b = el("status-banner");
  if (!msg) {
    b.hidden = true;
    b.textContent = "";
    return;
  }
  b.hidden = false;
  b.textContent = msg;
}

// Loading indicators. Every API request that is not marked quiet counts
// towards the global busy indicator in the header and the progress cursor;
// withBusy additionally marks the pane being refreshed so that it shows a
// spinner overlay. Both are delayed in CSS so fast requests don't flicker.
let pendingRequests = 0;

function busyStart() {
  pendingRequests++;
  el("busy-indicator").hidden = false;
  document.body.classList.add("busy");
}

function busyEnd() {
  pendingRequests = Math.max(0, pendingRequests - 1);
  if (pendingRequests === 0) {
    el("busy-indicator").hidden = true;
    document.body.classList.remove("busy");
  }
}

async function withBusy(paneId, fn) {
  const pane = el(paneId);
  const count = Number(pane.dataset.busy || 0) + 1;
  pane.dataset.busy = String(count);
  pane.classList.add("is-loading");
  pane.setAttribute("aria-busy", "true");
  try {
    return await fn();
  } finally {
    const left = Number(pane.dataset.busy || 1) - 1;
    pane.dataset.busy = String(left);
    if (left <= 0) {
      pane.classList.remove("is-loading");
      pane.removeAttribute("aria-busy");
    }
  }
}

async function apiFetch(url, init, quiet) {
  if (!quiet) busyStart();
  try {
    const res = await fetch(url, { credentials: "same-origin", ...init });
    const data = await res.json().catch(() => ({}));
    if (!res.ok) {
      throw new Error(data.error || `Request failed (${res.status})`);
    }
    return data;
  } finally {
    if (!quiet) busyEnd();
  }
}

async function apiGet(path, params = {}, { quiet = false } = {}) {
  const qs = new URLSearchParams();
  for (const [k, v] of Object.entries(params)) {
    if (v !== undefined && v !== null && v !== "") qs.set(k, v);
  }
  const url = `/api/v1${path}${qs.toString() ? "?" + qs.toString() : ""}`;
  return apiFetch(url, {}, quiet);
}

async function apiPost(path, body = {}) {
  return apiFetch(`/api/v1${path}`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  }, false);
}

function baseName(fullPath, parentPath, sep) {
  if (fullPath === parentPath) return fullPath;
  if (fullPath.startsWith(parentPath)) {
    const trimmed = fullPath.slice(parentPath.length).replace(new RegExp(`^\\${sep}+`), "");
    if (trimmed) return trimmed;
  }
  const parts = fullPath.split(sep).filter(Boolean);
  return parts[parts.length - 1] || fullPath;
}

function ensureTreeNode(path, name, storageBytes = null) {
  let node = state.treeNodes.get(path);
  if (!node) {
    node = { path, name, storageBytes, expanded: false, loaded: false, children: [] };
    state.treeNodes.set(path, node);
  } else if (storageBytes != null) {
    node.storageBytes = storageBytes;
  }
  return node;
}

async function loadChildrenForNode(path) {
  const node = state.treeNodes.get(path);
  if (!node || node.loaded) return;
  const data = await withBusy("tree-pane", () =>
    apiGet("/children", { fs: state.fs, prefix: path, metric: "storage-bytes", n: 200 }));
  node.loaded = true;
  node.children = (data.children || []).map((c) => {
    const tot = c.recursive || c.direct;
    const childName = baseName(c.path, path, state.separator);
    ensureTreeNode(c.path, childName, tot ? tot.storage_bytes : null);
    return c.path;
  });
}

function renderTree() {
  const container = el("tree-container");
  container.innerHTML = "";
  const rootNode = state.treeNodes.get(state.root);
  if (!rootNode) return;

  const appendNode = (path, depth) => {
    const node = state.treeNodes.get(path);
    if (!node) return;
    const row = document.createElement("div");
    row.className = "tree-row";
    if (path === state.prefix) row.classList.add("selected");
    row.style.paddingLeft = `${0.4 + depth * 1.1}rem`;
    row.setAttribute("role", "treeitem");
    row.setAttribute("aria-selected", String(path === state.prefix));

    const toggle = document.createElement("button");
    toggle.type = "button";
    toggle.className = "tree-toggle";
    const hasNoKids = node.loaded && node.children.length === 0;
    toggle.textContent = hasNoKids ? "·" : node.expanded ? "▼" : "▶";
    toggle.disabled = hasNoKids;
    toggle.setAttribute("aria-label", node.expanded ? "Collapse" : "Expand");
    toggle.addEventListener("click", async (e) => {
      e.stopPropagation();
      await toggleNode(path);
    });

    const nameSpan = document.createElement("span");
    nameSpan.className = "tree-name";
    nameSpan.textContent = node.name;

    const sizeSpan = document.createElement("span");
    sizeSpan.className = "tree-size";
    sizeSpan.textContent = node.storageBytes != null ? formatBytes(node.storageBytes) : "";

    row.append(toggle, nameSpan, sizeSpan);
    row.addEventListener("click", () => selectPrefix(path));
    row.addEventListener("dblclick", () => toggleNode(path));
    container.appendChild(row);

    if (node.expanded) {
      for (const childPath of node.children) {
        appendNode(childPath, depth + 1);
      }
    }
  };

  appendNode(state.root, 0);
}

async function toggleNode(path) {
  const node = state.treeNodes.get(path);
  if (!node) return;
  if (!node.expanded) {
    await loadChildrenForNode(path);
    node.expanded = true;
  } else {
    node.expanded = false;
  }
  renderTree();
}

async function selectPrefix(path) {
  state.prefix = path;
  renderTree();
  await Promise.all([loadSummary(), loadTopN()]);
}

async function gotoPath(targetPath) {
  const sep = state.separator || "/";
  const root = state.root || "/";
  await loadChildrenForNode(root);
  const rootNode = state.treeNodes.get(root);
  if (rootNode) rootNode.expanded = true;

  if (targetPath && targetPath !== root) {
    const rel = targetPath.startsWith(root) ? targetPath.slice(root.length) : targetPath;
    const parts = rel.split(sep).filter(Boolean);
    let acc = root.endsWith(sep) ? root.slice(0, -1) : root;
    for (let i = 0; i < parts.length; i++) {
      acc = `${acc}${sep}${parts[i]}`;
      ensureTreeNode(acc, parts[i]);
      if (i < parts.length - 1) {
        await loadChildrenForNode(acc);
        const n = state.treeNodes.get(acc);
        if (n) n.expanded = true;
      }
    }
  }
  await selectPrefix(targetPath || root);
}

function renderTotalsBlock(title, t) {
  const sparse = t.sparse_bytes > 0 ? `<dt>sparse</dt><dd>${formatBytes(t.sparse_bytes)} in ${formatNum(t.sparse_files)} files</dd>` : "";
  return `
    <div class="summary-block">
      <h3>${title}</h3>
      <dl class="summary-kv">
        <dt>bytes</dt><dd>${formatBytes(t.bytes)}</dd>
        <dt>storage</dt><dd>${formatBytes(t.storage_bytes)}</dd>
        <dt>files</dt><dd>${formatNum(t.files)}</dd>
        <dt>prefixes</dt><dd>${formatNum(t.prefixes)}</dd>
        <dt>hardlinks</dt><dd>${formatNum(t.hardlinks)}</dd>
        ${sparse}
      </dl>
    </div>
  `;
}

async function loadSummary() {
  const fsInfo = state.filesystems.find((f) => (f.name || f.location) === state.fs);
  const analyzed = fsInfo && fsInfo.last_analyzed ? `Analyzed: ${new Date(fsInfo.last_analyzed).toLocaleString()}` : "Not analyzed";
  el("summary-analyzed").textContent = analyzed;

  const usage = await withBusy("summary-pane", () => apiGet("/usage", { fs: state.fs, prefix: state.prefix }));
  if (usage.note) showBanner(usage.note);

  const node = state.treeNodes.get(state.prefix);
  if (node && usage.recursive) {
    node.storageBytes = usage.recursive.storage_bytes;
    renderTree();
  }

  const subtreeHTML = usage.recursive
    ? renderTotalsBlock("Subtree", usage.recursive)
    : `<div class="summary-block"><h3>Subtree</h3><p class="meta">Subtree totals unavailable; run Analyze.</p></div>`;
  const directHTML = renderTotalsBlock("This directory's own files", usage.direct);

  // The path is a file system name and so must never be interpreted as HTML.
  const body = el("summary-body");
  body.innerHTML = `
    <p class="summary-path"></p>
    <div class="summary-sections">
      ${subtreeHTML}
      ${directHTML}
    </div>
  `;
  body.querySelector(".summary-path").textContent = usage.path;
}

const topnConfig = {
  bytes: { by: "subtree", metric: "bytes", valCol: "Bytes", entryCol: "Prefix", format: formatBytes },
  storage: { by: "subtree", metric: "storage-bytes", valCol: "Storage", entryCol: "Prefix", format: formatBytes },
  files: { by: "subtree", metric: "files", valCol: "Files", entryCol: "Prefix", format: formatNum },
  prefixes: { by: "subtree", metric: "prefixes", valCol: "Prefixes", entryCol: "Prefix", format: formatNum },
  users: { by: "user", metric: "storage-bytes", valCol: "Storage", entryCol: "User", format: formatBytes },
  groups: { by: "group", metric: "storage-bytes", valCol: "Storage", entryCol: "Group", format: formatBytes },
  hotspots: { by: "hotspot", metric: "storage-bytes", valCol: "Storage", entryCol: "Prefix", format: formatBytes, detailCol: "Hotspot" },
};

async function loadTopN() {
  const cfg = topnConfig[state.topnTab] || topnConfig.storage;
  el("topn-title").textContent = `Top-N beneath ${state.prefix || state.root}`;
  el("topn-col-val").textContent = cfg.valCol;
  el("topn-col-entry").textContent = cfg.entryCol;
  const detailCol = el("topn-col-detail");
  detailCol.hidden = !cfg.detailCol;
  if (cfg.detailCol) detailCol.textContent = cfg.detailCol;

  const data = await withBusy("topn-pane", () =>
    apiGet("/top", { fs: state.fs, prefix: state.prefix, by: cfg.by, metric: cfg.metric, n: 50 }));
  el("topn-meta").textContent = data.source ? `${data.source} (${data.exact ? "exact" : "approximate"})` : "";

  const tbody = el("topn-body");
  tbody.innerHTML = "";
  if (!data.entries || data.entries.length === 0) {
    const tr = document.createElement("tr");
    const td = document.createElement("td");
    td.colSpan = cfg.detailCol ? 3 : 2;
    td.className = "empty";
    td.textContent = "No entries found";
    tr.appendChild(td);
    tbody.appendChild(tr);
    return;
  }

  for (const entry of data.entries) {
    const tr = document.createElement("tr");
    const valTd = document.createElement("td");
    valTd.className = "num";
    valTd.textContent = cfg.format(entry.value);
    tr.appendChild(valTd);

    const entryTd = document.createElement("td");
    if (entry.path) {
      const btn = document.createElement("button");
      btn.type = "button";
      btn.className = "dir-link";
      btn.textContent = entry.path;
      btn.addEventListener("click", () => gotoPath(entry.path));
      entryTd.appendChild(btn);
    } else {
      entryTd.textContent = entry.user || entry.group || String(entry.id ?? "");
    }
    tr.appendChild(entryTd);

    if (cfg.detailCol) {
      const detTd = document.createElement("td");
      detTd.className = "num";
      detTd.textContent = entry.hotspot || "—";
      tr.appendChild(detTd);
    }
    tbody.appendChild(tr);
  }
}

async function loadErrors() {
  el("errors-title").textContent = `Errors beneath ${state.prefix || state.root}`;
  const data = await withBusy("errors-pane", () => apiGet("/errors", { fs: state.fs, prefix: state.prefix, n: 100 }));
  const tbody = el("errors-body");
  tbody.innerHTML = "";
  if (!data.errors || data.errors.length === 0) {
    const tr = document.createElement("tr");
    const td = document.createElement("td");
    td.colSpan = 3;
    td.className = "empty";
    td.textContent = "No recorded errors";
    tr.appendChild(td);
    tbody.appendChild(tr);
    return;
  }
  for (const err of data.errors) {
    const tr = document.createElement("tr");
    const th = document.createElement("th");
    th.textContent = err.path;
    const whenTd = document.createElement("td");
    whenTd.textContent = err.when ? new Date(err.when).toLocaleString() : "";
    const msgTd = document.createElement("td");
    msgTd.textContent = err.message;
    tr.append(th, whenTd, msgTd);
    tbody.appendChild(tr);
  }
}

async function refreshCurrentPage() {
  showBanner("");
  try {
    if (state.page === "view") {
      await Promise.all([loadSummary(), loadTopN()]);
    } else if (state.page === "errors") {
      await loadErrors();
    } else if (state.page === "analyze") {
      await pollAnalyzeStatus();
    }
  } catch (err) {
    showBanner(err.message);
  }
}

function setPage(page) {
  state.page = page;
  document.querySelectorAll(".page-tab").forEach((btn) => {
    const active = btn.dataset.page === page;
    btn.classList.toggle("active", active);
    btn.setAttribute("aria-selected", String(active));
  });
  ["view", "errors", "analyze"].forEach((name) => {
    el(`page-${name}`).hidden = name !== page;
  });
  if (page === "analyze") {
    startAnalyzePolling();
  } else if (!state.wasRunning) {
    stopAnalyzePolling();
  }
  refreshCurrentPage();
}

function formatDurationSeconds(secs) {
  const total = Math.max(0, Math.floor(secs || 0));
  const h = Math.floor(total / 3600);
  const m = Math.floor((total % 3600) / 60);
  const s = total % 60;
  if (h > 0) return `${h}h${m}m${s}s`;
  if (m > 0) return `${m}m${s}s`;
  return `${s}s`;
}

function formatGiB(bytes) {
  return `${(Number(bytes || 0) / (1024 ** 3)).toFixed(3)} GiB`;
}

function renderSparkline(containerId, values) {
  const box = el(containerId);
  if (!values || values.length === 0) {
    box.innerHTML = "";
    return;
  }
  const w = 240;
  const h = 72;
  const maxVal = Math.max(1, ...values);
  const step = values.length > 1 ? w / (values.length - 1) : w;
  const pts = values.map((v, i) => {
    const x = (i * step).toFixed(1);
    const y = (h - 4 - ((v / maxVal) * (h - 8))).toFixed(1);
    return `${x},${y}`;
  }).join(" ");
  box.innerHTML = `<svg viewBox="0 0 ${w} ${h}" preserveAspectRatio="none"><polyline fill="none" stroke="var(--accent)" stroke-width="2" points="${pts}"/></svg>`;
}

function renderBars(containerId, items) {
  const box = el(containerId);
  box.innerHTML = "";
  const maxVal = Math.max(100, ...items.map((it) => Math.max(0, it.value || 0)));
  for (const item of items) {
    const v = Math.max(0, item.value || 0);
    const pct = Math.min(100, Math.round((v / maxVal) * 100));
    const row = document.createElement("div");
    row.className = "metric-bar-row";

    const label = document.createElement("span");
    label.textContent = item.label;

    const track = document.createElement("div");
    track.className = "bar-track";
    const fill = document.createElement("div");
    fill.className = "bar-fill";
    fill.style.width = `${pct}%`;
    track.appendChild(fill);

    const num = document.createElement("span");
    num.className = "num";
    num.textContent = formatNum(v);

    row.append(label, track, num);
    box.appendChild(row);
  }
}

function renderAnalyze(st) {
  const badge = el("analyze-state-badge");
  badge.className = "badge";
  if (st.running) {
    badge.textContent = "running";
    badge.classList.add("running");
  } else if (st.error) {
    badge.textContent = "failed";
    badge.classList.add("failed");
  } else if (st.done) {
    badge.textContent = "completed";
  } else {
    badge.textContent = "idle";
  }

  el("analyze-kind").textContent = st.kind || "analyze";
  el("analyze-elapsed").textContent = st.running || st.done ? `for ${formatDurationSeconds(st.elapsed_seconds)}` : "";

  const phaseEl = el("analyze-phase");
  if (st.running && st.phase) {
    phaseEl.hidden = false;
    phaseEl.textContent = st.phase_for_seconds >= 1 ? `${st.phase} (${formatDurationSeconds(st.phase_for_seconds)})` : st.phase;
  } else {
    phaseEl.hidden = true;
  }

  el("analyze-run-btn").disabled = !st.supported || st.running;
  el("analyze-cancel-btn").disabled = !st.running;

  const prev = st.previous || {};
  const progWrap = el("analyze-progress-wrap");
  if (prev.known && prev.prefixes > 0 && (st.running || st.done)) {
    progWrap.hidden = false;
    const bar = el("analyze-progress-bar");
    bar.max = prev.prefixes;
    bar.value = Math.min(st.prefixes_finished || 0, prev.prefixes);
    const pct = Math.min(100, Math.round(((st.prefixes_finished || 0) / prev.prefixes) * 100));
    el("analyze-progress-label").textContent = `${formatNum(st.prefixes_finished)} / ${formatNum(prev.prefixes)} (${pct}%)`;
  } else {
    progWrap.hidden = true;
  }

  el("az-prefixes").textContent = formatNum(st.prefixes_finished || 0);
  el("az-prev-prefixes").textContent = prev.known ? formatNum(prev.prefixes) : "unknown";
  el("az-files").textContent = formatNum(st.files || 0);
  el("az-prev-files").textContent = prev.known ? formatNum(prev.files) : "unknown";
  el("az-stats").textContent = formatNum(st.fs_stats || 0);
  const latencyUs = Math.round((st.fs_stat_mean_latency_ns || 0) / 1000);
  el("az-latency").textContent = `mean latency ${latencyUs} µs`;

  const when = prev.known && prev.when ? new Date(prev.when).toLocaleString() : "unknown";
  el("az-prev-meta").textContent = `previous analysis: ${when}; errors ${formatNum(st.errors || 0)}, deleted ${formatNum(st.prefixes_deleted || 0)}, unchanged ${formatNum(st.parent_unchanged || 0)}, restated ${formatNum(st.files_restated || 0)} (${formatNum(st.files_restated_changed || 0)} changed)`;

  const mem = st.memory || {};
  const rss = mem.max_rss_bytes >= 0 ? formatGiB(mem.max_rss_bytes) : "unknown";
  el("az-memory-summary").textContent = `heap ${formatGiB(mem.heap_bytes)}, total ${formatGiB(mem.total_bytes)}, peak RSS ${rss}, goroutines ${formatNum(mem.goroutines || 0)}, GC cycles ${formatNum(mem.gc_cycles || 0)}`;
  renderSparkline("az-heap-chart", mem.heap_history || []);

  const renderRate = (metaId, chartId, rate) => {
    const r = rate || {};
    el(metaId).textContent = `${Math.round(r.current || 0).toLocaleString()}/s (peak ${Math.round(r.peak || 0).toLocaleString()}/s)`;
    renderSparkline(chartId, r.history || []);
  };
  renderRate("az-rate-prefixes-meta", "az-rate-prefixes-chart", st.prefix_rate);
  renderRate("az-rate-files-meta", "az-rate-files-chart", st.file_rate);
  renderRate("az-rate-stats-meta", "az-rate-stats-chart", st.stat_rate);

  renderBars("az-outstanding-bars", [
    { label: "prefixes", value: Math.max(0, (st.prefixes_started || 0) - (st.prefixes_finished || 0)) },
    { label: "stats", value: Math.max(0, (st.stats_started || 0) - (st.fs_stats || 0)) },
  ]);
  renderBars("az-events-bars", [
    { label: "unchanged", value: st.parent_unchanged || 0 },
    { label: "deleted", value: st.prefixes_deleted || 0 },
    { label: "restated", value: st.files_restated || 0 },
    { label: "sync scans", value: st.synchronous_scans || 0 },
    { label: "slow", value: st.slow_scans || 0 },
    { label: "errors", value: st.errors || 0 },
  ]);

  const outEl = el("az-output");
  const atBottom = outEl.scrollHeight - outEl.scrollTop - outEl.clientHeight < 24;
  outEl.textContent = st.output || "";
  if (atBottom) outEl.scrollTop = outEl.scrollHeight;
}

async function pollAnalyzeStatus() {
  // Status is polled every second while analyzing, so it doesn't count
  // towards the busy indicator.
  const st = await apiGet("/analyze/status", {}, { quiet: true });
  renderAnalyze(st);
  if (state.wasRunning && !st.running) {
    state.wasRunning = false;
    if (state.page !== "analyze") stopAnalyzePolling();
    const fsData = await apiGet("/filesystems");
    state.filesystems = fsData.filesystems || [];
    state.treeNodes.clear();
    await initFilesystemTree();
  } else {
    state.wasRunning = Boolean(st.running);
  }
}

function startAnalyzePolling() {
  if (state.analyzeTimer) return;
  state.analyzeTimer = setInterval(() => {
    pollAnalyzeStatus().catch(() => {});
  }, 1000);
}

function stopAnalyzePolling() {
  if (state.analyzeTimer) {
    clearInterval(state.analyzeTimer);
    state.analyzeTimer = null;
  }
}

async function startAnalyze(force) {
  try {
    showBanner("");
    const st = await apiPost("/analyze/start", { fs: state.fs, force });
    state.wasRunning = true;
    renderAnalyze(st);
    startAnalyzePolling();
  } catch (err) {
    showBanner(err.message);
  }
}

async function cancelAnalyze() {
  try {
    await apiPost("/analyze/cancel", {});
    await pollAnalyzeStatus();
  } catch (err) {
    showBanner(err.message);
  }
}

async function initFilesystemTree() {
  state.treeNodes.clear();
  el("tree-title").textContent = state.root;
  const rootNode = ensureTreeNode(state.root, state.root);
  await loadChildrenForNode(state.root);
  rootNode.expanded = true;
  renderTree();
  await refreshCurrentPage();
}

async function init() {
  try {
    const data = await withBusy("tree-pane", () => apiGet("/filesystems"));
    state.filesystems = data.filesystems || [];
    const sel = el("fs-select");
    sel.innerHTML = "";
    for (const f of state.filesystems) {
      const opt = document.createElement("option");
      const key = f.name || f.location;
      opt.value = key;
      opt.textContent = f.name ? `${f.name} (${f.location})` : f.location;
      if (f.default) opt.selected = true;
      sel.appendChild(opt);
    }
    const selected = state.filesystems.find((f) => (f.name || f.location) === sel.value) || state.filesystems[0];
    if (selected) {
      state.fs = selected.name || selected.location;
      state.separator = selected.separator || "/";
      state.root = selected.location;
      state.prefix = selected.location;
      await initFilesystemTree();
    } else {
      clearPlaceholders("No filesystems configured.");
    }
  } catch (err) {
    clearPlaceholders("Failed to load.");
    showBanner(err.message);
  }
}

// clearPlaceholders replaces any initial "Loading…" placeholders that were
// never replaced by real content, so a failed load doesn't spin forever.
function clearPlaceholders(msg) {
  document.querySelectorAll(".loading-placeholder").forEach((p) => {
    p.className = "meta";
    p.textContent = msg;
  });
}

el("fs-select").addEventListener("change", async (e) => {
  const f = state.filesystems.find((item) => (item.name || item.location) === e.target.value);
  if (f) {
    state.fs = f.name || f.location;
    state.separator = f.separator || "/";
    state.root = f.location;
    state.prefix = f.location;
    await initFilesystemTree();
  }
});

el("home-btn").addEventListener("click", () => {
  setPage("view");
  selectPrefix(state.root);
});

el("refresh-btn").addEventListener("click", async () => {
  if (state.page === "view") {
    state.treeNodes.clear();
    await initFilesystemTree();
  } else {
    await refreshCurrentPage();
  }
});

document.querySelectorAll(".page-tab").forEach((btn) => {
  btn.addEventListener("click", () => setPage(btn.dataset.page));
});

document.querySelectorAll(".topn-tab").forEach((btn) => {
  btn.addEventListener("click", () => {
    state.topnTab = btn.dataset.topn;
    document.querySelectorAll(".topn-tab").forEach((b) => {
      const active = b.dataset.topn === state.topnTab;
      b.classList.toggle("active", active);
      b.setAttribute("aria-selected", String(active));
    });
    loadTopN().catch((err) => showBanner(err.message));
  });
});

async function exitIdu() {
  const btn = el("exit-btn");
  btn.disabled = true;
  try {
    const res = await apiPost("/exit", {});
    stopAnalyzePolling();
    document.querySelectorAll("button, select").forEach((b) => { b.disabled = true; });
    btn.textContent = "Exited";
    showBanner(`idu has exited${res.analysis_canceled ? " and the running analysis was canceled" : ""}. You can close this window.`);
  } catch (err) {
    btn.disabled = false;
    showBanner(err.message);
  }
}

el("exit-btn").addEventListener("click", exitIdu);

// The exit button is only shown if the server supports exiting.
apiGet("/health", {}, { quiet: true })
  .then((h) => { el("exit-btn").hidden = !h.can_exit; })
  .catch(() => {});

el("analyze-run-btn").addEventListener("click", () => startAnalyze(false));
el("analyze-cancel-btn").addEventListener("click", cancelAnalyze);

init();
