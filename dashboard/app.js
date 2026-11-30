"use strict";
const $ = (id) => document.getElementById(id);
const state = { token: "", selected: null, snapshot: null, p95: [], lastFrame: 0, controller: null, crashing: new Set() };
const names = { charge_card: "Charge card", reserve_inventory: "Reserve inventory", generate_invoice: "Generate invoice", send_email: "Send email" };
const el = (tag, className, text) => { const node = document.createElement(tag); if (className) node.className = className; if (text !== undefined) node.textContent = text; return node; };
const number = (n) => Number(n || 0).toLocaleString();
const time = (date) => new Date(date).toLocaleTimeString([], {hour: "2-digit", minute: "2-digit", second: "2-digit", hour12: false});
let toastTimer;
function toast(message, error = false) { $("toast").textContent = message; $("toast").className = `cf-toast${error ? " error" : ""}`; $("toast").hidden = false; clearTimeout(toastTimer); toastTimer = setTimeout(() => { $("toast").hidden = true; }, 6000); }
async function api(path, options = {}) {
  const response = await fetch(path, {...options, headers: {...(state.token ? {Authorization: `Bearer ${state.token}`} : {}), ...options.headers}});
  if (!response.ok) { let message = `Request failed (${response.status})`; try { const data = await response.json(); message = typeof data.detail === "string" ? data.detail : JSON.stringify(data.detail); } catch { /* A gateway can return a non-JSON error body. */ } throw new Error(message); }
  return response.json();
}
async function action(button, fn) { button.disabled = true; try { await fn(); } catch (error) { toast(error.message, true); } finally { button.disabled = false; } }
async function submitDemo(failing = false) { const data = await api(`/api/demo?failing=${failing}`, {method: "POST"}); state.selected = data.id; toast(failing ? "Failure demo submitted. Watch retries exhaust into the DLQ." : "Order pipeline submitted. Kill a busy worker to watch recovery."); await renderWorkflow(); }
$("run-demo").addEventListener("click", (e) => action(e.currentTarget, () => submitDemo()));
$("empty-demo").addEventListener("click", (e) => action(e.currentTarget, () => submitDemo()));
$("failure-demo").addEventListener("click", (e) => action(e.currentTarget, () => submitDemo(true)));
$("auth-button").addEventListener("click", () => $("auth-dialog").showModal());
$("auth-cancel").addEventListener("click", () => $("auth-dialog").close());
$("auth-form").addEventListener("submit", (event) => { event.preventDefault(); state.token = $("api-token").value.trim(); $("api-token").value = ""; $("auth-dialog").close(); state.controller?.abort(); });
document.querySelectorAll("nav a").forEach((link) => link.addEventListener("click", () => { document.querySelector("nav a.active")?.classList.remove("active"); link.classList.add("active"); }));

function connection(text, mode) { $("connection").className = `connection ${mode}`; $("connection").replaceChildren(el("span", "status-dot"), document.createTextNode(text)); }
function badge(status) { return el("span", `badge ${status}`, status.toUpperCase()); }
function renderMetrics(data) {
  const m = data.metrics;
  $("completed").textContent = number(m.counts.succeeded);
  $("throughput").textContent = m.throughput_per_second.toFixed(2);
  $("queue-depth").textContent = number(m.queue_depth);
  $("running-count").textContent = `${number(m.counts.running)} running`;
  $("recoveries").textContent = number(m.recoveries);
  for (const key of ["p50", "p95", "p99"]) { const val = m.latency[key]; $(key).replaceChildren(document.createTextNode(val == null ? "—" : number(Math.round(val))), ...(val == null ? [] : [el("small", "", "ms")])); }
  $("sample-count").textContent = `${number(m.latency.samples)} completed`;
  if (m.latency.p95 != null) { state.p95.push(m.latency.p95); if (state.p95.length > 45) state.p95.shift(); }
  const values = state.p95, max = Math.max(1, ...values) * 1.2;
  const points = values.map((v, i) => `${i * 340 / Math.max(1, values.length - 1)},${110 - v / max * 100}`);
  $("spark-line").setAttribute("d", points.length > 1 ? `M${points.join(" L")}` : "");
  $("spark-area").setAttribute("d", points.length > 1 ? `M0,120 L${points.join(" L")} L340,120 Z` : "");
}
function renderWorkers(data) {
  const workers = data.workers, online = workers.filter(w => w.status === "online").length;
  $("worker-count").textContent = online;
  $("fleet-summary").textContent = `${online} / ${workers.length} online`;
  $("worker-grid").replaceChildren(...workers.map(worker => {
    const card = el("article", "worker-card"), head = el("div", "worker-head");
    head.append(el("span", "worker-icon", "▤"), el("span", "worker-name", worker.id), el("span", `worker-status ${worker.status}`, worker.status));
    const meta = el("div", "worker-meta"); meta.append(el("span", "", `${worker.active_tasks} / ${worker.concurrency} slots active`), el("span", "", `Heartbeat ${(worker.heartbeat_age_ms / 1000).toFixed(1)}s ago`));
    const slots = el("div", "slots"); for (let i = 0; i < worker.concurrency; i++) slots.append(el("span", `slot${i < worker.active_tasks ? " used" : ""}`));
    const bottom = el("div", "worker-bottom"), button = el("button", "danger", state.crashing.has(worker.session) ? "Crash requested" : "Simulate Crash");
    button.disabled = worker.status !== "online" || !data.chaos_enabled || state.crashing.has(worker.session);
    button.title = data.chaos_enabled ? "Hard-exit this worker process; leases will recover its tasks" : "Chaos is disabled on this server";
    button.addEventListener("click", () => action(button, async () => { await api(`/api/chaos/kill-worker/${encodeURIComponent(worker.id)}`, {method: "POST"}); state.crashing.add(worker.session); toast(`${worker.id} crash requested. Watch its tasks recover after lease expiry.`); }));
    bottom.append(el("span", "", `Session ${worker.session.slice(0, 8)}`), button); card.append(head, meta, slots, bottom); return card;
  }));
  if (!workers.length) $("worker-grid").append(el("p", "empty-inline", "No worker heartbeats yet. Start the worker processes to dispatch tasks."));
}
function renderRuns(data) {
  $("workflow-count").textContent = data.workflows.length;
  $("run-total").textContent = `${data.workflows.length} RECENT RUNS`;
  if (!data.workflows.length) return;
  $("runs-body").replaceChildren(...data.workflows.map(run => {
    const row = el("tr", run.id === state.selected ? "selected" : ""), first = el("td"), button = el("button", "run-select", run.name);
    button.addEventListener("click", async () => { state.selected = run.id; renderRuns(state.snapshot); await renderWorkflow(); $("workflows").scrollIntoView({behavior: "smooth", block: "center"}); });
    first.append(button, el("small", "", run.id.slice(0, 13)));
    const status = el("td"); status.append(badge(run.status)); row.append(first, status, el("td", "", time(run.created_at))); return row;
  }));
}
async function renderWorkflow() {
  if (!state.selected) return;
  const selected = state.selected;
  try {
    const workflow = await api(`/api/workflows/${selected}`);
    if (state.selected !== selected) return;
    $("workflow-subtitle").textContent = workflow.name;
    $("workflow-status").className = `badge ${workflow.status}`;
    $("workflow-status").textContent = workflow.status.toUpperCase();
    $("workflow-id").textContent = `RUN ${workflow.id.slice(0, 13)}`;
    const demo = workflow.tasks.length === 4 && workflow.tasks.every(t => Object.hasOwn(names, t.name));
    const graph = el("div", demo ? "graph" : "task-list");
    if (demo) { const svg = document.createElementNS("http://www.w3.org/2000/svg", "svg"); svg.setAttribute("viewBox", "0 0 600 232"); svg.setAttribute("preserveAspectRatio", "none"); svg.setAttribute("aria-hidden", "true"); const path = document.createElementNS(svg.namespaceURI, "path"); path.setAttribute("class", "graph-connector"); path.setAttribute("d", "M160 116 C200 116 190 57 240 57 M160 116 C200 116 190 175 240 175 M365 57 C420 57 410 116 450 116 M365 175 C420 175 410 116 450 116"); svg.append(path); graph.append(svg); }
    const positions = {charge_card: "root", reserve_inventory: "branch1", generate_invoice: "branch2", send_email: "join"};
    workflow.tasks.forEach(task => {
      const node = el("div", `graph-node ${task.status} ${demo ? positions[task.name] : ""}`), title = el("div", "node-title");
      title.append(el("span", "node-symbol", task.status === "succeeded" ? "✓" : task.status === "running" ? "↻" : task.status === "dead" ? "!" : "◇"), document.createTextNode(names[task.name] || task.name));
      node.append(title, el("div", "node-status", `${task.status} · attempt ${task.attempt}`));
      node.title = `${task.name}\nWorker: ${task.worker_id || "unassigned"}\nFence: ${task.fence}\nDependencies: ${task.depends_on.join(", ") || "none"}${task.error ? `\n${task.error}` : ""}`;
      graph.append(node);
    });
    $("graph").replaceChildren(graph);
  } catch (error) { if (state.lastFrame) console.error("Workflow refresh:", error.message); }
}
function renderEvents(data) {
  if (!data.events.length) return;
  $("events").replaceChildren(...data.events.map(event => {
    const row = el("div", "event-row"), description = el("div"), kind = event.kind.split(".")[1];
    description.append(el("div", `event-kind ${kind}`, event.kind));
    const detail = event.detail;
    const parts = [detail.task_name || detail.name || detail.worker_id, detail.worker_id && detail.task_name ? detail.worker_id : null, detail.attempt ? `attempt ${detail.attempt}` : null, detail.previous_worker ? `from ${detail.previous_worker}` : null, detail.delay_ms ? `backoff ${Math.round(detail.delay_ms)}ms` : null, detail.error].filter(Boolean);
    description.append(el("div", "event-detail", parts.join(" · ") || event.workflow_id?.slice(0, 13) || "cluster"));
    row.append(el("span", "event-time", time(event.at)), description); return row;
  }));
}
function renderDLQ(data) {
  const count = data.metrics.counts.dead || 0;
  $("dead-count").textContent = count; $("dlq-total").textContent = `${count} task${count === 1 ? "" : "s"}`;
  if (!data.dlq.length) { const empty = el("div", "dlq-empty"), info = el("div"); info.append(el("strong", "", "No dead letters"), el("p", "", "Tasks that exhaust their retry budget will appear here.")); empty.append(el("span", "", "✓"), info); $("dlq-list").replaceChildren(empty); return; }
  $("dlq-list").replaceChildren(...data.dlq.map(task => {
    const row = el("div", "dead-row"), info = el("div"), button = el("button", "btn secondary", "Retry from DLQ");
    info.append(el("h3", "", names[task.name] || task.name), el("p", "", task.error), el("small", "", `${task.attempt} attempts · task ${task.id.slice(0, 13)} · fence ${task.fence}`));
    button.addEventListener("click", () => action(button, async () => { const result = await api(`/api/dlq/${task.id}/retry`, {method: "POST"}); state.selected = result.workflow_id; toast("Task replayed with a new retry budget. Dependent tasks can resume."); }));
    row.append(info, button); return row;
  }));
}
function render(data) { state.snapshot = data; state.lastFrame = Date.now(); connection("Live telemetry", ""); if (!state.selected && data.workflows.length) state.selected = data.workflows[0].id; renderMetrics(data); renderWorkers(data); renderRuns(data); renderEvents(data); renderDLQ(data); renderWorkflow(); $("last-update").textContent = `Updated ${time(data.at)}`; }
async function connect() {
  let delay = 1000;
  while (true) {
    state.controller = new AbortController();
    try {
      const response = await fetch("/api/events", {headers: state.token ? {Authorization: `Bearer ${state.token}`} : {}, signal: state.controller.signal});
      if (!response.ok) throw new Error(response.status === 401 ? "API token required" : `Stream unavailable (${response.status})`);
      const reader = response.body.getReader(), decoder = new TextDecoder(); let buffer = ""; delay = 1000;
      while (true) {
        const {value, done} = await reader.read(); if (done) throw new Error("Stream disconnected");
        buffer += decoder.decode(value, {stream: true}); let end;
        while ((end = buffer.indexOf("\n\n")) >= 0) { const frame = buffer.slice(0, end); buffer = buffer.slice(end + 2); const data = frame.split("\n").find(line => line.startsWith("data: ")); if (frame.startsWith("event: snapshot") && data) render(JSON.parse(data.slice(6))); else if (frame.startsWith("event: degraded")) connection("Telemetry degraded", "offline"); }
      }
    } catch (error) { connection(error.name === "AbortError" ? "Reconnecting" : error.message, "offline"); }
    await new Promise(resolve => setTimeout(resolve, delay)); delay = Math.min(delay * 2, 10000);
  }
}
setInterval(() => { if (state.lastFrame && Date.now() - state.lastFrame > 5000) connection("Telemetry stale · reconnecting", "offline"); }, 2000);
connect();
