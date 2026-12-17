"use strict";

// The same state machine drives a synthetic, seekable timeline and the local
// monitor. Only a loopback page can ever make API requests, always same-origin.
const local = ["localhost", "127.0.0.1", "[::1]"].includes(location.hostname);
const live = local && new URLSearchParams(location.search).get("demo") !== "1";
const $ = id => document.getElementById(id);
const number = n => n.toLocaleString("en-US");
const pad = n => String(n).padStart(2, "0");
const label = n => "Shard " + pad(n);
const plural = (n, word) => number(n) + " " + word + (n === 1 ? "" : "s");
const pageSize = 24;
const states = {shard_started: "active", shard_retry: "active", shard_failed: "failed",
                shard_done: "done", shard_reused: "reused", shard_queued: "queued"};
const statusNames = {active: "Mapping", failed: "Failed", done: "Saved", reused: "Reused",
                     queued: "Queued", stopped: "Unfinished", idle: "Idle"};
let runs = [], current, page = 0, detail, lastFeed;
let disconnected = false;

function node(tag, text, style) {
  const el = document.createElement(tag);
  if (text != null) el.textContent = text;
  if (style) el.className = style;
  return el;
}

function reset(run) {
  Object.assign(run, {after: 0, start: null, finish: null, slots: [], shards: new Map(),
    history: [], issues: [], boundaries: [], active: 0, saved: 0, processed: 0,
    retries: 0, reused: 0, failed: 0, error: "", last: null});
}

function record(list, event) {
  list.push(event);
  if (list.length > 100) list.shift();
}

function apply(run, e) {
  if (!Number.isSafeInteger(e.seq) || e.seq <= run.after) return;
  if (e.kind === "run_started") {
    // Resume starts its own counters. Retain recent prior events for context.
    const {history, issues, boundaries} = run;
    reset(run);
    Object.assign(run, {history, issues, boundaries, start: e});
    run.slots = Array(Math.min(32, e.workers)).fill(null);
    record(run.boundaries, e);
  } else if (e.kind === "run_finished") {
    run.finish = e;
    run.processed = e.processed;
    run.active = 0;
    record(run.boundaries, e);
    if (!e.complete) record(run.issues, e);
  } else if (run.start && !run.finish && Object.hasOwn(states, e.kind)) {
    let shard = run.shards.get(e.shard);
    if (!shard) {
      shard = {id: e.shard, history: [], count: e.count};
      run.shards.set(e.shard, shard);
    }
    const next = states[e.kind];
    if (shard.state === "active") run.active--;
    shard.state = next;
    shard.attempt = e.attempt;
    record(shard.history, e);
    if (next === "active") {
      run.active++;
      // Events identify shards, not threads. Reuse a free visual lane.
      if (!run.slots.includes(shard)) {
        const i = run.slots.findIndex(slot => slot?.state !== "active");
        if (i >= 0) run.slots[i] = shard;
      }
    }
    if (next === "done" || next === "reused") {
      run.processed += e.count;
      run.saved++;
      if (next === "reused") run.reused++;
    }
    if (e.kind === "shard_retry") run.retries++;
    if (next === "failed") run.failed++;
    if (next === "failed" || e.kind === "shard_retry") record(run.issues, e);
  }
  run.last = e;
  run.after = e.seq;
  record(run.history, e);
}

function phase(run) {
  if (run.error || disconnected) return ["Offline", "failed"];
  if (!run.start) return ["Waiting", ""];
  if (run.finish) return run.finish.complete ? ["Complete", "done"] : ["Incomplete", "failed"];
  if (live && Date.now() - Date.parse(run.last.at) > 30000) return ["No recent events", ""];
  if (run.active) return ["Mapping", "active"];
  if (run.saved + run.failed === run.start.shards) return ["Reducing", "active"];
  return [run.start.resume ? "Resuming" : "Queuing", "active"];
}

function state(shard) {
  if (!shard) return "idle";
  return current.finish && ["active", "queued"].includes(shard.state) ? "stopped" : shard.state;
}

function selectRun(run) {
  if (current === run) return;
  current = run;
  if ($("inspect").open) $("inspect").close();
  $("filter").value = "all";
  page = 0;
  lastFeed = null;
  render();
}

function initRun(item) {
  const run = {id: item.id, name: item.name};
  reset(run);
  const button = node("button"), title = node("strong", run.name);
  const status = node("span"), bar = node("progress"), counts = node("small");
  title.title = run.name;
  bar.setAttribute("aria-label", "Records processed");
  button.append(title, status, bar, counts);
  button.onclick = () => selectRun(run);
  Object.assign(run, {button, status, bar, counts});
  return run;
}

function setRuns(items) {
  const old = new Map(runs.map(r => [r.id, r]));
  const next = items.map(item => old.get(item.id) || initRun(item));
  if (runs.length === next.length && runs.every((r, i) => r === next[i])) return;
  runs = next;
  $("runs").replaceChildren(...runs.map(r => r.button));
  if (!runs.includes(current)) selectRun(runs[0]);
}

function renderNav() {
  $("runCount").textContent = number(runs.length);
  let active = 0;
  for (const r of runs) {
    const [text, style] = phase(r);
    r.button.setAttribute("aria-current", String(r === current));
    r.status.textContent = text;
    r.button.className = style;
    r.bar.max = r.start?.selected || 1;
    r.bar.value = r.processed;
    r.counts.textContent = r.start ? number(r.processed) + " / " + number(r.start.selected) + " records" : "No events";
    if (style === "active") active += r.active;
  }
  $("combined").textContent = plural(active, "active worker") + " across " + plural(runs.length, "run");
}

// A pair of SVG buses stretches with the available screen width. Path
// coordinates are normalised and terminate at the centre of each lane.
function drawBus(id, visible) {
  const paths = visible.map((entry, i) => {
    const path = document.createElementNS("http://www.w3.org/2000/svg", "path");
    const y = (i + .5) * 100 / visible.length;
    const [a, b] = id === "in" ? [50, y] : [y, 50];
    path.setAttribute("d", "M0 " + a + " C48 " + a + " 52 " + b + " 100 " + b);
    path.setAttribute("class", entry.style);
    return path;
  });
  $(id).replaceChildren(...paths);
}

function drawFlow(run) {
  const slots = run.slots.slice(0, 6).map(shard => ({
    title: shard ? label(shard.id) : "Idle",
    note: shard?.state === "active" && !run.finish ? "Try " + shard.attempt : shard ? statusNames[state(shard)] : "",
    style: state(shard)
  }));
  if (run.slots.length > 6) {
    const rest = run.slots.slice(5).filter(s => state(s) === "active").length;
    slots[5] = {title: "+" + (run.slots.length - 5) + " slots", note: rest + " busy", style: rest ? "active" : "idle"};
  }
  const key = JSON.stringify(slots);
  if ($("lanes").dataset.key !== key) {
    $("lanes").dataset.key = key;
    $("lanes").replaceChildren(...slots.map(s => {
      const lane = node("div", null, s.style);
      lane.append(node("strong", s.title), node("span", s.note));
      return lane;
    }));
    drawBus("in", slots);
    drawBus("out", slots);
  }
  $("selected").textContent = number(run.start.selected);
  $("processed").textContent = number(run.processed);
  $("result").className = "endpoint" + (run.finish?.complete ? " done" : "");
  $("activity").textContent = plural(run.reused, "checkpoint") + " reused";
  let caption = plural(run.start.selected, "record") + " selected from " + number(run.start.total) + ".";
  if (!run.start.selected) caption = "No records selected. Coverage is undefined.";
  else if (run.finish && !run.finish.complete) {
    caption = live ? "Incomplete. Check the report before resuming." : "Shard 13 failed. Next: resume from 23 checkpoints.";
  } else if (run.start.resume) {
    caption = run.finish && !live ? "Recovered: 1 shard rerun, 23 reused." : "Resume pass. Valid checkpoints skip the mapper.";
  } else if (run.failed) caption = plural(run.failed, "failed shard") + ". Missing records do not count as processed.";
  $("caption").textContent = caption;
}

function describe(e) {
  switch (e.kind) {
    case "run_started": return e.resume ? "Resume started" : "Run started";
    case "run_finished": return e.complete ? "Run complete" : "Run incomplete";
    case "shard_started": return label(e.shard) + (e.attempt > 1 ? " · try " + e.attempt : " started");
    case "shard_done": return label(e.shard) + " saved";
    case "shard_queued": return label(e.shard) + " queued";
    case "shard_retry": return label(e.shard) + " retry";
    case "shard_failed": return label(e.shard) + " failed";
    case "shard_reused": return label(e.shard) + " reused";
    default: return "Unknown event";
  }
}

function eventLine(e) {
  const type = e.kind === "run_finished" ? (e.complete ? "done" : "failed") : states[e.kind];
  const li = node("li", null, type);
  const time = node("time", e.at.slice(11, 19));
  time.dateTime = e.at;
  time.title = e.at;
  li.append(time, node("span", describe(e)));
  return li;
}

function drawFeed() {
  const filter = $("filter").value;
  const events = filter === "issues" ? current.issues : filter === "runs" ? current.boundaries : current.history;
  if (lastFeed === events.at(-1)) return;
  lastFeed = events.at(-1);
  const list = $("feed");
  const offset = list.scrollTop, height = list.scrollHeight;
  list.replaceChildren(...events.slice().reverse().map(eventLine));
  if (!events.length) list.append(node("li", "No events yet."));
  list.scrollTop = offset > 0 ? offset + list.scrollHeight - height : 0;
}

function drawDetail() {
  const shard = current.shards.get(detail);
  $("detailTitle").textContent = label(detail);
  $("detailMeta").textContent = shard ? statusNames[state(shard)] + " · " + plural(shard.count, "record")
    + " · " + plural(shard.attempt || 0, "attempt") + " · UTC" : "Waiting for events";
  $("history").replaceChildren(...(shard?.history || []).map(eventLine));
}

function drawTiles() {
  const count = current.start.shards;
  page = Math.min(page, Math.max(0, Math.ceil(count / pageSize) - 1));
  const start = page * pageSize, end = Math.min(start + pageSize, count);
  $("pages").hidden = count <= pageSize;
  $("prev").disabled = !page;
  $("next").disabled = end === count;
  $("range").textContent = number(start + 1) + "–" + number(end);
  const tiles = $("tiles");
  if (tiles.childElementCount !== end - start) {
    tiles.replaceChildren(...Array.from({length: end - start}, () => node("button")));
  }
  for (let i = start; i < end; i++) {
    const id = i + 1, shard = current.shards.get(id), style = shard ? state(shard) : "queued";
    const btn = tiles.children[i - start];
    btn.textContent = pad(id);
    btn.className = style;
    btn.title = label(id) + " · " + statusNames[style];
    btn.setAttribute("aria-label", btn.title + ". Inspect history");
    btn.onclick = () => {
      detail = id;
      drawDetail();
      $("inspect").showModal();
    };
  }
  if ($("inspect").open) drawDetail();
}

function metric(id, a, b) {
  $(id).replaceChildren(number(a), node("small", " / " + number(b)));
}

function render() {
  $("layout").hidden = !current;
  if (!current) return;
  renderNav();
  const r = current;
  const [text, style] = phase(r);
  $("name").textContent = r.name;
  $("phase").className = style;
  if ($("phase").textContent !== text) $("phase").textContent = text;
  $("warning").hidden = !r.error;
  $("warning").textContent = r.error;
  $("data").hidden = !r.start;
  if (!r.start) {
    $("meta").textContent = "Waiting for a run start event.";
    return;
  }
  const m = r.start;
  const backend = m.backend === "codex" ? "Codex · " + (m.model || "default") : "Keyword";
  $("meta").textContent = backend + " · " + (m.resume ? "Resume" : "Initial pass")
    + " · " + plural(m.shards, "shard");
  $("coverage").textContent = m.selected ? (100 * r.processed / m.selected).toFixed(1).replace(/\.0$/, "") + "%" : "—";
  metric("workers", r.active, m.workers);
  metric("saved", r.saved, m.shards);
  $("retries").textContent = number(r.retries);
  $("failed").textContent = number(r.failed);
  $("failed").className = r.failed ? "failed" : "";
  document.body.classList.toggle("stale", style !== "active");
  drawFlow(r);
  drawFeed();
  drawTiles();
}

$("filter").onchange = () => {
  lastFeed = null;
  $("feed").scrollTop = 0;
  drawFeed();
};
$("next").onclick = () => { page++; drawTiles(); };
$("prev").onclick = () => { page--; drawTiles(); };

async function get(path) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), 6000);
  try {
    const response = await fetch(path, {
      cache: "no-store", mode: "same-origin", redirect: "error", signal: controller.signal
    });
    if (!response.ok) throw response;
    const data = await response.json();
    if (!Array.isArray(data)) throw new Error("Expected array");
    return data;
  } finally {
    clearTimeout(timer);
  }
}

// A fixed number of fetches per tick avoids overloading the local server.
// Prioritise the focused run and rotate through the remaining swarms.
let cursor = 0, nextList = 0;
async function sync(run) {
  try {
    const events = await get("/api/events?run=" + encodeURIComponent(run.id) + "&after=" + run.after);
    run.error = "";
    for (const event of events) apply(run, event);
    return events.length === 200;
  } catch (error) {
    run.error = error.status === 413 ? "This log exceeds the monitor’s read limit."
      : "Event stream unavailable. Showing the last snapshot and retrying.";
    if (error.status === 404) nextList = 0;
    return false;
  }
}

async function watch() {
  let delay = 700;
  try {
    if (Date.now() >= nextList) {
      setRuns(await get("/api/runs"));
      nextList = Date.now() + 3000;
    }
    const batch = new Set(current ? [current] : []);
    while (batch.size < Math.min(3, runs.length)) batch.add(runs[cursor++ % runs.length]);
    const pending = await Promise.all([...batch].map(sync));
    if (pending.some(Boolean)) delay = 40;
    disconnected = false;
    $("notice").hidden = !!current;
    $("notice").textContent = "Waiting for runs. Start a job in the monitored directory or try the synthetic replay.";
  } catch {
    disconnected = true;
    $("notice").hidden = false;
    $("notice").textContent = "Run list unavailable. Retrying the local monitor…";
    delay = 1500;
  }
  render();
  setTimeout(watch, delay);
}

function clock(ms) {
  const seconds = Math.floor(ms / 1000);
  return pad(Math.floor(seconds / 60)) + ":" + pad(seconds % 60);
}

async function demo() {
  const fixtures = await get("./demo-events.json");
  setRuns(fixtures);
  const epoch = Math.min(...fixtures.map(r => Date.parse(r.events[0].at)));
  const length = Math.max(...fixtures.map(r => Date.parse(r.events.at(-1).at))) - epoch;
  const seek = $("seek");
  seek.max = length / 1000;
  $("duration").textContent = clock(length);
  $("transport").hidden = false;
  $("notice").hidden = true;
  let time = 0, stamp = performance.now(), playing = false;

  function move(ms) {
    const rewind = ms < time;
    time = Math.max(0, Math.min(length, ms));
    let changed = rewind;
    fixtures.forEach((fixture, i) => {
      const run = runs[i];
      if (rewind) { reset(run); run.index = 0; }
      run.index ??= 0;
      const events = fixture.events;
      while (run.index < events.length && Date.parse(events[run.index].at) <= epoch + time) {
        apply(run, events[run.index++]);
        changed = true;
      }
    });
    if (changed) render();
    seek.value = time / 1000;
    $("position").textContent = clock(time);
    if (time === length) play(false);
  }

  function play(value) {
    playing = value;
    stamp = performance.now();
    if (playing && time === length) move(0);
    document.body.classList.toggle("paused", !playing);
    $("playText").textContent = playing ? "Pause" : time === length ? "Replay" : "Play";
    $("icon").setAttribute("d", playing ? "M3 2h4v12H3zM10 2h4v12h-4z" : "M3 1l11 7-11 7z");
  }

  $("play").onclick = () => play(!playing);
  $("restart").onclick = () => { move(0); play(true); };
  seek.oninput = () => { move(Number(seek.value) * 1000); play(false); };
  const reduced = matchMedia("(prefers-reduced-motion: reduce)");
  move(reduced.matches ? 9500 : 0);
  play(!reduced.matches);
  setInterval(() => {
    const now = performance.now();
    if (playing && !document.hidden) move(time + (now - stamp) * Number($("speed").value));
    stamp = now;
  }, 100);
}

$("source").textContent = live ? "Local monitor" : "Synthetic replay";
$("explain").textContent = live ? "Read-only · Event times in UTC · " : "Synthetic events, not live runs or measured timings. Times in UTC.";
if (local) {
  const link = node("a", live ? "Try replay" : "Local monitor", "link");
  link.href = live ? "?demo=1" : "./";
  $("explain").append(" ", link);
}
if (live) watch();
else demo().catch(() => {
  $("notice").hidden = false;
  $("notice").textContent = "Could not load the synthetic replay. Check the connection and reload.";
});
