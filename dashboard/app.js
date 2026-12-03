/* Live fleet dashboard: MapLibre base map + deck.gl WebGL layers.
 *
 * - Vehicle positions arrive over a WebSocket at 1 Hz. Between ticks the
 *   markers are moved smoothly with linear interpolation in a 60 FPS
 *   requestAnimationFrame loop.
 * - Only vehicles inside the current map view are handed to the GPU layer
 *   (viewport culling).
 * - KPIs, route table and congestion come from the REST API every 15-30 s.
 */
"use strict";

const STATUS_COLORS = {
  EARLY: [59, 130, 246], ON_TIME: [34, 197, 94], MINOR_DELAY: [245, 158, 11],
  SEVERE_DELAY: [239, 68, 68], OFF_ROUTE: [217, 70, 239], STALE: [148, 163, 184],
};
const STATUS_LABEL = {
  EARLY: "Early", ON_TIME: "On time", MINOR_DELAY: "Minor", SEVERE_DELAY: "Severe",
  OFF_ROUTE: "Off route", STALE: "No signal",
};
const LERP_MS = 1000;

const state = {
  token: localStorage.getItem("transit_token"),
  vehicles: new Map(),          // id -> {v, from, to, t0}
  routes: [],
  shapes: {},                   // route_id -> GeoJSON
  congestion: [],
  selected: null,
  routeFilter: "",
  showCongestion: false,
  showHeatmap: false,
  alerts: [],
  lastMsgAt: 0,
  sockets: [],
};

const $ = (id) => document.getElementById(id);
const fmtDelay = (s) => {
  if (s == null || isNaN(s)) return "-";
  const m = Math.round(s / 60);
  return (m > 0 ? "+" : "") + m + " min";
};

// ------------------------------------------------------------------ API
async function api(path) {
  const r = await fetch(path, { headers: { Authorization: "Bearer " + state.token } });
  if (r.status === 401) { showLogin(); throw new Error("unauthorized"); }
  if (!r.ok) throw new Error(path + " -> " + r.status);
  return r.json();
}

function showLogin() {
  closeSockets();
  $("login").classList.remove("hidden");
}

$("login-form").addEventListener("submit", async (e) => {
  e.preventDefault();
  const body = new URLSearchParams(new FormData(e.target));
  const r = await fetch("/api/v1/auth/token", { method: "POST", body });
  if (!r.ok) { $("login-error").textContent = "Sign-in failed (" + r.status + ")"; return; }
  const tok = await r.json();
  state.token = tok.access_token;
  localStorage.setItem("transit_token", state.token);
  $("login").classList.add("hidden");
  start();
});
$("logout").addEventListener("click", () => {
  localStorage.removeItem("transit_token");
  state.token = null;
  showLogin();
});

// ------------------------------------------------------------------ map
const map = new maplibregl.Map({
  container: "map",
  style: "https://basemaps.cartocdn.com/gl/dark-matter-gl-style/style.json",
  center: [13.385, 52.507], zoom: 12.2, pitch: 30, attributionControl: { compact: true },
});
map.addControl(new maplibregl.NavigationControl(), "top-right");
const overlay = new deck.MapboxOverlay({
  interleaved: false, layers: [],
  getTooltip: ({ object, layer }) => {
    if (!object || !layer) return null;
    if (layer.id === "vehicles") {
      const v = object.v;
      return { text: `${v.vehicle_id}  route ${v.route_id}\n${STATUS_LABEL[v.status]}  ${fmtDelay(v.delay_s)}\nnext ${v.next_stop}` };
    }
    if (layer.id === "congestion") return { text: `${object.route_id} segment ${object.stop_idx}\n${object.avg_speed_kmh} km/h` };
    return null;
  },
});
map.addControl(overlay);

function speedColor(kmh) {        // red (slow) -> orange -> green (free flow)
  const t = Math.max(0, Math.min(1, (kmh - 5) / 20));
  if (t < 0.5) { const k = t / 0.5; return [239, Math.round(68 + (158 - 68) * k), Math.round(68 - 57 * k)]; }
  const k = (t - 0.5) / 0.5;
  return [Math.round(245 - (245 - 34) * k), Math.round(158 + (197 - 158) * k), Math.round(11 + (94 - 11) * k)];
}

function hexToRgb(h) { const n = parseInt(h.slice(1), 16); return [(n >> 16) & 255, (n >> 8) & 255, n & 255]; }

function currentPos(rec, now) {
  const k = Math.min(1, (now - rec.t0) / LERP_MS);
  return [rec.from[0] + (rec.to[0] - rec.from[0]) * k, rec.from[1] + (rec.to[1] - rec.from[1]) * k];
}

let frame = 0;
function render() {
  frame++;
  const now = performance.now();
  const b = map.getBounds();
  const visible = [];
  for (const rec of state.vehicles.values()) {
    if (state.routeFilter && rec.v.route_id !== state.routeFilter) continue;
    const p = currentPos(rec, now);
    rec.pos = p;
    if (p[0] < b.getWest() || p[0] > b.getEast() || p[1] < b.getSouth() || p[1] > b.getNorth()) continue;
    visible.push(rec);
  }
  const routeFeatures = Object.entries(state.shapes)
    .filter(([rid]) => !state.routeFilter || rid === state.routeFilter)
    .flatMap(([, gj]) => gj.features);
  const layers = [];
  if (state.showCongestion) {
    layers.push(new deck.PathLayer({
      id: "congestion", data: state.congestion.filter((s) => !state.routeFilter || s.route_id === state.routeFilter),
      getPath: (d) => d.path, getColor: (d) => speedColor(d.avg_speed_kmh), getWidth: 7,
      widthUnits: "pixels", pickable: true, capRounded: true,
    }));
  } else {
    layers.push(new deck.PathLayer({
      id: "routes", data: routeFeatures.filter((f) => f.geometry.type === "LineString"),
      getPath: (f) => f.geometry.coordinates, getColor: (f) => [...hexToRgb(f.properties.color), 170],
      getWidth: 4, widthUnits: "pixels", capRounded: true, jointRounded: true,
    }));
  }
  layers.push(new deck.ScatterplotLayer({
    id: "stops", data: routeFeatures.filter((f) => f.geometry.type === "Point"),
    getPosition: (f) => f.geometry.coordinates, getRadius: 2.5, radiusUnits: "pixels",
    getFillColor: [226, 232, 240, 140],
  }));
  if (state.showHeatmap) {
    layers.push(new deck.HeatmapLayer({
      id: "heat", data: visible.filter((r) => r.v.status === "SEVERE_DELAY" || r.v.status === "MINOR_DELAY"),
      getPosition: (r) => r.pos, getWeight: (r) => Math.max(1, r.v.delay_s / 120), radiusPixels: 50,
      updateTriggers: { getPosition: frame },
    }));
  }
  layers.push(new deck.ScatterplotLayer({
    id: "vehicles", data: visible, pickable: true,
    getPosition: (r) => r.pos,
    getFillColor: (r) => STATUS_COLORS[r.v.status] || [255, 255, 255],
    getLineColor: (r) => (state.selected === r.v.vehicle_id ? [255, 255, 255] : [8, 12, 24]),
    getRadius: (r) => (state.selected === r.v.vehicle_id ? 9 : 6),
    radiusUnits: "pixels", stroked: true, lineWidthUnits: "pixels", getLineWidth: 1.5,
    onClick: ({ object }) => object && selectVehicle(object.v.vehicle_id),
    updateTriggers: { getPosition: frame, getFillColor: frame, getRadius: state.selected, getLineColor: state.selected },
  }));
  overlay.setProps({ layers });
  requestAnimationFrame(render);
}

// ------------------------------------------------------------------ live data
function applyStates(list) {
  const now = performance.now();
  state.lastMsgAt = Date.now();
  for (const v of list) {
    const rec = state.vehicles.get(v.vehicle_id);
    const to = [v.lon, v.lat];
    if (!rec) { state.vehicles.set(v.vehicle_id, { v, from: to, to, t0: now, pos: to }); continue; }
    const cur = currentPos(rec, now);
    const jump = Math.abs(cur[0] - to[0]) + Math.abs(cur[1] - to[1]) > 0.01;   // new trip: snap
    rec.from = jump ? to : cur;
    rec.to = to;
    rec.t0 = now;
    rec.v = v;
  }
}

function closeSockets() {
  for (const ws of state.sockets) { ws.onclose = null; ws.close(); }
  state.sockets = [];
}

function connect(path, onMessage) {
  const proto = location.protocol === "https:" ? "wss" : "ws";
  const ws = new WebSocket(`${proto}://${location.host}${path}?token=${encodeURIComponent(state.token)}`);
  ws.onmessage = (e) => onMessage(JSON.parse(e.data));
  ws.onopen = () => setConn(true);
  ws.onclose = () => {
    setConn(false);
    state.sockets = state.sockets.filter((s) => s !== ws);
    setTimeout(async () => {                        // reconnect, re-checking the token first
      try { await api("/api/v1/routes"); state.sockets.push(connect(path, onMessage)); } catch (_) { /* login shown */ }
    }, 2000);
  };
  return ws;
}

function setConn(ok) {
  $("ws-dot").className = "dot " + (ok ? "ok" : "bad");
  $("ws-text").textContent = ok ? "live" : "reconnecting";
}

// ------------------------------------------------------------------ panels
function updateFleetPanel() {
  const counts = {};
  let ageSum = 0, n = 0;
  const nowS = Date.now() / 1000;
  for (const { v } of state.vehicles.values()) {
    counts[v.status] = (counts[v.status] || 0) + 1;
    if (v.status !== "STALE") { ageSum += nowS - v.ts; n++; }
  }
  const total = state.vehicles.size || 1;
  $("kpi-fleet").textContent = state.vehicles.size;
  $("kpi-latency").textContent = n ? (ageSum / n).toFixed(1) + " s" : "-";
  const order = ["EARLY", "ON_TIME", "MINOR_DELAY", "SEVERE_DELAY", "OFF_ROUTE", "STALE"];
  $("status-bar").innerHTML = order.map((s) =>
    `<div title="${STATUS_LABEL[s]}: ${counts[s] || 0}" style="width:${(100 * (counts[s] || 0)) / total}%;background:rgb(${STATUS_COLORS[s]})"></div>`).join("");
  $("status-legend").innerHTML = order.filter((s) => counts[s]).map((s) =>
    `<span><b style="color:rgb(${STATUS_COLORS[s]})">${counts[s]}</b> ${STATUS_LABEL[s]}</span>`).join("");
  if (state.selected) updateDrillFacts();
}

function drawGauge(pct) {
  const target = 90;
  const ang = (p) => Math.PI * (1 - p / 100);
  const pt = (p, r) => [100 + r * Math.cos(ang(p)), 100 - r * Math.sin(ang(p))];
  const arc = (p, r) => { const [x, y] = pt(p, r); return `M ${100 - r} 100 A ${r} ${r} 0 0 1 ${x.toFixed(1)} ${y.toFixed(1)}`; };
  const col = pct >= target ? "#22c55e" : pct >= 75 ? "#f59e0b" : "#ef4444";
  const [tx1, ty1] = pt(target, 64), [tx2, ty2] = pt(target, 92);
  $("gauge").innerHTML = `
    <path d="${arc(100, 78)}" stroke="#1f2a44" stroke-width="16" fill="none"/>
    <path d="${arc(Math.max(0.5, pct), 78)}" stroke="${col}" stroke-width="16" fill="none"/>
    <line x1="${tx1}" y1="${ty1}" x2="${tx2}" y2="${ty2}" stroke="#e5e7eb" stroke-width="2"/>
    <text x="100" y="92" text-anchor="middle" style="font-size:24px;font-weight:700;fill:#e5e7eb">${pct.toFixed(1)}%</text>
    <text x="${tx2 + 4}" y="${ty2 - 2}" style="font-size:9px">${target}% SLA</text>`;
}

async function refreshPerformance() {
  try {
    const perf = await api("/api/v1/network/performance?window_minutes=15");
    const routes = perf.routes || [];
    $("kpi-otp").textContent = routes.length ? perf.network_on_time_percentage.toFixed(1) + "%" : "-";
    const tot = routes.reduce((a, r) => a + r.samples, 0) || 1;
    $("kpi-delay").textContent = fmtDelay(routes.reduce((a, r) => a + r.average_delay_seconds * r.samples, 0) / tot);
    drawGauge(routes.length ? perf.network_on_time_percentage : 0);
    const color = Object.fromEntries(state.routes.map((r) => [r.route_id, r.color]));
    $("routes-table").querySelector("tbody").innerHTML = routes.map((r) => `
      <tr data-route="${r.route_id}"><td><span class="swatch" style="background:${color[r.route_id]}"></span>${r.route_id}</td>
      <td>${r.on_time_percentage.toFixed(1)}%</td><td>${fmtDelay(r.average_delay_seconds)}</td>
      <td>${fmtDelay(r.p90_delay_seconds)}</td><td>${r.vehicles}</td></tr>`).join("");
  } catch (e) { console.warn(e); }
}

async function refreshCongestion() {
  try { state.congestion = await api("/api/v1/segments/congestion?minutes=10"); } catch (e) { console.warn(e); }
}

function addAlert(a, fresh) {
  state.alerts.unshift(a);
  state.alerts = state.alerts.slice(0, 60);
  const li = document.createElement("li");
  li.className = a.severity + (fresh ? " fresh" : "");
  li.innerHTML = `<div><b>${a.alert_type.replace("_", " ")}</b> ${a.message}</div>
    <div class="meta">${a.severity} · route ${a.route_id} · ${new Date(a.ts * 1000).toLocaleTimeString()}</div>`;
  li.onclick = () => selectVehicle(a.vehicle_id);
  const ul = $("alerts");
  if (fresh) ul.prepend(li); else ul.append(li);
  while (ul.children.length > 60) ul.lastChild.remove();
  $("alert-count").textContent = state.alerts.length;
}

// ------------------------------------------------------------------ drill-down
function updateDrillFacts() {
  const rec = state.vehicles.get(state.selected);
  if (!rec) return;
  const v = rec.v;
  $("drill-title").textContent = `${v.vehicle_id} · route ${v.route_id} (dir ${v.direction})`;
  $("drill-facts").innerHTML = `
    <span>Status <b style="color:rgb(${STATUS_COLORS[v.status]})">${STATUS_LABEL[v.status]}</b></span>
    <span>Delay <b>${fmtDelay(v.delay_s)}</b></span>
    <span>Speed <b>${(v.speed_mps * 3.6).toFixed(0)} km/h</b></span>
    <span>Next stop <b>${v.next_stop}</b></span>
    <span>Off corridor <b>${v.offset_m.toFixed(0)} m</b></span>`;
}

async function selectVehicle(id) {
  state.selected = id;
  const rec = state.vehicles.get(id);
  if (!rec) return;
  $("drill").classList.remove("hidden");
  updateDrillFacts();
  map.easeTo({ center: rec.pos || rec.to, zoom: Math.max(map.getZoom(), 13.5), duration: 600 });
  const v = rec.v;
  try {
    const [sl, hist] = await Promise.all([
      api(`/api/v1/routes/${v.route_id}/stringline?direction=${v.direction}&minutes=30`),
      api(`/api/v1/stops/${v.next_stop}/delay-distribution?hours=24`),
    ]);
    drawStringline(sl, v.trip_id);
    $("hist-title").textContent = `Delay distribution approaching ${v.next_stop} (24 h)`;
    drawHistogram(hist.histogram);
  } catch (e) { console.warn(e); }
}
$("drill-close").onclick = () => { state.selected = null; $("drill").classList.add("hidden"); };

function drawStringline(sl, selectedTrip) {
  const svg = $("stringline");
  const W = svg.clientWidth || 600, H = 230, P = { l: 44, r: 10, t: 8, b: 22 };
  const now = Date.now() / 1000, t0 = now - 30 * 60;
  const x = (t) => P.l + ((t - t0) / (now - t0)) * (W - P.l - P.r);
  const y = (d) => H - P.b - (d / sl.length_m) * (H - P.t - P.b);
  let out = "";
  for (const s of sl.stops) out += `<line x1="${P.l}" x2="${W - P.r}" y1="${y(s.dist_m)}" y2="${y(s.dist_m)}" stroke="#1f2a44"/>`;
  for (let m = 0; m <= 30; m += 5) {
    const t = t0 + m * 60;
    out += `<text x="${x(t)}" y="${H - 6}" text-anchor="middle">-${30 - m}m</text>`;
  }
  out += `<text x="4" y="${y(0)}">0 km</text><text x="4" y="${y(sl.length_m) + 8}">${(sl.length_m / 1000).toFixed(1)} km</text>`;
  for (const trip of sl.trips) {
    const pts = trip.points.filter((p) => p[0] >= t0);
    if (pts.length < 2) continue;
    const sel = trip.trip_id === selectedTrip;
    const sched = pts.map((p) => `${x(p[2]).toFixed(1)},${y(p[1]).toFixed(1)}`).join(" ");
    const act = pts.map((p) => `${x(p[0]).toFixed(1)},${y(p[1]).toFixed(1)}`).join(" ");
    out += `<polyline points="${sched}" fill="none" stroke="#475569" stroke-dasharray="3 3" stroke-width="1"/>`;
    out += `<polyline points="${act}" fill="none" stroke="${sel ? "#38bdf8" : "#94a3b8"}" stroke-width="${sel ? 2.5 : 1.2}"/>`;
  }
  svg.innerHTML = `<clipPath id="c"><rect x="${P.l}" y="0" width="${W - P.l - P.r}" height="${H}"/></clipPath><g clip-path="url(#c)">${out}</g>`
    + out.match(/<text[^>]*>[^<]*<\/text>/g).join("");
}

function drawHistogram(rows) {
  const svg = $("histogram");
  const W = svg.clientWidth || 400, H = 230, P = { l: 34, r: 8, t: 8, b: 22 };
  if (!rows.length) { svg.innerHTML = `<text x="${W / 2}" y="${H / 2}" text-anchor="middle">No data yet</text>`; return; }
  const lo = Math.min(...rows.map((r) => r.delay_minute)), hi = Math.max(...rows.map((r) => r.delay_minute));
  const max = Math.max(...rows.map((r) => r.samples));
  const n = hi - lo + 1, bw = (W - P.l - P.r) / n;
  let out = "";
  for (const r of rows) {
    const h = (r.samples / max) * (H - P.t - P.b);
    const m = r.delay_minute;
    const col = m < -1 ? "#3b82f6" : m < 2 ? "#22c55e" : m < 10 ? "#f59e0b" : "#ef4444";
    out += `<rect x="${P.l + (m - lo) * bw + 1}" y="${H - P.b - h}" width="${Math.max(1, bw - 2)}" height="${h}" fill="${col}"><title>${m} min: ${r.samples}</title></rect>`;
  }
  const step = Math.max(1, Math.ceil(n / 10));
  for (let m = lo; m <= hi; m += step) out += `<text x="${P.l + (m - lo + 0.5) * bw}" y="${H - 6}" text-anchor="middle">${m}</text>`;
  out += `<text x="4" y="${P.t + 8}">${max}</text><text x="${W - P.r}" y="${H - 6}" text-anchor="end">min late</text>`;
  svg.innerHTML = out;
}

// ------------------------------------------------------------------ controls
$("toggle-congestion").onchange = (e) => { state.showCongestion = e.target.checked; if (e.target.checked) refreshCongestion(); };
$("toggle-heatmap").onchange = (e) => { state.showHeatmap = e.target.checked; };
$("route-filter").onchange = (e) => { state.routeFilter = e.target.value; };
$("routes-table").addEventListener("click", (e) => {
  const tr = e.target.closest("tr[data-route]");
  if (!tr) return;
  $("route-filter").value = state.routeFilter = state.routeFilter === tr.dataset.route ? "" : tr.dataset.route;
});

// ------------------------------------------------------------------ start
let started = false;
async function start() {
  try {
    state.routes = await api("/api/v1/routes");
  } catch (_) { return; }
  const sel = $("route-filter");
  sel.innerHTML = `<option value="">All routes</option>` + state.routes.map((r) => `<option value="${r.route_id}">${r.name}</option>`).join("");
  await Promise.all(state.routes.map(async (r) => { state.shapes[r.route_id] = await api(`/api/v1/spatial/shapes/${r.route_id}`); }));
  (await api("/api/v1/alerts/recent?limit=50")).forEach((a) => addAlert(a, false));
  closeSockets();
  state.sockets.push(connect("/ws/live/all", applyStates));
  state.sockets.push(connect("/ws/alerts", (a) => addAlert(a, true)));
  refreshPerformance();
  refreshCongestion();
  if (!started) {
    started = true;
    setInterval(updateFleetPanel, 1000);
    setInterval(refreshPerformance, 15000);
    setInterval(() => state.showCongestion && refreshCongestion(), 30000);
    requestAnimationFrame(render);
  }
}

if (!state.token) showLogin(); else map.on("load", start);
if (state.token && map.loaded()) start();
