// Page logic for the public fleet board, v3.  No DOM, no modules.
// The page inlines this file; node tests load it with require.

const ENDPOINTS = ["https://wd1.wsprdaemon.org/", "https://wd2.wsprdaemon.org/"];
const FETCH_TIMEOUT_MS = 10000;
const STALE_AFTER_S = 900;          // a board built more than 15 minutes ago greys out
const TABLES_V3 = ["fleet_site", "fleet_station", "fleet_receiver", "fleet_alarm_v3"];
const VIEWS = ["site", "lag", "grid"];
const LAG_ORDER = ["behind", "unknown", "unreported", "candidate", "ahead", "current"];
const NUMERIC_TYPE = /^(Nullable\()?(U?Int\d+|Float\d+)\)?$/;
const NOT_REPORTED = "not reported yet";

function esc(s) {
  return String(s === null || s === undefined ? "" : s).replace(/[&<>"']/g,
    (c) => ({"&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;"}[c]));
}

// A site's callsign and grid4, escaped; an empty one says it is not reported yet.
function gridText(grid4) { return esc(grid4 ? grid4 : "grid " + NOT_REPORTED); }
function siteText(callsign, grid4) { return esc(callsign ? callsign : "callsign " + NOT_REPORTED) + " " + gridText(grid4); }

function cellText(value) {
  return value === null || value === undefined ? NOT_REPORTED : String(value);
}

function parseHash(hash) {
  const h = String(hash || "").replace(/^#/, "");
  for (const part of h.split(";")) {
    if (part.slice(0, 5) !== "view=") continue;
    const v = part.slice(5);
    if (VIEWS.indexOf(v) >= 0) return {view: v};
  }
  return {view: "site"};
}

function formatHash(state) {
  return state && state.view && state.view !== "site" && VIEWS.indexOf(state.view) >= 0 ? "#view=" + state.view : "#";
}

function parseJson(text) {
  if (text && typeof text === "object") return text;
  try {
    const v = JSON.parse(text);
    return v && typeof v === "object" ? v : {};
  } catch (e) { return {}; }
}

function rankOf(r) {
  const n = r.rank === null || r.rank === undefined || r.rank === "" ? NaN : Number(r.rank);
  return isFinite(n) ? n : Infinity;
}

function byRankThenName(key) {
  return (a, b) => (rankOf(a) === rankOf(b) ? 0 : rankOf(a) < rankOf(b) ? -1 : 1) || String(a[key]).localeCompare(String(b[key]));
}

function staleness(builtAtUtc, nowMs) {
  const b = Number(builtAtUtc);
  if (!b) return "stale";
  return nowMs / 1000 - b > STALE_AFTER_S ? "stale" : "fresh";
}

function ageText(seconds) {
  const s = Math.max(0, seconds);
  if (s < 3600) return Math.max(1, Math.round(s / 60)) + " min";
  if (s < 48 * 3600) return Math.floor(s / 3600) + " h";
  return Math.floor(s / 86400) + " d";
}

function utcText(unix) {
  const d = new Date(Number(unix) * 1000);
  if (!isFinite(d.getTime())) return "unknown time";
  return d.toISOString().slice(0, 16).replace("T", " ") + " UTC";
}

function maxBuiltAt(rows) {
  let m = 0;
  for (const r of rows || []) { const b = Number(r.built_at_utc) || 0; if (b > m) m = b; }
  return m;
}

// Sites in rank order; each holds its stations (rank order), each station its receivers and alarms.
// Nothing is dropped: stations with no site, receivers with no station and alarms that match nothing
// land in a final group whose site is null.
// The station a receiver row sits under.  A row from before the attached
// column: its radio host, else the station serving it.
function kindOf(r) { return r.kind === "reporter" ? "reporter" : "receiver"; }
function attachedTo(r) {
  if (r.kind === undefined) return r.radio_host || r.station;
  return kindOf(r) === "receiver" ? (r.attached || r.station) : r.station;
}

function groupBySite(sites, stations, receivers, alarms) {
  const key = (callsign, grid4) => callsign + " " + grid4;
  const bySite = new Map();
  const out = [];
  for (const site of (sites || []).slice().sort(byRankThenName("callsign"))) {
    const g = {site, stations: [], orphanReceivers: [], orphanAlarms: []};
    bySite.set(key(site.callsign, site.grid4), g);
    out.push(g);
  }
  const unplaced = {site: null, stations: [], orphanReceivers: [], orphanAlarms: []};
  const byStation = new Map();
  for (const s of (stations || []).slice().sort(byRankThenName("station"))) {
    const g = bySite.get(key(s.callsign, s.grid4)) || unplaced;
    const entry = {station: s, receivers: [], clients: [], alarms: []};
    g.stations.push(entry);
    byStation.set(s.station, entry);
  }
  // A receiver row sits under the station its instrument is attached to; a
  // reporter (data no report names an instrument for) under the station whose
  // clients send it.  entry.clients lists what each station's clients serve.
  const byReceiver = new Map();
  for (const r of (receivers || []).slice().sort(byRankThenName("receiver"))) {
    const copy = Object.assign({}, r, {alarms: []});
    const served = byStation.get(r.station);
    if (served) served.clients.push(copy);
    const entry = byStation.get(attachedTo(r));
    if (!entry) { unplaced.orphanReceivers.push(copy); continue; }
    entry.receivers.push(copy);
    byReceiver.set(r.receiver, copy);
  }
  for (const a of alarms || []) {
    if (a.level === "fleet") continue;   // shown above the board
    const target = a.level === "receiver" ? byReceiver.get(a.receiver)
      : a.level === "station" ? byStation.get(a.station) : null;
    if (target) target.alarms.push(a); else unplaced.orphanAlarms.push(a);
  }
  if (unplaced.stations.length || unplaced.orphanReceivers.length || unplaced.orphanAlarms.length) out.push(unplaced);
  return out;
}

// Most behind first; within a state, by station name.
function lagOrder(stations) {
  const pos = (s) => { const i = LAG_ORDER.indexOf(s.version_state); return i < 0 ? LAG_ORDER.length : i; };
  return (stations || []).slice().sort((a, b) => (pos(a) - pos(b)) || String(a.station).localeCompare(String(b.station)));
}

function gridGroups(sites) {
  const m = new Map();
  for (const s of sites || []) {
    if (!m.has(s.grid4)) m.set(s.grid4, []);
    m.get(s.grid4).push(s);
  }
  return Array.from(m.keys()).sort().map((grid4) =>
    ({grid4, sites: m.get(grid4).slice().sort(byRankThenName("callsign"))}));
}

function alarmLine(a, withWhere) {
  const where = withWhere ? esc(a.level) + " " + esc(a.station) + (a.receiver ? " " + esc(a.receiver) : "") + ": " : "";
  return '<div class="alarm' + (a.state === "acknowledged" ? " acked" : "") + '">' + where + "<b>" + esc(a.check) + "</b>" +
    (a.subject ? " " + esc(a.subject) : "") + " (" + esc(a.state) + "), first seen " + esc(utcText(a.first_seen_utc)) + "</div>";
}

// Alarm rows under a station or receiver.  Config faults (drift_fault) can run to dozens, so they fold into
// one closed <details> row; every other alarm stays in view.  fold names the row, so the page
// can reopen it after its once-a-minute redraw.
function alarmRows(alarms, indent, fold) {
  const row = (x) => '<tr class="sub"><td colspan="6">' + (indent ? '<div class="indent">' + x + "</div>" : x) + "</td></tr>";
  const shown = [], folded = [];
  for (const a of alarms || []) (a.check === "drift_fault" ? folded : shown).push(a);
  let h = shown.map((a) => row(alarmLine(a))).join("");
  if (folded.length) h += row('<details class="faults" data-fold="' + esc(fold) + '"><summary>' + folded.length + " config fault" +
    (folded.length === 1 ? "" : "s") + "</summary>" + folded.map((a) => alarmLine(a)).join("") + "</details>");
  return h;
}

// "Needs attention": one line per action, from the server's actions column
// (fleetboard/actions.py): what lags or is wrong, and the command that clears it.
// Local differences that want no action are counted, not listed.
const REPORT_FIX = "see smd align --report on the station";

function attentionHtml(s) {
  if (s.n_fault === null || s.n_fault === undefined) return NOT_REPORTED;
  const lines = parseJson(s.actions);
  if (!Array.isArray(lines)) return esc(faultsText(s));   // a row from before the actions column
  const fix = (f) => f === REPORT_FIX ? "see <code>smd align --report</code> on the station"
    : "<code>" + esc(f) + "</code>";
  let h = lines.map((l) => {
    const what = (Array.isArray(l.what) ? l.what : []).join(", ") + (Number(l.more) > 0 ? " (+" + Number(l.more) + " more)" : "");
    return '<div class="act' + (l.fault ? " fault" : "") + '">' + esc(what) + " &rarr; " + fix(String(l.fix)) + "</div>";
  }).join("");
  const n = Number(s.n_local) || 0;
  if (n > 0) h += '<div class="dim">' + n + " local difference" + (n === 1 ? "" : "s") +
    ", see <code>smd align --report</code></div>";
  return h || "nothing to do";
}

function faultsText(s) {
  if (s.n_fault === null || s.n_fault === undefined) return NOT_REPORTED;
  return s.n_fault + " fault" + (Number(s.n_fault) === 1 ? "" : "s") + ", " + cellText(s.n_drift) + " drift";
}

function reportText(s, nowMs) {
  if (s.last_report_utc === null || s.last_report_utc === undefined) return NOT_REPORTED;
  const age = ageText(nowMs / 1000 - Number(s.last_report_utc)) + " ago";
  return Number(s.stale) === 1 ? '<span class="dim">' + esc(age) + ' <b class="stalemark">stale</b></span>' : esc(age);
}

// "codar: ok; ft8: ok", listing only the sources this receiver is expected to send.  An off-air
// receiver says when its data last arrived instead: its sources hold no alarm of their own, so
// each would still read "ok".
function sourcesText(r, nowMs) {
  const src = parseJson(r.sources);
  const names = Object.keys(src).sort().filter((k) => src[k] && src[k].expected !== false && src[k].state !== "-");
  if (!names.length) return NOT_REPORTED;
  const label = (k) => k.replace(/_/g, " ");
  if (r.verdict === "off") {
    const last = Math.max(...names.map((k) => Number(src[k].last_arrival_utc) || 0));
    const when = last > 0 && nowMs ? "last data " + ageText(nowMs / 1000 - last) + " ago" : "no data";
    return when + " (" + names.map(label).join(", ") + ")";
  }
  return names.map((k) => label(k) + ": " + cellText(src[k].state)).join("; ");
}

const VERDICT_WORD = {ok: "ok", warn: "warning", off: "off the air", grey: "no history yet"};

// A stale board shows no verdict colour: grey for every row.
function vc(stale, v) { return "v-" + (stale ? "grey" : esc(v)); }

// Capacity and archive stay off the page until a feed fills them; devices, clients and lagging
// come from a station's own report (schema 2) and fill the Instruments, Clients and Release
// cells.  feed only ever said "drift", so it is not shown either.
const STATION_HEAD = ["Station", "Instruments", "Clients", "Release", "Needs attention", "Last config report"];

// A station has instruments, clients or both (site > station > instruments and clients).
function reported(s) { return s.feed !== null && s.feed !== undefined; }

// A station's own report (schema 2) lists its instruments: type, model and state only.
const DEVICE_LABEL = {rx888: "RX888", gpsdo: "GPSDO", magnetometer: "magnetometer", ts1: "TS-1", kiwisdr: "KiwiSDR"};

function deviceText(d) {
  const label = DEVICE_LABEL[d.type] || String(d.type);
  const model = typeof d.model === "string" ? d.model : "";
  let name = label;
  if (model && model.toLowerCase().startsWith(label.toLowerCase())) name = model;
  else if (model) name = label + " " + model;
  // A GPSDO in good order is locked; "unlocked" says the rest.
  const state = d.type === "gpsdo" && d.state === "ok" ? "locked" : String(d.state || "unknown");
  return name + " " + state;
}

function ownList(v) {
  const x = parseJson(v);
  return Array.isArray(x) ? x.filter((d) => d && typeof d === "object") : [];
}

function instrumentsText(e) {
  const own = ownList(e.station && e.station.devices);
  if (own.length) return own.map(deviceText).join("; ");
  const names = (e.receivers || []).filter((r) => kindOf(r) === "receiver").map((r) => r.receiver);
  if (names.length) return names.join(", ");
  return reported(e.station) ? "none reported" : NOT_REPORTED;
}

function clientsText(e) {
  const me = e.station.station;
  const own = [], away = new Map(), sending = [];
  for (const r of e.clients || []) {
    if (kindOf(r) === "reporter") { sending.push(r.receiver); continue; }
    const at = attachedTo(r);
    if (at === me) own.push(r);
    else away.set(at, (away.get(at) || 0) + 1);
  }
  const parts = [];
  const mine = parseJson(e.station.clients);
  const names = mine && typeof mine === "object" && !Array.isArray(mine) ? Object.keys(mine).sort() : [];
  if (names.length) parts.push(names.map((k) => k + " " + mine[k]).join(", "));
  if (own.length) parts.push(own.length === 1 ? "for its own receiver" : "for its own " + own.length + " receivers");
  for (const [at, n] of [...away.entries()].sort()) parts.push("for " + n + " receiver" + (n === 1 ? "" : "s") + " on " + at);
  if (sending.length) parts.push("sending as " + sending.join(", "));
  if (parts.length) return parts.join("; ");
  return reported(e.station) ? "none" : NOT_REPORTED;
}

function stationRows(e, nowMs, stale) {
  const s = e.station;
  const name = (s.display_name ? esc(s.display_name) + ' <span class="grid6">' + esc(s.station) + "</span>" : esc(s.station));
  let h = '<tr class="row ' + vc(stale, s.worst) + (Number(s.stale) === 1 ? " is-stale" : "") + '"><td>' + name + "</td>" +
    "<td>" + esc(instrumentsText(e)) + "</td><td>" + esc(clientsText(e)) + "</td>";
  if (!reported(s) && s.seen_through) {
    h += '<td colspan="3" class="empty">seen through ' + esc(s.seen_through) + "; reports nothing itself</td></tr>";
  } else {
    const lag = parseJson(s.lagging);   // the components behind the release it follows
    const behind = Array.isArray(lag) && lag.length ? "; behind it: " + esc(lag.map(String).join(", ")) : "";
    h += '<td class="mono">' + (s.release === null || s.release === undefined ? "release " + NOT_REPORTED : esc(s.release)) +
      ", " + esc(s.version_state) + behind + "</td>" +
      '<td class="attn">' + attentionHtml(s) + "</td>" +
      '<td class="mono">' + reportText(s, nowMs) + "</td></tr>";
  }
  h += alarmRows(e.alarms, false, s.station);
  for (const r of e.receivers || []) {
    h += receiverRows(r, stale, false, nowMs, s.station);
  }
  return h;
}

// One instrument (a receiver), or data no report names an instrument for (a
// reporter).  under: the station row it sits beneath; its clients may run elsewhere.
function receiverRows(r, stale, of, nowMs, under) {
  const what = kindOf(r) === "reporter" ? "data with no instrument named" : "receiver";
  const away = kindOf(r) === "receiver" && r.station && r.station !== under ? " &middot; clients on " + esc(r.station) : "";
  let h = '<tr class="sub rx ' + vc(stale, r.verdict) + '"><td class="indent">' + esc(r.receiver) + ' <span class="grid6">' + esc(r.grid6) + "</span></td>" +
    '<td colspan="5">' + what + (of ? " of " + esc(r.station) : "") + " &middot; " + esc(VERDICT_WORD[r.verdict] || r.verdict) + away +
    " &middot; " + esc(sourcesText(r, nowMs)) + "</td></tr>";
  h += alarmRows(r.alarms, true, r.station + " " + r.receiver);
  return h;
}

// One site block as an escaped HTML string.  stale: the board is old, so every row goes grey.
// A group whose site is null holds what matched no site.
function renderSite(g, nowMs, stale) {
  const site = g.site;
  const head = site
    ? "<h2>" + siteText(site.callsign, site.grid4) + "</h2>"
    : '<h2>Not placed under a site</h2><div class="meta">These rows match no site on the board.</div>';
  const orphanRx = g.orphanReceivers || [];
  const body = !g.stations.length && !orphanRx.length ? '<p class="empty">no stations reported</p>'
    : '<div class="tscroll"><table><thead><tr>' + STATION_HEAD.map((c) => "<th>" + esc(c) + "</th>").join("") +
      "</tr></thead><tbody>" + g.stations.map((e) => stationRows(e, nowMs, stale)).join("") +
      orphanRx.map((r) => receiverRows(r, stale, true, nowMs)).join("") + "</tbody></table></div>";
  const orphans = (g.orphanAlarms || []).map((a) => alarmLine(a, true)).join("");
  return '<section class="site ' + vc(stale, site ? site.worst : "grey") + '">' + head + body + orphans + "</section>";
}

function renderLag(stations, nowMs, stale) {
  if (!(stations || []).length) return '<p class="empty">no stations reported</p>';
  const rows = lagOrder(stations).map((s) =>
    '<tr class="row ' + vc(stale, s.worst) + (Number(s.stale) === 1 ? " is-stale" : "") + '"><td>' + esc(s.display_name || s.station) +
    "</td><td>" + siteText(s.callsign, s.grid4) + '</td><td class="mono">' + (s.release === null || s.release === undefined ? "release " + NOT_REPORTED : esc(s.release)) +
    '</td><td class="mono">' + esc(s.version_state) + '</td><td class="mono">' + reportText(s, nowMs) + "</td></tr>");
  return '<div class="tscroll"><table><thead><tr>' +
    ["Station", "Site", "Release", "Version state", "Last config report"].map((c) => "<th>" + c + "</th>").join("") +
    "</tr></thead><tbody>" + rows.join("") + "</tbody></table></div>";
}

// stations (optional): any with no matching site are listed under "Not placed under a site".
function renderGrid(sites, stale, stations) {
  const placed = new Set((sites || []).map((x) => x.callsign + " " + x.grid4));
  const lost = (stations || []).filter((x) => !placed.has(x.callsign + " " + x.grid4));
  let h = (sites || []).length ? gridGroups(sites).map((g) => "<section><h2>" + gridText(g.grid4) + "</h2>" +
    g.sites.map((s) => '<div class="row ' + vc(stale, s.worst) + '">' + siteText(s.callsign, s.grid4) + " &mdash; " + esc(s.n_stations) + " station" +
      (Number(s.n_stations) === 1 ? "" : "s") + "</div>").join("") + "</section>").join("")
    : '<p class="empty">no sites reported</p>';
  if (lost.length) h += "<section><h2>Not placed under a site</h2>" +
    lost.slice().sort(byRankThenName("station")).map((x) => '<div class="row ' + vc(stale, x.worst) + '">' +
      esc(x.display_name || x.station) + " (" + siteText(x.callsign, x.grid4) + ")</div>").join("") + "</section>";
  return h;
}

function renderFleetAlarms(alarms) {
  return (alarms || []).filter((a) => a.level === "fleet").map((a) => alarmLine(a)).join("");
}

function coerceRows(rows, meta) {
  const cols = (meta || []).filter((m) => NUMERIC_TYPE.test(m.type)).map((m) => m.name);
  for (const row of rows) {
    for (const c of cols) if (row[c] !== null && row[c] !== undefined) row[c] = Number(row[c]);
  }
  return rows;
}

function fetchOnce(fetchFn, url, timeoutMs) {
  const ctl = new AbortController();
  let timer;
  const timeout = new Promise((_, reject) => {
    timer = setTimeout(() => { ctl.abort(); reject(new Error("timeout")); }, timeoutMs);
  });
  const work = (async () => {
    const resp = await fetchFn(url, {signal: ctl.signal});
    if (resp && resp.ok) return resp.json();
    throw new Error("error answer");
  })();
  work.catch(() => {});
  return Promise.race([work, timeout]).finally(() => clearTimeout(timer));
}

// One table, whole, from the first endpoint that answers with data.
async function fetchTable(fetchFn, table, timeoutMs = FETCH_TIMEOUT_MS) {
  const q = "SELECT * FROM sigmondb_public." + table + " FORMAT JSON";
  let last = "no endpoint";
  for (const base of ENDPOINTS) {
    try {
      const body = await fetchOnce(fetchFn, base + "?query=" + encodeURIComponent(q), timeoutMs);
      if (!body || !Array.isArray(body.data)) { last = base + " sent no data"; continue; }
      return {rows: coerceRows(body.data, body.meta)};
    } catch (e) {
      last = base + (e.message === "timeout" ? " timed out" : e.message === "error answer" ? " sent an error" : " unreachable");
    }
  }
  throw new Error(table + ": " + last);
}

// Never returns old rows: when no endpoint answers, data is null and lastGoodMs names the
// time of the last successful load, so the page cannot keep showing stale green.
async function loadAll(fetchFn, last, nowMs, timeoutMs = FETCH_TIMEOUT_MS) {
  try {
    const [sites, stations, receivers, alarms] = await Promise.all(
      TABLES_V3.map((t) => fetchTable(fetchFn, t, timeoutMs)));
    return {data: {sites: sites.rows, stations: stations.rows, receivers: receivers.rows, alarms: alarms.rows},
      asOfMs: nowMs, error: null, lastGoodMs: nowMs};
  } catch (e) {
    return {data: null, asOfMs: null, error: "No public endpoint answered (" + e.message + ")",
      lastGoodMs: last && last.asOfMs ? last.asOfMs : null};
  }
}

if (typeof module !== "undefined") {
  module.exports = {ENDPOINTS, STALE_AFTER_S, esc, cellText, parseHash, formatHash, parseJson, staleness, ageText, utcText,
    maxBuiltAt, groupBySite, lagOrder, gridGroups, renderSite, renderLag, renderGrid, renderFleetAlarms, fetchTable, loadAll, sourcesText, attentionHtml, instrumentsText, clientsText};
}
