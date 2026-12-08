const test = require("node:test");
const assert = require("node:assert/strict");
const L = require("./logic_v3.js");

const NOW = Date.UTC(2026, 11, 3, 12, 0, 0);
const T = NOW / 1000;

const sites = [
  {callsign: "AC0G", grid4: "EN16", operator_name: null, n_stations: 1, worst: "ok", rank: 2, built_at_utc: T},
  {callsign: "AC0G", grid4: "EM38", operator_name: "Michael", n_stations: 2, worst: "off", rank: 1, built_at_utc: T},
];
const st = (o) => Object.assign({display_name: null, feed: null, seen_through: null, release: null, baseline: null,
  version_state: "unreported", n_fault: null, n_drift: null, last_report_utc: null, stale: 0, capacity: null,
  devices: null, clients: null, archive: null, n_open: 0, n_acked: 0, worst: "grey", rank: 5, built_at_utc: T}, o);
const stations = [
  st({station: "AC0G-ND", callsign: "AC0G", grid4: "EN16", role: "station", feed: "drift", release: "v3.96",
    version_state: "current", n_fault: 0, n_drift: 1, last_report_utc: T - 600, worst: "ok", rank: 3}),
  st({station: "AC0G-B2", callsign: "AC0G", grid4: "EM38", role: "transporter", feed: "drift", release: "v3.95",
    version_state: "behind", n_fault: 1, n_drift: 0, last_report_utc: T - 90000, stale: 1, worst: "off", rank: 1,
    display_name: "B2 <b>box</b>"}),
  st({station: "RADIO-1a2b3c4d", callsign: "AC0G", grid4: "EM38", role: "radio host", seen_through: "AC0G-B2",
    version_state: "unknown", rank: 2}),
];
const receivers = [
  {receiver: "AC0G-B1B", station: "AC0G-B2", radio_host: "RADIO-1a2b3c4d", grid6: "EM38ab", verdict: "ok",
    sources: JSON.stringify({ft8: {expected: true, last_arrival_utc: T - 60, state: "ok"}}),
    spots_vs_usual: "{}", n_open: 0, n_acked: 0, rank: 2, built_at_utc: T},
  {receiver: "AC0G-B1A", station: "AC0G-B2", radio_host: null, grid6: "EM38ab", verdict: "off",
    sources: JSON.stringify({wspr_noise: {expected: true, last_arrival_utc: null, state: "silent"}}),
    spots_vs_usual: "{}", n_open: 1, n_acked: 0, rank: 1, built_at_utc: T},
];
const alarms = [
  {level: "station", station: "AC0G-B2", receiver: null, check: "drift_fault", subject: "x", first_seen_utc: T,
    last_seen_utc: T, state: "open", numbers: "{}", built_at_utc: T},
  {level: "receiver", station: "AC0G-B2", receiver: "AC0G-B1A", check: "silent", subject: "wspr_noise",
    first_seen_utc: T, last_seen_utc: T, state: "open", numbers: "{}", built_at_utc: T},
];

test("cellText: null reads not reported yet, zero stays zero", () => {
  assert.equal(L.cellText(null), "not reported yet");
  assert.equal(L.cellText(undefined), "not reported yet");
  assert.equal(L.cellText(0), "0");
});

test("groupBySite groups stations and receivers in rank order", () => {
  const g = L.groupBySite(sites, stations, receivers, alarms);
  assert.deepEqual(g.map(x => x.site.callsign + " " + x.site.grid4), ["AC0G EM38", "AC0G EN16"]);
  assert.deepEqual(g[0].stations.map(x => x.station.station), ["AC0G-B2", "RADIO-1a2b3c4d"]);
  assert.deepEqual(g[1].stations.map(x => x.station.station), ["AC0G-ND"]);
  // A receiver sits under the station its instrument is attached to (an older row:
  // radio_host, else station); its clients may run elsewhere.
  assert.deepEqual(g[0].stations[0].receivers.map(r => r.receiver), ["AC0G-B1A"]);
  assert.deepEqual(g[0].stations[1].receivers.map(r => r.receiver), ["AC0G-B1B"]);
  assert.deepEqual(g[0].stations[0].clients.map(r => r.receiver), ["AC0G-B1A", "AC0G-B1B"]);
  assert.equal(g[0].stations[0].alarms.length, 1);
  assert.equal(g[0].stations[0].receivers[0].alarms.length, 1);
});

test("lagOrder: behind first, unreported after unknown, current last", () => {
  const rows = ["current", "unreported", "behind", "unknown", "ahead", "candidate"].map((v, i) => ({station: "S" + i, version_state: v}));
  assert.deepEqual(L.lagOrder(rows).map(r => r.version_state),
    ["behind", "unknown", "unreported", "candidate", "ahead", "current"]);
  const ties = L.lagOrder([{station: "B", version_state: "behind"}, {station: "A", version_state: "behind"}]);
  assert.deepEqual(ties.map(r => r.station), ["A", "B"]);
});

test("gridGroups sorts by grid4 and lists each site once", () => {
  const g = L.gridGroups(sites);
  assert.deepEqual(g.map(x => x.grid4), ["EM38", "EN16"]);
  assert.equal(g.reduce((n, x) => n + x.sites.length, 0), 2);
});

test("parseHash / formatHash", () => {
  assert.equal(L.parseHash("#view=lag").view, "lag");
  assert.equal(L.parseHash("#view=grid").view, "grid");
  assert.equal(L.parseHash("#view=bogus").view, "site");
  assert.equal(L.parseHash("").view, "site");
  for (const v of ["site", "lag", "grid"]) assert.equal(L.parseHash(L.formatHash({view: v})).view, v);
});

test("renderSite: escaped, no .local, no empty capacity columns", () => {
  const g = L.groupBySite(sites, stations, receivers, alarms)[0];
  const h = L.renderSite(g, NOW);
  assert.ok(!h.includes(".local"));
  // The Phase 3 status columns stay off; Clients returns, filled from the receiver rows.
  for (const c of ["Feed", "Capacity", "Devices"]) assert.ok(!h.includes("<th>" + c + "</th>"), c);
  assert.ok(h.includes("<th>Needs attention</th>") && h.includes("<th>Last config report</th>"));
  assert.ok(h.includes("<th>Instruments</th>") && h.includes("<th>Clients</th>") && !h.includes("<th>Role</th>"));
  assert.ok(!h.includes("Config faults / drift"));
  assert.ok(h.includes("AC0G EM38"));
  assert.ok(!/operator|Michael/.test(h), "no operator name on the public page");
  assert.ok(h.includes("B2 &lt;b&gt;box&lt;/b&gt;"));
  assert.ok(!h.includes("<b>box"));
  assert.ok(h.includes("seen through AC0G-B2; reports nothing itself"));
  assert.ok(h.includes("stale"));
  assert.ok(h.includes("AC0G-B1A"));
  assert.ok(h.includes("drift_fault"));
});

test("renderSite and renderGrid never mention an operator", () => {
  const g = L.groupBySite(sites, stations, receivers, alarms)[1];
  assert.ok(!/operator/.test(L.renderSite(g, NOW)));
  assert.ok(!/operator|Michael/.test(L.renderGrid(sites, false, stations)));
});

test("esc covers the five characters", () => {
  assert.equal(L.esc(`&<>"'`), "&amp;&lt;&gt;&quot;&#39;");
});

test("renderSite with stale=true shows no verdict colour on any row", () => {
  const g = L.groupBySite(sites, stations, receivers, alarms)[0];
  const h = L.renderSite(g, NOW, true);
  assert.ok(!/v-(ok|warn|off)/.test(h));
  assert.ok(h.includes("v-grey"));
  assert.ok(/v-(ok|off)/.test(L.renderSite(g, NOW, false)));
  const grid = L.renderGrid(sites, true);
  assert.ok(!/v-(ok|warn|off)/.test(grid));
  assert.ok(!/v-(ok|warn|off)/.test(L.renderLag(stations, NOW, true)));
});

test("groupBySite keeps orphans in an unplaced group, never dropping them", () => {
  const lone = st({station: "AC0G-X1", callsign: "ZZ9Z", grid4: "AA00", role: "station"});
  const rx = Object.assign({}, receivers[0], {receiver: "LOST-RX", station: "NO-SUCH", radio_host: null});
  const odd = {level: "galaxy", station: "AC0G-B2", receiver: null, check: "weird", subject: "", first_seen_utc: T,
    last_seen_utc: T, state: "open", numbers: "{}", built_at_utc: T};
  const miss = Object.assign({}, alarms[0], {station: "NO-SUCH", check: "unmatched_check"});
  const g = L.groupBySite(sites, stations.concat([lone]), receivers.concat([rx]), alarms.concat([odd, miss]));
  const last = g[g.length - 1];
  assert.equal(last.site, null);
  assert.deepEqual(last.stations.map(e => e.station.station), ["AC0G-X1"]);
  assert.deepEqual(last.orphanReceivers.map(r => r.receiver), ["LOST-RX"]);
  assert.deepEqual(last.orphanAlarms.map(a => a.check), ["weird", "unmatched_check"]);
  const h = L.renderSite(last, NOW, false);
  assert.ok(h.includes("Not placed under a site") && h.includes("AC0G-X1") && h.includes("LOST-RX") && h.includes("weird"));
  assert.equal(L.groupBySite(sites, stations, receivers, alarms).filter(x => x.site === null).length, 0);
});

test("empty sites with stations still renders the stations", () => {
  const g = L.groupBySite([], stations, receivers, alarms);
  assert.equal(g.length, 1);
  const h = L.renderSite(g[0], NOW, false);
  assert.ok(h.includes("AC0G-B2") && h.includes("AC0G-ND"));
});

test("null release, empty site, non-numeric rank", () => {
  const nr = st({station: "AC0G-N1", callsign: "AC0G", grid4: "EM38", role: "station", version_state: "unknown"});
  const g = L.groupBySite(sites, [nr], [], []);
  assert.ok(L.renderSite(g[0], NOW, false).includes("release not reported yet, unknown"));
  assert.ok(L.renderSite({site: sites[0], stations: []}, NOW, false).includes("no stations reported"));
  const order = L.groupBySite([{callsign: "B", grid4: "AA00", rank: null}, {callsign: "A", grid4: "AA00", rank: "x"},
    {callsign: "C", grid4: "AA00", rank: 1}], [], [], []).map(x => x.site.callsign);
  assert.deepEqual(order, ["C", "A", "B"]);
});

test("renderGrid with no sites still shows the stations and says so", () => {
  const h = L.renderGrid([], false, stations);
  assert.ok(h.includes("no sites reported") && h.includes("Not placed under a site") && h.includes("AC0G-ND"));
  assert.ok(!/v-(ok|warn|off)/.test(L.renderGrid([], true, stations)));
  assert.ok(!L.renderGrid(sites, false, stations).includes("Not placed"));
});

test("renderLag with no stations says so", () => {
  assert.ok(L.renderLag([], NOW, false).includes("no stations reported"));
});

test("two fleet alarms carry no stray prefix", () => {
  const fa = (c) => ({level: "fleet", station: "", receiver: null, check: c, subject: "", first_seen_utc: T,
    last_seen_utc: T, state: "open", numbers: "{}", built_at_utc: T});
  const h = L.renderFleetAlarms([fa("one"), fa("two")]);
  assert.ok(h.includes("one") && h.includes("two"));
  assert.ok(!h.includes("fleet :") && !h.includes("fleet "));
});

test("an empty grid4 or callsign reads not reported yet, escaped, in every view", () => {
  const site = {callsign: "", grid4: "", operator_name: null, n_stations: 1, worst: "ok", rank: 1, built_at_utc: T};
  const s = st({station: "X<1>", callsign: "", grid4: "", role: "station", feed: "drift", release: "v3.96",
    version_state: "current", worst: "ok", rank: 1});
  const head = L.renderSite({site, stations: [{station: s, alarms: [], receivers: []}]}, NOW, false);
  assert.ok(head.includes("<h2>callsign not reported yet grid not reported yet</h2>"), head);
  const lag = L.renderLag([s], NOW, false);
  assert.ok(lag.includes("<td>callsign not reported yet grid not reported yet</td>"), lag);
  assert.ok(lag.includes("X&lt;1&gt;") && !lag.includes("X<1>"));
  const grid = L.renderGrid([site], false, [st({station: "Y", callsign: "", grid4: "", worst: "ok"})]);
  assert.ok(grid.includes("<h2>grid not reported yet</h2>"), grid);
  assert.ok(grid.includes("callsign not reported yet grid not reported yet &mdash;"), grid);
  const lost = L.renderGrid([], false, [st({station: "Y", callsign: "", grid4: "", worst: "ok"})]);
  assert.ok(lost.includes("Y (callsign not reported yet grid not reported yet)"), lost);
  // A reported pair is shown as it is, escaped.
  const odd = L.renderLag([st({station: "Z", callsign: "A<B", grid4: "EM38", release: "v3.96"})], NOW, false);
  assert.ok(odd.includes("<td>A&lt;B EM38</td>"), odd);
});

test("renderSite: config faults fold into one closed disclosure row; other alarms stay open", () => {
  const more = alarms.concat([Object.assign({}, alarms[0], {subject: "y"}),
    {level: "station", station: "AC0G-B2", receiver: null, check: "off_air", subject: "", first_seen_utc: T,
      last_seen_utc: T, state: "open", numbers: "{}", built_at_utc: T}]);
  const h = L.renderSite(L.groupBySite(sites, stations, receivers, more)[0], NOW, false);
  const det = h.match(/<details class="faults"[^>]*><summary>([^<]*)<\/summary>([\s\S]*?)<\/details>/);
  assert.ok(det, "drift faults sit inside a <details> element");
  assert.ok(!/<details[^>]*\sopen/.test(h), "closed by default");
  assert.equal(det[1], "2 config faults");
  assert.equal((det[2].match(/drift_fault/g) || []).length, 2);
  assert.equal((h.match(/drift_fault/g) || []).length, 2, "no drift fault outside the fold");
  const outside = h.replace(det[0], "");
  assert.ok(outside.includes("<b>off_air</b>"), "other alarms stay visible");
  assert.ok(outside.includes("<b>silent</b>"));
});

test("renderSite: one config fault reads singular; none adds no fold", () => {
  const h1 = L.renderSite(L.groupBySite(sites, stations, receivers, alarms)[0], NOW, false);
  assert.ok(h1.includes("<summary>1 config fault</summary>"));
  const h0 = L.renderSite(L.groupBySite(sites, stations, receivers, alarms.slice(1))[0], NOW, false);
  assert.ok(!h0.includes("<details"));
});

test("each drift-fault fold carries its station (and receiver) as data-fold, escaped", () => {
  const rxa = {level: "receiver", station: "AC0G-B2", receiver: "AC0G-B1A", check: "drift_fault", subject: "z",
    first_seen_utc: T, last_seen_utc: T, state: "open", numbers: "{}", built_at_utc: T};
  const h = L.renderSite(L.groupBySite(sites, stations, receivers, alarms.concat([rxa]))[0], NOW, false);
  assert.ok(h.includes('<details class="faults" data-fold="AC0G-B2">'));
  assert.ok(h.includes('<details class="faults" data-fold="AC0G-B2 AC0G-B1A">'));
});

test("sourcesText: name: state, expected sources only; off says when data last came", () => {
  const src = JSON.stringify({codar: {expected: true, last_arrival_utc: T - 60, state: "ok"},
    ft8: {expected: false, last_arrival_utc: null, state: "-"},
    hfdl: {expected: true, last_arrival_utc: T - 120, state: "quiet"}});
  assert.equal(L.sourcesText({verdict: "warn", sources: src}, NOW), "codar: ok; hfdl: quiet");
  assert.equal(L.sourcesText({verdict: "off", sources: src}, (T + 9 * 86400) * 1000), "last data 9 d ago (codar, hfdl)");
  assert.equal(L.sourcesText({verdict: "ok", sources: "{}"}, NOW), "not reported yet");
});

test("receiver row: verdict in words, then sources", () => {
  const g = L.groupBySite(sites, stations, receivers, alarms)[0];
  const h = L.renderSite(g, NOW);
  assert.ok(/ft8: ok/.test(h), h);
  assert.ok(!/ft8 ok/.test(h));
});

const KFS = st({station: "KFS-MAIN", callsign: "KFS", grid4: "CM87", role: "station", feed: "drift", release: "v3.95.6",
  version_state: "behind", n_fault: 1, n_drift: 17, n_local: 1, last_report_utc: T - 600, worst: "warn", rank: 1,
  actions: JSON.stringify([
    {fix: "smd align --apply", what: ["catch up v3.95.6 to v3.96", "build station-web"], more: 0, fault: true},
    {fix: "pm-align --apply", what: ["Proxmox host differs from its VM"], more: 0, fault: false},
    {fix: "see smd align --report on the station", what: ["unit a", "unit b", "unit c"], more: 4, fault: true}])});

test("attentionHtml: one line per action, naming what and the command", () => {
  const h = L.attentionHtml(KFS);
  assert.equal((h.match(/class="act/g) || []).length, 3);
  assert.ok(h.includes("catch up v3.95.6 to v3.96, build station-web &rarr; <code>smd align --apply</code>"));
  assert.ok(h.includes("Proxmox host differs from its VM &rarr; <code>pm-align --apply</code>"));
  assert.ok(h.includes("unit a, unit b, unit c (+4 more) &rarr; see <code>smd align --report</code> on the station"));
  assert.ok(/class="act fault"/.test(h));
  assert.ok(h.includes("1 local difference, see <code>smd align --report</code>"));
});

test("attentionHtml: nothing to do, plural local differences, escaping", () => {
  const ok = st({n_fault: 0, n_drift: 0, n_local: 0, actions: "[]"});
  assert.equal(L.attentionHtml(ok), "nothing to do");
  const two = st({n_fault: 0, n_drift: 2, n_local: 2, actions: "[]"});
  assert.ok(L.attentionHtml(two).includes("2 local differences"));
  const bad = st({n_fault: 1, n_drift: 0, n_local: 0,
    actions: JSON.stringify([{fix: "<x>", what: ["<b>"], more: 0, fault: true}])});
  const h = L.attentionHtml(bad);
  assert.ok(h.includes("&lt;b&gt;") && h.includes("&lt;x&gt;") && !h.includes("<b>"));
});

test("attentionHtml: unreported, and an older row without actions falls back to counts", () => {
  assert.equal(L.attentionHtml(st({})), "not reported yet");
  assert.equal(L.attentionHtml(st({n_fault: 2, n_drift: 5})), "2 faults, 5 drift");
});

// Site > station > instruments and clients (Michael, 2026-12-07).
const KSITE = [{callsign: "KFS", grid4: "CM87", operator_name: null, n_stations: 3, worst: "ok", rank: 1, built_at_utc: T}];
const KST = [
  st({station: "KFS-MAIN", callsign: "KFS", grid4: "CM87", role: "station", feed: "drift", n_fault: 0, n_drift: 0,
    actions: "[]", n_local: 0, release: "v3.96", version_state: "current", worst: "ok", rank: 1}),
  st({station: "KFS-SE-NW", callsign: "KFS", grid4: "CM87", role: "radio host", feed: "drift", n_fault: 0, n_drift: 0,
    actions: "[]", n_local: 0, release: "v3.96", version_state: "current", worst: "ok", rank: 2}),
  st({station: "KFS-X", callsign: "KFS", grid4: "CM87", role: "station", feed: "drift", n_fault: 0, n_drift: 0,
    actions: "[]", n_local: 0, release: "v3.96", version_state: "current", worst: "ok", rank: 3}),
];
const krx = (o) => Object.assign({grid6: "CM87tj", verdict: "ok", spots_vs_usual: "{}", n_open: 0, n_acked: 0, rank: 1,
  built_at_utc: T, sources: JSON.stringify({ft8: {expected: true, last_arrival_utc: T - 60, state: "ok"}})}, o);
const KRX = [
  krx({receiver: "KFS-SE", station: "KFS-MAIN", radio_host: "KFS-SE-NW", attached: "KFS-SE-NW", kind: "receiver"}),
  krx({receiver: "KFS-NW", station: "KFS-MAIN", radio_host: "KFS-SE-NW", attached: "KFS-SE-NW", kind: "receiver"}),
  krx({receiver: "KFS-MAIN", station: "KFS-MAIN", radio_host: null, attached: null, kind: "reporter",
    sources: JSON.stringify({codar: {expected: true, last_arrival_utc: T - 60, state: "ok"}})}),
  krx({receiver: "KFS-X1", station: "KFS-X", radio_host: null, attached: "KFS-X", kind: "receiver"}),
];

test("instruments sit under the station they are attached to; clients name where their data comes from", () => {
  const g = L.groupBySite(KSITE, KST, KRX, [])[0];
  const by = Object.fromEntries(g.stations.map((e) => [e.station.station, e]));
  assert.deepEqual(by["KFS-SE-NW"].receivers.map((r) => r.receiver), ["KFS-NW", "KFS-SE"]);
  assert.deepEqual(by["KFS-MAIN"].receivers.map((r) => r.receiver), ["KFS-MAIN"]);
  assert.equal(L.instrumentsText(by["KFS-SE-NW"]), "KFS-NW, KFS-SE");
  assert.equal(L.instrumentsText(by["KFS-MAIN"]), "none reported");
  assert.equal(L.clientsText(by["KFS-SE-NW"]), "none");
  assert.equal(L.clientsText(by["KFS-MAIN"]), "for 2 receivers on KFS-SE-NW; sending as KFS-MAIN");
  assert.equal(L.clientsText(by["KFS-X"]), "for its own receiver");
});

test("receiver rows say receiver or reporter, and where the clients run", () => {
  const h = L.renderSite(L.groupBySite(KSITE, KST, KRX, [])[0], NOW, false);
  assert.ok(h.includes("receiver &middot; ok &middot; clients on KFS-MAIN &middot; ft8: ok"), h);
  assert.ok(h.includes("data with no instrument named &middot; ok &middot; codar: ok"));
  assert.ok(h.includes("receiver &middot; ok &middot; ft8: ok"));   // KFS-X1: clients on its own station
  assert.ok(!h.includes("radio host"));
});

test("an unreported station: its known instruments show, its clients are not reported", () => {
  const b1 = st({station: "AC0G-B1", callsign: "AC0G", grid4: "EM38", role: "radio host", seen_through: "AC0G-B2"});
  const rx = [krx({receiver: "AC0G-B1A", station: "AC0G-B2", radio_host: "AC0G-B1", attached: "AC0G-B1", kind: "receiver"})];
  const e = L.groupBySite([sites[1]], [b1], rx, [])[0].stations[0];
  assert.equal(L.instrumentsText(e), "AC0G-B1A");
  assert.equal(L.clientsText(e), "not reported yet");
  const h = L.renderSite(L.groupBySite([sites[1]], [b1], rx, [])[0], NOW, false);
  assert.ok(h.includes("seen through AC0G-B2; reports nothing itself"));
  assert.equal(L.instrumentsText({station: st({station: "Q"}), receivers: [], clients: []}), "not reported yet");
});

// Schema 2 (2026-12-08): a station's own report names its instruments, clients and lagging components.
test("instruments: the station's own list first, else the receivers", () => {
  const devices = JSON.stringify([{type: "rx888", model: "", state: "ok"}, {type: "gpsdo", model: "LBE-1421", state: "ok"},
    {type: "magnetometer", model: "", state: "ok"}, {type: "ts1", model: "TS-1", state: "ok"},
    {type: "rx888", model: "RX888 MkII", state: "bootloader"}, {type: "kiwisdr", model: "", state: "absent"}]);
  const b1 = st({station: "AC0G-B1", callsign: "AC0G", grid4: "EM38", role: "radio host", feed: "drift", devices});
  const rx = [krx({receiver: "AC0G-B1A", station: "AC0G-B2", radio_host: "AC0G-B1", attached: "AC0G-B1", kind: "receiver"})];
  const e = L.groupBySite([sites[1]], [b1], rx, [])[0].stations[0];
  assert.equal(L.instrumentsText(e),
    "RX888 ok; GPSDO LBE-1421 locked; magnetometer ok; TS-1 ok; RX888 MkII bootloader; KiwiSDR absent");
  // an empty or unreadable own list falls back to the receivers it serves
  for (const d of ["[]", null, "not json", "{}"]) {
    assert.equal(L.instrumentsText(Object.assign({}, e, {station: Object.assign({}, b1, {devices: d})})), "AC0G-B1A");
  }
});

test("clients: the station's own clients first, then where their data comes from", () => {
  const s = st({station: "KFS-MAIN", callsign: "KFS", grid4: "CM87", role: "station", feed: "drift",
    clients: JSON.stringify({"hf-timestd": "active", "wspr-recorder": "failed"}), rank: 1});
  const g = L.groupBySite(KSITE, [s, KST[1]], KRX.slice(0, 3), [])[0];
  const main = g.stations.find((x) => x.station.station === "KFS-MAIN");
  assert.equal(L.clientsText(main),
    "hf-timestd active, wspr-recorder failed; for 2 receivers on KFS-SE-NW; sending as KFS-MAIN");
  const none = Object.assign({}, main, {clients: [], station: Object.assign({}, s, {clients: "{}"})});
  assert.equal(L.clientsText(none), "none");
});

test("release cell names the components behind the followed release", () => {
  const s = st({station: "AC0G-B1", callsign: "AC0G", grid4: "EM38", role: "radio host", feed: "drift",
    release: "v3.96", version_state: "current", lagging: JSON.stringify(["hf-timestd", "ka9q-radio"]),
    actions: "[]", n_fault: 0, n_drift: 0, worst: "ok", rank: 1});
  const h = L.renderSite(L.groupBySite([sites[1]], [s], [], [])[0], NOW, false);
  assert.ok(h.includes("v3.96, current; behind it: hf-timestd, ka9q-radio"), h);
  assert.ok(!h.includes("seen through"));
  const none = L.renderSite(L.groupBySite([sites[1]], [Object.assign({}, s, {lagging: "[]"})], [], [])[0], NOW, false);
  assert.ok(!none.includes("behind it"));
});

test("own-report cells escape what they show", () => {
  const s = st({station: "X", callsign: "AC0G", grid4: "EM38", role: "station", feed: "drift",
    devices: JSON.stringify([{type: "rx888", model: "<b>x</b>", state: "ok"}]),
    lagging: JSON.stringify(["<i>y</i>"]), actions: "[]", n_fault: 0, n_drift: 0, worst: "ok", rank: 1});
  const h = L.renderSite(L.groupBySite([sites[1]], [s], [], [])[0], NOW, false);
  assert.ok(!h.includes("<b>x") && !h.includes("<i>y"), h);
});

test("the page renders an instrument's type, model and state, never a serial or detail", () => {
  const devices = JSON.stringify([{type: "rx888", model: "", state: "ok", serial: "10.0.0.7",
    detail: {host: "b1.local", ip: "192.168.1.5"}, hostname: "b1-host", host_key: "hk"}]);
  const s = st({station: "AC0G-B1", callsign: "AC0G", grid4: "EM38", role: "radio host", feed: "drift",
    devices, actions: "[]", n_fault: 0, n_drift: 0, worst: "ok", rank: 1});
  const h = L.renderSite(L.groupBySite([sites[1]], [s], [], [])[0], NOW, false);
  assert.ok(h.includes("RX888 ok"), h);
  assert.ok(!/\.local|b1-host|host_key|\b\d{1,3}(\.\d{1,3}){3}\b/.test(h), h);
});
