// The Ionosphere page's floor method (tasks/iono-map/live/logic.js) on the cases in stdin, for
// tests/test_sigmondb_iono_cells.py, which checks sigmondb/iono_cells.py against it.
//   node iono_cells_parity.js <path to logic.js> < cases.json > answers.json
// cases: {iono: {NAME: value}, floor: [[f, d, h]], dist: [[a, b]], point: [[a, b, frac]], cell: [[lat, lon]],
//         cps: [[a, b]], model: {hour, rows: [{cell_lat, cell_lon, hmf2}]},
//         hour: {rows: [...], heights: {cell: h}, hour}}
const L = require(process.argv[2]);
const c = JSON.parse(require("fs").readFileSync(0, "utf8"));
// The cut and any other IONO constant come from the cases, not from the page's current values:
// the page and the job may cut differently (500 or 1,000 km), and the fixture fixes its own.
Object.assign(L.IONO, c.iono || {});
const out = {};
out.floor = (c.floor || []).map(([f, d, h]) => { const r = L.curvedFloor(f, d, h); return [r.floor, r.clamped]; });
out.dist = (c.dist || []).map(([a, b]) => L.gcDistKm(a, b));
out.point = (c.point || []).map(([a, b, fr]) => L.gcPoint(a, b, fr));
out.cell = (c.cell || []).map(([la, lo]) => L.cellOf(la, lo));
out.cps = (c.cps || []).map(([a, b]) => L.controlPoints(a, b, L.gcDistKm(a, b)).map((p) => [p.at[0], p.at[1], p.hop]));
if (c.model) {
  const m = L.mergeModel(null, c.model.rows.map((r) => Object.assign({hour: c.model.hour, fof2: 5}, r)), [], [c.model.hour], [c.model.hour]);
  const hf = L.modelHeightFor(m);
  out.model = Array.from({length: L.IONO.NLAT * L.IONO.NLON}, (_, k) => hf(c.model.hour, k));
}
if (c.hour) {
  const hs = c.hour.heights || {};
  const prep = L.prepPaths(c.hour.rows, (hour, cell) => (cell in hs ? hs[cell] : L.IONO.H_ASSUMED_KM));
  const cells = L.cellsForHour(prep.paths, c.hour.hour);
  out.hour = {dropped: prep.dropped, cells: [...cells.values()].map((a) =>
    [a.cell, a.floor, a.f_mhz, a.paths, a.heard, a.clamped, a.lat, a.lon]).sort((x, y) => x[0] - y[0])};
}
process.stdout.write(JSON.stringify(out));
