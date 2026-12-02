// Deterministic synthetic city ("no real map data offline"): a 41 x 41 street grid (~10 x 10 km)
// centred on Bengaluru's coordinates.
//   every 10th row/col  boulevard     70 km/h, two-way
//   every 5th           arterial      50 km/h, two-way      (row 25 is "MG Road")
//   others              residential   30 km/h, some one-way, ~12% of blocks missing
// Only the strongly connected core is kept (every node can reach every other, one-ways included).
import { geohashEncode, haversine, offset } from './geo.js';

export const CENTER = { lat: 12.9716, lon: 77.5946 };
export const GRID = 41;
export const SPACING = 250; // metres

const ROW_NAMES = { 0: 'Outer Ring Road South', 5: 'Bannerghatta Road', 10: 'Hosur Road', 15: 'Lalbagh Road', 20: 'Residency Road',
  25: 'MG Road', 30: 'Old Airport Road', 35: 'Indiranagar 100ft Road', 40: 'Outer Ring Road North' };
const COL_NAMES = { 0: 'Mysore Road', 5: 'Magadi Road', 10: 'Chord Road', 15: 'Sampige Road', 20: 'Cubbon Road',
  25: 'Brigade Road', 30: 'Richmond Road', 35: 'Airport Road', 40: 'Whitefield Road' };

function rng(seed) {
  let s = seed >>> 0;
  return () => {
    s = (s + 0x6d2b79f5) >>> 0;
    let t = s;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

const classOf = (i) => (i % 10 === 0 ? 'boulevard' : i % 5 === 0 ? 'arterial' : 'residential');
const SPEED = { boulevard: 70, arterial: 50, residential: 30 };
const ordinal = (n) => `${n}${[11, 12, 13].includes(n % 100) ? 'th' : ['th', 'st', 'nd', 'rd'][n % 10] ?? 'th'}`;

export function generateCity(seed = 42) {
  const rand = rng(seed);
  const sw = offset(offset(CENTER.lat, CENTER.lon, (GRID - 1) / 2 * SPACING, 180).lat, CENTER.lon, (GRID - 1) / 2 * SPACING, 270);
  const nodes = [];
  const id = (r, c) => r * GRID + c + 1;
  for (let r = 0; r < GRID; r++) {
    for (let c = 0; c < GRID; c++) {
      const p = offset(offset(sw.lat, sw.lon, r * SPACING, 0).lat, offset(sw.lat, sw.lon, c * SPACING, 90).lon, 0, 0);
      const jitter = classOf(r) === 'residential' && classOf(c) === 'residential' ? 15 : 0;
      const j = offset(p.lat, p.lon, rand() * jitter, rand() * 360);
      nodes.push({ node_id: id(r, c), lat: Number(j.lat.toFixed(6)), lon: Number(j.lon.toFixed(6)), r, c });
    }
  }

  const raw = [];
  const addRoad = (a, b, cls, name, oneway) => {
    const len = Math.round(haversine(a.lat, a.lon, b.lat, b.lon));
    raw.push({ from_node: a.node_id, to_node: b.node_id, length_m: len, speed_kmh: SPEED[cls], road_class: cls, name });
    if (!oneway) raw.push({ from_node: b.node_id, to_node: a.node_id, length_m: len, speed_kmh: SPEED[cls], road_class: cls, name });
  };
  const at = (r, c) => nodes[r * GRID + c];
  for (let r = 0; r < GRID; r++) {
    for (let c = 0; c < GRID; c++) {
      // east-west segment along row r
      if (c + 1 < GRID) {
        const cls = classOf(r);
        const name = ROW_NAMES[r] ?? `${ordinal(r)} Cross`;
        if (cls !== 'residential' || rand() > 0.12) {
          const oneway = cls === 'residential' && r % 3 === 0;
          if (oneway && r % 2) addRoad(at(r, c + 1), at(r, c), cls, name, true);
          else addRoad(at(r, c), at(r, c + 1), cls, name, oneway);
        }
      }
      // north-south segment along column c
      if (r + 1 < GRID) {
        const cls = classOf(c);
        const name = COL_NAMES[c] ?? `${ordinal(c)} Main`;
        if (cls !== 'residential' || rand() > 0.12) {
          const oneway = cls === 'residential' && c % 4 === 0;
          if (oneway && c % 8) addRoad(at(r + 1, c), at(r, c), cls, name, true);
          else addRoad(at(r, c), at(r + 1, c), cls, name, oneway);
        }
      }
    }
  }

  // Keep the strongly connected component containing the centre (Kosaraju, iterative).
  const byId = new Map(nodes.map((n) => [n.node_id, n]));
  const out = new Map(); const inn = new Map();
  for (const e of raw) {
    (out.get(e.from_node) ?? out.set(e.from_node, []).get(e.from_node)).push(e.to_node);
    (inn.get(e.to_node) ?? inn.set(e.to_node, []).get(e.to_node)).push(e.from_node);
  }
  const reach = (start, g) => {
    const seen = new Set([start]); const stack = [start];
    while (stack.length) for (const v of g.get(stack.pop()) ?? []) if (!seen.has(v)) { seen.add(v); stack.push(v); }
    return seen;
  };
  const centre = id((GRID - 1) / 2, (GRID - 1) / 2);
  const fwd = reach(centre, out); const bwd = reach(centre, inn);
  const keep = new Set([...fwd].filter((v) => bwd.has(v)));
  const keptNodes = nodes.filter((n) => keep.has(n.node_id));
  const edges = raw.filter((e) => keep.has(e.from_node) && keep.has(e.to_node)).map((e, i) => ({ edge_id: i + 1, ...e }));

  // Places of interest
  const CATEGORIES = [['cafe', 0.2], ['restaurant', 0.3], ['fuel', 0.06], ['hospital', 0.04], ['atm', 0.12], ['pharmacy', 0.1], ['hotel', 0.08], ['park', 0.1]];
  const PREFIX = { cafe: ['Brew', 'Bean', 'Third Wave', 'Filter', 'Roast', 'Daily'], restaurant: ['Spice', 'Udupi', 'Biryani', 'Dosa', 'Tandoor', 'Thali'],
    fuel: ['IndianOil', 'HP', 'BPCL', 'Shell'], hospital: ['City', 'Sunrise', 'Apollo', 'Care'], atm: ['SBI', 'HDFC', 'ICICI', 'Axis'],
    pharmacy: ['MedPlus', 'Apollo', 'Wellness', 'Health'], hotel: ['Residency', 'Grand', 'Comfort', 'Royal'], park: ['Lake', 'Garden', 'Green', 'Botanical'] };
  const SUFFIX = { cafe: 'Cafe', restaurant: 'Kitchen', fuel: 'Fuel Station', hospital: 'Hospital', atm: 'ATM', pharmacy: 'Pharmacy', hotel: 'Hotel', park: 'Park' };
  const places = [];
  for (let i = 1; i <= 5000; i++) {
    let x = rand(); let category = CATEGORIES[0][0];
    for (const [cat, w] of CATEGORIES) { if ((x -= w) <= 0) { category = cat; break; } }
    const lat = sw.lat + rand() * (keptNodes.at(-1).lat - sw.lat);
    const lon = sw.lon + rand() * (keptNodes.at(-1).lon - sw.lon);
    const name = `${PREFIX[category][Math.floor(rand() * PREFIX[category].length)]} ${SUFFIX[category]} #${i}`;
    places.push({ place_id: i, name, category, lat: Number(lat.toFixed(6)), lon: Number(lon.toFixed(6)),
      rating: Number((2.5 + rand() * 2.5).toFixed(1)), geohash: geohashEncode(lat, lon, 9) });
  }
  return { nodes: keptNodes, edges, places, removedNodes: nodes.length - keptNodes.length };
}
