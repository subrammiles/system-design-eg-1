// Geometry + geospatial indexing primitives (pure, no dependencies).

const R = 6_371_000; // Earth radius, metres
const rad = (d) => (d * Math.PI) / 180;
const deg = (r) => (r * 180) / Math.PI;

export function haversine(lat1, lon1, lat2, lon2) {
  const dLat = rad(lat2 - lat1);
  const dLon = rad(lon2 - lon1);
  const a = Math.sin(dLat / 2) ** 2 + Math.cos(rad(lat1)) * Math.cos(rad(lat2)) * Math.sin(dLon / 2) ** 2;
  return 2 * R * Math.asin(Math.sqrt(a));
}

/** Initial bearing in degrees [0, 360). */
export function bearing(lat1, lon1, lat2, lon2) {
  const y = Math.sin(rad(lon2 - lon1)) * Math.cos(rad(lat2));
  const x = Math.cos(rad(lat1)) * Math.sin(rad(lat2)) - Math.sin(rad(lat1)) * Math.cos(rad(lat2)) * Math.cos(rad(lon2 - lon1));
  return (deg(Math.atan2(y, x)) + 360) % 360;
}

/** Smallest signed difference b - a in degrees, in (-180, 180]. */
export function angleDiff(a, b) {
  const d = ((b - a + 540) % 360) - 180;
  return d === -180 ? 180 : d;
}

/** Distance (m) from point P to segment AB, plus the projection fraction t in [0,1]. Local equirectangular approx. */
export function pointToSegment(lat, lon, aLat, aLon, bLat, bLon) {
  const k = Math.cos(rad(lat));
  const px = lon * k; const py = lat;
  const ax = aLon * k; const ay = aLat;
  const bx = bLon * k; const by = bLat;
  const dx = bx - ax; const dy = by - ay;
  const len2 = dx * dx + dy * dy;
  const t = len2 ? Math.max(0, Math.min(1, ((px - ax) * dx + (py - ay) * dy) / len2)) : 0;
  const qLat = aLat + t * (bLat - aLat);
  const qLon = aLon + t * (bLon - aLon);
  return { distance: haversine(lat, lon, qLat, qLon), t, lat: qLat, lon: qLon };
}

/** Move `meters` from a point along a bearing. */
export function offset(lat, lon, meters, bearingDeg) {
  const d = meters / R;
  const b = rad(bearingDeg);
  const lat2 = Math.asin(Math.sin(rad(lat)) * Math.cos(d) + Math.cos(rad(lat)) * Math.sin(d) * Math.cos(b));
  const lon2 = rad(lon) + Math.atan2(Math.sin(b) * Math.sin(d) * Math.cos(rad(lat)), Math.cos(d) - Math.sin(rad(lat)) * Math.sin(lat2));
  return { lat: deg(lat2), lon: deg(lon2) };
}

// ------------------------------------------------------------------ geohash
//
// Interleave longitude/latitude bits (Z-order curve), base32-encode. Nearby points share a
// prefix, so "all places in this cell" is a prefix scan on an ordinary B-tree index.

const B32 = '0123456789bcdefghjkmnpqrstuvwxyz';

export function geohashEncode(lat, lon, precision = 8) {
  let latLo = -90; let latHi = 90; let lonLo = -180; let lonHi = 180;
  let hash = ''; let bit = 0; let ch = 0; let even = true;
  while (hash.length < precision) {
    if (even) {
      const mid = (lonLo + lonHi) / 2;
      if (lon >= mid) { ch = (ch << 1) | 1; lonLo = mid; } else { ch <<= 1; lonHi = mid; }
    } else {
      const mid = (latLo + latHi) / 2;
      if (lat >= mid) { ch = (ch << 1) | 1; latLo = mid; } else { ch <<= 1; latHi = mid; }
    }
    even = !even;
    if (++bit === 5) { hash += B32[ch]; bit = 0; ch = 0; }
  }
  return hash;
}

export function geohashBounds(hash) {
  let latLo = -90; let latHi = 90; let lonLo = -180; let lonHi = 180; let even = true;
  for (const c of hash) {
    const v = B32.indexOf(c);
    if (v < 0) throw new Error(`invalid geohash char ${c}`);
    for (let i = 4; i >= 0; i--) {
      const b = (v >> i) & 1;
      if (even) { const mid = (lonLo + lonHi) / 2; if (b) lonLo = mid; else lonHi = mid; }
      else { const mid = (latLo + latHi) / 2; if (b) latLo = mid; else latHi = mid; }
      even = !even;
    }
  }
  return { latLo, latHi, lonLo, lonHi };
}

/** The 8 surrounding cells (computed from the cell centre +- one cell size: robust at any boundary). */
export function geohashNeighbors(hash) {
  const b = geohashBounds(hash);
  const h = b.latHi - b.latLo;
  const w = b.lonHi - b.lonLo;
  const cLat = (b.latLo + b.latHi) / 2;
  const cLon = (b.lonLo + b.lonHi) / 2;
  const out = [];
  for (const dy of [-1, 0, 1]) {
    for (const dx of [-1, 0, 1]) {
      if (!dx && !dy) continue;
      const lat = cLat + dy * h;
      if (lat > 90 || lat < -90) continue;
      const lon = ((cLon + dx * w + 540) % 360) - 180;
      out.push(geohashEncode(lat, lon, hash.length));
    }
  }
  return out;
}

/** Cell size in metres (width, height) for a precision at a latitude. */
export function geohashCellSize(precision, lat) {
  const b = geohashBounds(geohashEncode(lat, 0, precision));
  return {
    width: haversine(lat, b.lonLo, lat, b.lonHi),
    height: haversine(b.latLo, 0, b.latHi, 0),
  };
}

/** Upper bound on how many cells of a precision a lat/lon box can touch (O(1), no enumeration). */
function cellCountForBox(latLo, latHi, lonLo, lonHi, precision) {
  const lonBits = Math.ceil((5 * precision) / 2);
  const latBits = Math.floor((5 * precision) / 2);
  const w = 360 / 2 ** lonBits;
  const h = 180 / 2 ** latBits;
  return (Math.floor((latHi - latLo) / h) + 2) * (Math.floor((lonHi - lonLo) / w) + 2);
}

/** All geohash cells of a precision that intersect a lat/lon box. */
function cellsForBox(latLo, latHi, lonLo, lonHi, precision) {
  const b = geohashBounds(geohashEncode(latLo, lonLo, precision));
  const h = b.latHi - b.latLo;
  const w = b.lonHi - b.lonLo;
  const out = new Set();
  // Walk cell centres from the cell containing the SW corner to past the NE corner.
  for (let la = b.latLo + h / 2; la - h / 2 <= latHi; la += h) {
    for (let lo = b.lonLo + w / 2; lo - w / 2 <= lonHi; lo += w) out.add(geohashEncode(la, lo, precision));
  }
  return [...out];
}

/**
 * Cells guaranteed to cover a circle: the circle's bounding box covered by every intersecting
 * cell, at the FINEST precision that needs at most `maxCells` cells (fewer false candidates).
 * Checking only the cell containing the point is the classic bug: a place 10 m away across a
 * cell edge would be missed. The simple "centre + 8 neighbours" rule is also correct but forces
 * a cell >= radius, which for 800 m means 4.9 km cells and ~60x more rows scanned.
 */
export function coveringCells(lat, lon, radius, maxCells = 24) {
  const dLat = (radius / R) * (180 / Math.PI);
  const dLon = dLat / Math.cos(rad(lat));
  for (let p = 9; p >= 1; p--) {
    // Skip precisions that obviously need too many cells *before* enumerating them: at p=9 a
    // 3 km radius would otherwise generate ~1.5M geohashes just to discover it's too many.
    if (cellCountForBox(lat - dLat, lat + dLat, lon - dLon, lon + dLon, p) > maxCells * 4) continue;
    const cells = cellsForBox(lat - dLat, lat + dLat, lon - dLon, lon + dLon, p);
    if (cells.length <= maxCells) return { precision: p, cells };
  }
  return { precision: 1, cells: cellsForBox(lat - dLat, lat + dLat, lon - dLon, lon + dLon, 1) };
}

// ------------------------------------------------------------------ encoded polyline (Google's format)

export function encodePolyline(points, factor = 1e5) {
  let out = ''; let pLat = 0; let pLon = 0;
  const enc = (v) => {
    let n = v < 0 ? ~(v << 1) : v << 1;
    let s = '';
    while (n >= 0x20) { s += String.fromCharCode((0x20 | (n & 0x1f)) + 63); n >>= 5; }
    return s + String.fromCharCode(n + 63);
  };
  for (const [lat, lon] of points) {
    const la = Math.round(lat * factor); const lo = Math.round(lon * factor);
    out += enc(la - pLat) + enc(lo - pLon);
    pLat = la; pLon = lo;
  }
  return out;
}

export function decodePolyline(str, factor = 1e5) {
  const pts = []; let i = 0; let lat = 0; let lon = 0;
  const dec = () => {
    let res = 0; let shift = 0; let b;
    do { b = str.charCodeAt(i++) - 63; res |= (b & 0x1f) << shift; shift += 5; } while (b >= 0x20);
    return res & 1 ? ~(res >> 1) : res >> 1;
  };
  while (i < str.length) { lat += dec(); lon += dec(); pts.push([lat / factor, lon / factor]); }
  return pts;
}

// ------------------------------------------------------------------ slippy-map tiles (Web Mercator)

export const lon2x = (lon, z) => ((lon + 180) / 360) * 2 ** z;
export const lat2y = (lat, z) => ((1 - Math.log(Math.tan(rad(lat)) + 1 / Math.cos(rad(lat))) / Math.PI) / 2) * 2 ** z;
export const x2lon = (x, z) => (x / 2 ** z) * 360 - 180;
export const y2lat = (y, z) => deg(Math.atan(Math.sinh(Math.PI * (1 - (2 * y) / 2 ** z))));
