// Minimal rasterizer + PNG encoder (no image libraries): an RGBA buffer, thick lines, dots,
// then PNG = signature + IHDR + IDAT (zlib-deflated scanlines) + IEND, each chunk CRC32-checked.
import zlib from 'node:zlib';

export class Canvas {
  constructor(w, h, bg = null) {
    this.w = w; this.h = h;
    this.px = Buffer.alloc(w * h * 4);
    if (bg) for (let i = 0; i < w * h; i++) this.px.set(bg, i * 4);
  }

  set(x, y, [r, g, b, a = 255]) {
    if (x < 0 || y < 0 || x >= this.w || y >= this.h) return;
    const i = (y * this.w + x) * 4;
    if (a === 255) { this.px[i] = r; this.px[i + 1] = g; this.px[i + 2] = b; this.px[i + 3] = 255; return; }
    const al = a / 255; const ia = 1 - al;
    this.px[i] = r * al + this.px[i] * ia; this.px[i + 1] = g * al + this.px[i + 1] * ia; this.px[i + 2] = b * al + this.px[i + 2] * ia;
    this.px[i + 3] = Math.min(255, a + this.px[i + 3] * ia);
  }

  dot(x, y, radius, color) {
    const r2 = radius * radius;
    for (let dy = -radius; dy <= radius; dy++) for (let dx = -radius; dx <= radius; dx++) if (dx * dx + dy * dy <= r2) this.set(Math.round(x + dx), Math.round(y + dy), color);
  }

  /** Thick line: stamp a disc along a Bresenham-like walk. */
  line(x0, y0, x1, y1, width, color) {
    const len = Math.hypot(x1 - x0, y1 - y0);
    const steps = Math.max(1, Math.ceil(len));
    const r = Math.max(0, (width - 1) / 2);
    for (let s = 0; s <= steps; s++) {
      const x = x0 + ((x1 - x0) * s) / steps; const y = y0 + ((y1 - y0) * s) / steps;
      if (r < 0.5) this.set(Math.round(x), Math.round(y), color);
      else this.dot(x, y, Math.round(r), color);
    }
  }

  png() {
    const raw = Buffer.alloc((this.w * 4 + 1) * this.h);
    for (let y = 0; y < this.h; y++) this.px.copy(raw, y * (this.w * 4 + 1) + 1, y * this.w * 4, (y + 1) * this.w * 4); // filter byte 0
    const chunk = (type, data) => {
      const len = Buffer.alloc(4); len.writeUInt32BE(data.length);
      const td = Buffer.concat([Buffer.from(type), data]);
      const crc = Buffer.alloc(4); crc.writeUInt32BE(zlib.crc32(td) >>> 0);
      return Buffer.concat([len, td, crc]);
    };
    const ihdr = Buffer.alloc(13);
    ihdr.writeUInt32BE(this.w, 0); ihdr.writeUInt32BE(this.h, 4);
    ihdr[8] = 8; ihdr[9] = 6; ihdr[10] = 0; ihdr[11] = 0; ihdr[12] = 0; // 8-bit RGBA
    return Buffer.concat([
      Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]),
      chunk('IHDR', ihdr), chunk('IDAT', zlib.deflateSync(raw, { level: 6 })), chunk('IEND', Buffer.alloc(0)),
    ]);
  }
}
