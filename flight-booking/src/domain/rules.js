// Pure business rules: seat layout, dynamic pricing, overbooking, refunds, PNR, signed quotes.
import { createHmac, randomInt, timingSafeEqual } from 'node:crypto';

// ------------------------------------------------------------------ seat layout

/**
 * Aircraft configuration -> ordered seat list. ordinal = bit index in the Redis seat bitmap.
 * e.g. { BUSINESS: { rows: [1, 2], letters: 'ACDF' }, ECONOMY: { rows: [3, 30], letters: 'ABCDEF' } }
 */
export function buildSeatMap(layout) {
  const seats = [];
  for (const [cabin, { rows: [from, to], letters }] of Object.entries(layout)) {
    for (let row = from; row <= to; row++) {
      for (const letter of letters) {
        const position = letter === letters[0] || letter === letters.at(-1) ? 'WINDOW'
          : (letters.indexOf(letter) === letters.length / 2 - 1 || letters.indexOf(letter) === letters.length / 2) ? 'AISLE' : 'MIDDLE';
        seats.push({ seat_no: `${row}${letter}`, ordinal: seats.length, cabin, row, letter, position });
      }
    }
  }
  return seats;
}

// ------------------------------------------------------------------ dynamic pricing

/** Seats get more expensive as the cabin fills and as departure approaches. */
export function dynamicPrice({ baseFare, sold, held, capacity, departsAt, now = Date.now() }) {
  const load = (sold + held) / capacity;
  const demand = load < 0.5 ? 1.0 : load < 0.75 ? 1.2 : load < 0.9 ? 1.5 : 2.0;
  const days = (new Date(departsAt).getTime() - now) / 86_400_000;
  const timing = days > 30 ? 0.9 : days > 7 ? 1.0 : days > 3 ? 1.2 : 1.4;
  const price = Math.round((baseFare * demand * timing) / 1000) * 1000; // round to ₹10 (paise)
  return { price, factors: { load: Number(load.toFixed(3)), demand, timing } };
}

// ------------------------------------------------------------------ overbooking

/** Sell a few more than physical seats (no-shows), never for seat-assigned bookings. */
export const sellLimit = (capacity, overbookPct) => capacity + Math.floor((capacity * overbookPct) / 100);

// ------------------------------------------------------------------ cancellation

export function refundFor({ amount, departsAt, now = Date.now() }) {
  const hours = (new Date(departsAt).getTime() - now) / 3_600_000;
  const pct = hours > 72 ? 90 : hours > 24 ? 75 : hours > 3 ? 25 : 0;
  return { pct, amount: Math.floor((amount * pct) / 100) };
}

// ------------------------------------------------------------------ PNR

const PNR_ALPHABET = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789'; // no 0/O/1/I confusion
export const newPnr = () => Array.from({ length: 6 }, () => PNR_ALPHABET[randomInt(PNR_ALPHABET.length)]).join('');

// ------------------------------------------------------------------ price quotes

/**
 * "Price refresh" before payment: the client gets a signed quote; holding with it locks that
 * price for its lifetime even if the live price moves (no ₹5000-in-search, ₹8000-at-checkout).
 */
export function signQuote(payload, secret) {
  const data = Buffer.from(JSON.stringify(payload)).toString('base64url');
  return `${data}.${createHmac('sha256', secret).update(data).digest('base64url')}`;
}

export function verifyQuote(token, secret, now = Date.now()) {
  if (typeof token !== 'string') return null;
  const [data, sig] = token.split('.');
  const expected = Buffer.from(createHmac('sha256', secret).update(data ?? '').digest('base64url'));
  if (!sig || expected.length !== Buffer.from(sig).length || !timingSafeEqual(expected, Buffer.from(sig))) return null;
  const q = JSON.parse(Buffer.from(data, 'base64url').toString());
  return q.exp >= now ? q : null;
}
