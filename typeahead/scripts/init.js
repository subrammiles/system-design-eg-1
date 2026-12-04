// Schema + a realistic seed corpus: ~2,000 queries with 30 days of history (idempotent).
import { readFile } from 'node:fs/promises';
import { createPg, retry } from '../src/shared/clients.js';

const pool = createPg();
await retry('postgres', () => pool.query('SELECT 1'));
await pool.query(await readFile(new URL('./schema.sql', import.meta.url), 'utf8'));
await pool.query("INSERT INTO blocklist (word) VALUES ('pirated'), ('torrent') ON CONFLICT DO NOTHING");

const { rows: [{ n }] } = await pool.query('SELECT count(*)::int AS n FROM query_counts');
if (n > 0) {
  console.log(`seed data already present (${n} rows)`);
  await pool.end();
  process.exit(0);
}

let seed = 42;
const rnd = () => (seed = (seed * 16807) % 2147483647) / 2147483647;
const cities = ['london', 'paris', 'tokyo', 'new york', 'bangalore', 'mumbai', 'delhi', 'berlin', 'sydney', 'toronto', 'dubai', 'singapore', 'chennai', 'hyderabad', 'pune', 'madrid', 'rome', 'lisbon', 'seoul', 'boston'];
const howTo = ['cook rice', 'cook pasta', 'tie a tie', 'change a tire', 'lose weight', 'make money online', 'learn python', 'draw a cat', 'meditate', 'boil eggs', 'screenshot on mac', 'take a screenshot', 'clean a mattress', 'cut hair', 'center a div', 'convert pdf to word', 'reset iphone', 'make pancakes', 'write a resume', 'start a business', 'invest in stocks', 'grow tomatoes', 'unclog a drain', 'say hello in japanese', 'calculate percentage', 'change password', 'delete instagram account', 'make coffee', 'play guitar', 'study for exams'];
const whatIs = ['love', 'ai', 'machine learning', 'bitcoin', 'my ip', 'the time', 'a recession', 'inflation', 'kubernetes', 'docker', 'an api', 'system design', 'a vector database', 'quantum computing', 'cholesterol', 'gdp', 'the metaverse', 'a black hole'];
const best = ['laptop 2026', 'phone 2026', 'running shoes', 'headphones', 'coffee maker', 'movies of all time', 'pizza near me', 'credit card', 'budget phone', 'gaming laptop', 'books to read', 'vpn', 'smartwatch', 'air fryer', 'protein powder'];
const words = ['python list comprehension', 'python dictionary', 'python tutorial', 'javascript array methods', 'javascript promise', 'java interview questions', 'react hooks', 'sql join', 'git rebase', 'linux commands', 'system design interview', 'amazon', 'youtube', 'facebook', 'gmail', 'google maps', 'netflix', 'instagram', 'twitter', 'whatsapp web', 'chatgpt', 'translate', 'calculator', 'weather', 'news', 'cricket score', 'football scores', 'stock market today', 'gold price', 'bitcoin price'];

const queries = [];
for (const t of howTo) queries.push(`how to ${t}`);
for (const t of whatIs) queries.push(`what is ${t}`);
for (const t of best) queries.push(`best ${t}`);
for (const c of cities) queries.push(`weather in ${c}`, `flights to ${c}`, `hotels in ${c}`, `things to do in ${c}`, `restaurants in ${c}`, `time in ${c}`);
queries.push(...words);
// Long tail: many rare queries, as in real traffic.
for (const t of [...howTo, ...whatIs]) for (const s of ['for beginners', 'step by step', 'in 5 minutes', 'at home', 'reddit', 'youtube', 'without tools']) queries.push(`${t} ${s}`);
for (const c of cities) for (const w of ['airport', 'population', 'map', 'news', 'metro', 'university', 'zip code', 'nightlife', 'in winter', 'visa']) queries.push(`${c} ${w}`);
const unique = [...new Set(queries)].sort(() => rnd() - 0.5);

const today = new Date(); today.setUTCHours(0, 0, 0, 0);
const rows = [];
unique.forEach((q, rank) => {
  const base = 4000 / (rank + 1) ** 0.9; // Zipf: a few very popular queries, a long tail
  for (let d = 0; d < 30; d++) {
    const count = Math.round((base / 30) * (0.5 + rnd()));
    if (count > 0) rows.push([q, new Date(today - d * 86_400_000), count]);
  }
});
// A fad from ~4 weeks ago (9,000 searches, then nothing) vs a steady favourite (7,500 searches,
// spread evenly). By all-time count the fad wins; with time decay the steady query wins.
for (let d = 24; d <= 29; d++) rows.push(['how to do the ice bucket challenge', new Date(today - d * 86_400_000), 1500]);
for (let d = 0; d < 30; d++) rows.push(['how to download youtube videos', new Date(today - d * 86_400_000), 250]);
// Popular, but must never be suggested.
for (let d = 0; d < 30; d++) rows.push(['how to download pirated movies', new Date(today - d * 86_400_000), 500]);

for (let i = 0; i < rows.length; i += 1000) {
  const chunk = rows.slice(i, i + 1000);
  const params = chunk.flat();
  const values = chunk.map((_, j) => `($${j * 3 + 1}, $${j * 3 + 2}, $${j * 3 + 3})`).join(',');
  await pool.query(`INSERT INTO query_counts (query, day, count) VALUES ${values} ON CONFLICT (query, day) DO UPDATE SET count = query_counts.count + EXCLUDED.count`, params);
}
console.log(`seeded ${unique.length + 2} queries, ${rows.length} daily rows`);
await pool.end();
