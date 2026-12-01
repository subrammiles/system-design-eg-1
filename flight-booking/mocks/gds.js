// Mock partner GDS (Amadeus/Sabre-like) supplying other airlines' fares. Switchable health:
//   POST /admin/mode {mode: "ok" | "slow" | "down"}
import express from 'express';

const app = express();
app.use(express.json());
let mode = 'ok';
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const stats = { requests: 0 };

app.get('/fares', async (req, res) => {
  stats.requests++;
  if (mode === 'down') return res.status(503).json({ error: 'GDS unavailable' });
  if (mode === 'slow') await sleep(5000);
  const { from, to, date } = req.query;
  res.json([7, 15, 19].map((hour, i) => ({
    flight_no: `PX${300 + i}`, airline: 'Partner Air', origin: from, destination: to,
    departs_at: `${date}T${String(hour).padStart(2, '0')}:15:00+05:30`, departs_local: `${date} ${String(hour).padStart(2, '0')}:15`, cabin: 'ECONOMY', price: 520000 + i * 41000, seats_left: 9,
  })));
});

app.post('/admin/mode', (req, res) => {
  mode = req.body?.mode ?? 'ok';
  res.json({ mode });
});
app.get('/admin/stats', (_req, res) => res.json({ mode, ...stats }));
app.get('/health', (_req, res) => res.json({ ok: true }));
app.listen(Number(process.env.PORT ?? 4101), () => console.log('[gds] listening'));
