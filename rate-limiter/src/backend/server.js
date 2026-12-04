// The protected service. It counts what reaches it, so the demo can prove that rejected
// requests never cost the backend anything.
import express from 'express';

const app = express();
const hits = new Map();

app.get('/stats', (_req, res) => res.json(Object.fromEntries(hits)));
app.delete('/stats', (_req, res) => { hits.clear(); res.json({ ok: true }); });

app.all('/api/*', (req, res) => {
  const path = req.path;
  hits.set(path, (hits.get(path) ?? 0) + 1);
  res.json({ ok: true, path, method: req.method, at: new Date().toISOString() });
});

app.listen(Number(process.env.BACKEND_PORT ?? 4000), () => console.log('[backend] listening on :4000'));
