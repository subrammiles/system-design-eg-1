// Generates docs/architecture.drawio - the improved diagram, matching what this code actually runs.
//   node scripts/diagram.js
// Kept as code so the picture changes together with the architecture (open the output in draw.io).
import { writeFileSync } from 'node:fs';

const C = {
  client: 'fillColor=#dae8fc;strokeColor=#6c8ebf;',
  edge: 'fillColor=#f8cecc;strokeColor=#b85450;',
  svc: 'fillColor=#d5e8d4;strokeColor=#82b366;',
  worker: 'fillColor=#fff2cc;strokeColor=#d6b656;',
  hot: 'fillColor=#ffe6cc;strokeColor=#d79b00;',
  stream: 'fillColor=#e1d5e7;strokeColor=#9673a6;',
  store: 'fillColor=#f5f5f5;strokeColor=#666666;',
  ext: 'fillColor=#ffffff;strokeColor=#999999;dashed=1;',
  note: 'fillColor=#fffbe6;strokeColor=#d6b656;align=left;spacingLeft=8;',
};

// [id, label, x, y, w, h, style, shape?]
const nodes = [
  ['rider', '<b>Rider app</b><br>estimate · request · track<br>nearby cars · rate · pay', 40, 120, 190, 80, C.client],
  ['driver', '<b>Driver app</b> ×N<br>GPS ping / 2-3 s · offers<br>keeps encrypted trip digest', 40, 300, 190, 80, C.client],

  ['waf', '<b>Edge (nginx)</b><br>WAF: bad UA / SQLi / XSS → 403<br>rate limit → 429<br>X-Request-Id = trace id', 300, 190, 210, 110, C.edge],

  ['ws', '<b>WebSocket handlers</b> ×2<br>(least-conn LB)<br>glitch filter · trip distance<br>ws:user:{id} → gateway', 590, 80, 220, 110, C.svc],
  ['api', '<b>API</b><br>users · estimate (signed quote)<br>rides · state machine · ratings<br>schedule · settle · recover', 590, 300, 220, 110, C.svc],

  ['redis', '<b>Redis</b> — hot path<br>geo:{region} (GEO) · driver:{id}<br>pub/sub: gw:{gw} · track:{ride} · cell:{gh6}<br>surge:{region} · trace:{id} · idempotency', 900, 40, 280, 110, C.hot],
  ['kafka', '<b>Kafka</b><br>driver-locations (key driver)<br>dispatch-events (key pickup cell gh5)<br>trip-events (key ride)', 900, 250, 280, 100, C.stream],
  ['pg', '<b>PostgreSQL</b> — live trip DB<br>users · drivers · rides (partial unique:<br>1 active ride/driver, 1 open/rider)<br>offers · payments · ratings · outbox · road graph', 590, 500, 280, 110, C.store],

  ['dispatch', '<b>Dispatch (DISCO)</b> ×2<br>consumer group = cell ownership<br>1→3→5 km · A* ETA · score<br>batch of 3 · first accept wins', 1270, 40, 240, 110, C.worker],
  ['payments', '<b>Payments</b><br>saga: charge(idempotency key)<br>fail → outstanding balance<br>unknown → reconcile', 1270, 190, 240, 100, C.worker],
  ['analytics', '<b>Analytics</b> (stream)<br>surge = demand/supply per gh6<br>Gaussian smoothing · scarcity<br>fraud: same pair 3×/24 h', 1270, 320, 240, 100, C.worker],
  ['jobs', '<b>Jobs</b><br>outbox relay (leader lock)<br>GPS history · trip archiver<br>scheduler · stale drivers', 1270, 450, 240, 100, C.worker],

  ['cass', '<b>Cassandra</b> — cold path<br>location_history (TTL 90 d)<br>trip_points · trips_by_rider<br>trips_by_driver', 1000, 560, 230, 100, C.store],
  ['pgw', '<b>Payment gateway</b><br>(mock: visa / declined / slow / error)', 1580, 200, 200, 70, C.ext],

  ['legend', '<b>Ride flow</b><br>1 rider → API: estimate → signed quote<br>2 API: ride DISPATCHING + outbox → dispatch-events[cell]<br>3 dispatcher: GEOSEARCH → ETA → offers via gw:{gw}<br>4 driver accepts → same partition → conditional update wins<br>5 pings → track:{ride} → rider; distance for billing<br>6 complete → trip-events → payment → receipt<br>7 archiver → Cassandra · digest → DC failover', 40, 470, 470, 160, C.note],
];

// [from, to, label, dashed?]
const edges = [
  ['rider', 'waf', 'HTTPS + WSS'],
  ['driver', 'waf', 'WSS pings / HTTPS'],
  ['waf', 'ws', '/ws'],
  ['waf', 'api', '/api'],
  ['ws', 'redis', 'GEOADD · publish'],
  ['ws', 'kafka', 'locations (batched) · offer responses'],
  ['api', 'pg', 'tx + outbox'],
  ['api', 'redis', 'surge · nearby · idem'],
  ['jobs', 'kafka', 'outbox → topics'],
  ['kafka', 'dispatch', 'dispatch-events'],
  ['dispatch', 'redis', 'GEOSEARCH · push offers', true],
  ['dispatch', 'pg', 'first accept wins (conditional UPDATE)', true],
  ['kafka', 'payments', 'trip-events'],
  ['payments', 'pgw', 'charge / lookup'],
  ['kafka', 'analytics', 'all streams'],
  ['analytics', 'redis', 'surge map', true],
  ['jobs', 'cass', 'history · archive'],
  ['payments', 'pg', 'payments · balance', true],
];

const esc = (s) => s.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
const cells = [
  '<mxCell id="title" value="&lt;b&gt;Uber-style ride hailing — architecture as implemented (region = blr; each region is a full copy)&lt;/b&gt;" style="text;html=1;fontSize=20;align=left;" vertex="1" parent="1"><mxGeometry x="40" y="-20" width="1200" height="40" as="geometry"/></mxCell>',
  ...nodes.map(([id, label, x, y, w, h, style]) =>
    `<mxCell id="${id}" value="${esc(label)}" style="rounded=1;whiteSpace=wrap;html=1;arcSize=8;fontSize=12;${style}" vertex="1" parent="1"><mxGeometry x="${x}" y="${y}" width="${w}" height="${h}" as="geometry"/></mxCell>`),
  ...edges.map(([from, to, label, dashed], i) =>
    `<mxCell id="e${i}" value="${esc(label)}" style="edgeStyle=orthogonalEdgeStyle;rounded=1;html=1;fontSize=10;endArrow=block;labelBackgroundColor=#ffffff;${dashed ? 'dashed=1;' : ''}" edge="1" parent="1" source="${from}" target="${to}"><mxGeometry relative="1" as="geometry"/></mxCell>`),
];
const xml = `<mxfile host="generated" agent="uber/scripts/diagram.js">
  <diagram name="Architecture" id="uber-architecture">
    <mxGraphModel dx="1600" dy="900" grid="1" gridSize="10" guides="1" tooltips="1" connect="1" arrows="1" fold="1" page="1" pageScale="1" pageWidth="1850" pageHeight="760" math="0" shadow="0">
      <root>
        <mxCell id="0"/>
        <mxCell id="1" parent="0"/>
        ${cells.join('\n        ')}
      </root>
    </mxGraphModel>
  </diagram>
</mxfile>
`;
const out = new URL('../docs/architecture.drawio', import.meta.url);
writeFileSync(out, xml);
console.log(`wrote ${out.pathname} (${nodes.length} boxes, ${edges.length} arrows)`);
