// Generates docs/architecture.drawio - the architecture as this code actually runs it.
//   node scripts/diagram.js        (open the output in draw.io / diagrams.net)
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

// [id, label, x, y, w, h, style]
const nodes = [
  ['consumer', '<b>Consumer app</b><br>search · menu · cart · order<br>live tracking · review', 40, 60, 190, 80, C.client],
  ['tablet', '<b>Restaurant tablet</b><br>menu &amp; stock · accept/reject<br>preparing · ready', 40, 200, 190, 80, C.client],
  ['courier', '<b>Courier app</b><br>GPS ping / 2-3 s · offers<br>pickup · deliver', 40, 340, 190, 80, C.client],

  ['edge', '<b>Edge (nginx)</b><br>WAF 403 · rate limit 429<br>LB · X-Request-Id<br><b>CDN</b>: menu cache + cache lock', 300, 170, 210, 120, C.edge],

  ['api', '<b>API</b> ×2<br>catalog commands · discovery<br>menu (request collapsing)<br>cart/pricing/coupons · orders<br>restaurant &amp; courier actions', 590, 150, 230, 130, C.svc],
  ['ws', '<b>WS gateways</b> ×2<br>= Location Ingestor<br>push to users (gw:{id})', 590, 340, 230, 90, C.svc],

  ['pg', '<b>PostgreSQL</b> (write side, ACID)<br>restaurants · menu_items (stock)<br>orders · history · coupons<br>deliveries · offers · dispatch_queue<br>payments · rewards · outbox', 590, 520, 260, 130, C.store],
  ['redis', '<b>Redis</b><br>menu:{id} · discovery cache<br>courier:{id} · H3 cell sets · GEO<br>surge · scarce:{market} · track:{order}', 920, 20, 270, 100, C.hot],
  ['es', '<b>Elasticsearch</b> (read side)<br>fuzzy + trigram · geo filter<br>external versioning', 920, 140, 270, 80, C.hot],
  ['kafka', '<b>Kafka</b><br>order-events [order] · dispatch-events [H3 zone]<br>courier-locations [courier] · catalog-changes [restaurant]', 920, 300, 300, 90, C.stream],
  ['ch', '<b>ClickHouse</b><br>courier_pings (raw + snapped, 90 d)', 920, 580, 240, 70, C.store],

  ['indexer', '<b>Indexer</b> (CDC)<br>PG → ES + menu cache<br>catalog:version bump', 1300, 20, 220, 80, C.worker],
  ['saga', '<b>Order saga + payments</b><br>charge · refund · reconcile<br>release stock/coupon · points', 1300, 120, 220, 90, C.worker],
  ['notif', '<b>Notifications</b><br>WS if connected, else push', 1300, 230, 220, 60, C.worker],
  ['dispatch', '<b>Dispatch</b> ×2<br>planner: JIT queue + batching<br>matcher: H3 rings · score<br>3 offers · first accept wins', 1300, 310, 220, 110, C.worker],
  ['sink', '<b>Location sink</b><br>glitch filter · snap-to-road<br>Redis (real-time) · ClickHouse', 1300, 440, 220, 80, C.worker],
  ['jobs', '<b>Jobs</b><br>outbox relay (LISTEN/NOTIFY)<br>accept timeout · surge · stale', 1300, 540, 220, 80, C.worker],
  ['pgw', '<b>Payment gateway</b> (mock)', 1600, 140, 180, 50, C.ext],

  ['legend', '<b>Order flow</b><br>1 search (ES) → menu (CDN/Redis) → POST /orders: stock + coupon reserved, outbox<br>2 saga: charge → PAID → tablet rings → ACCEPTED (ready_at)<br>3 dispatch_queue until ready_at − lead → batch → offers → first accept<br>4 GPS → Kafka → sink → track:{order} with ETA → pickup/deliver (geofenced)<br>cancel/reject: saga refunds, stops kitchen, releases stock/coupon, rolls back points', 40, 700, 620, 130, C.note],
];

// [from, to, label, dashed?]
const edges = [
  ['consumer', 'edge', 'HTTPS / WSS'], ['tablet', 'edge', 'HTTPS / WSS'], ['courier', 'edge', 'WSS pings'],
  ['edge', 'api', '/api'], ['edge', 'ws', '/ws'],
  ['api', 'pg', 'tx + outbox'], ['api', 'redis', 'cache · geo · surge'], ['api', 'es', 'search'],
  ['ws', 'kafka', 'pings (batched) · offer replies'],
  ['jobs', 'kafka', 'outbox → topics'],
  ['kafka', 'indexer', 'catalog-changes'], ['indexer', 'es', 'versioned docs', true], ['indexer', 'redis', 'menu write-through', true],
  ['kafka', 'saga', 'order-events'], ['saga', 'pgw', 'charge / refund'],
  ['kafka', 'notif', 'order-events'],
  ['kafka', 'dispatch', 'dispatch-events'], ['dispatch', 'pg', 'first accept wins', true],
  ['kafka', 'sink', 'courier-locations'], ['sink', 'ch', 'batched', true], ['sink', 'redis', 'courier state', true],
];

const esc = (s) => s.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
const cells = [
  '<mxCell id="title" value="&lt;b&gt;Food delivery (DoorDash-style) — architecture as implemented (city = blr; each city is a shard)&lt;/b&gt;" style="text;html=1;fontSize=20;align=left;" vertex="1" parent="1"><mxGeometry x="40" y="-20" width="1200" height="40" as="geometry"/></mxCell>',
  ...nodes.map(([id, label, x, y, w, h, style]) =>
    `<mxCell id="${id}" value="${esc(label)}" style="rounded=1;whiteSpace=wrap;html=1;arcSize=8;fontSize=12;${style}" vertex="1" parent="1"><mxGeometry x="${x}" y="${y}" width="${w}" height="${h}" as="geometry"/></mxCell>`),
  ...edges.map(([from, to, label, dashed], i) =>
    `<mxCell id="e${i}" value="${esc(label)}" style="edgeStyle=orthogonalEdgeStyle;rounded=1;html=1;fontSize=10;endArrow=block;labelBackgroundColor=#ffffff;${dashed ? 'dashed=1;' : ''}" edge="1" parent="1" source="${from}" target="${to}"><mxGeometry relative="1" as="geometry"/></mxCell>`),
];
const xml = `<mxfile host="generated" agent="doordash/scripts/diagram.js">
  <diagram name="Architecture" id="doordash-architecture">
    <mxGraphModel dx="1600" dy="900" grid="1" gridSize="10" guides="1" tooltips="1" connect="1" arrows="1" fold="1" page="1" pageScale="1" pageWidth="1900" pageHeight="900" math="0" shadow="0">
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
