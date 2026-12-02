// Catalog read side (CQRS): projections of the PostgreSQL write side.
//
//   Elasticsearch  restaurants-{city}: one document per restaurant with its menu items embedded.
//                  Fuzzy ("buger" -> burger) and trigram ("pizza" ~ "pizzeria") matching, geo filter.
//                  Written with EXTERNAL versioning = restaurants.version, so a late/replayed CDC event
//                  can never overwrite a newer document.
//   Redis          menu:{id} - the rendered menu JSON (sub-ms reads), written through by the indexer.
import { config } from './config.js';
import { es } from './clients.js';

export const INDEX = `restaurants-${config.city}`;

export const INDEX_DEFINITION = {
  settings: {
    number_of_shards: 1, number_of_replicas: 0,
    refresh_interval: '1s',  // new menu items searchable within ~1 s (freshness vs. indexing cost)
    analysis: {
      tokenizer: { trigram: { type: 'ngram', min_gram: 3, max_gram: 3, token_chars: ['letter', 'digit'] } },
      analyzer: { trigram: { type: 'custom', tokenizer: 'trigram', filter: ['lowercase'] } },
    },
  },
  mappings: {
    properties: {
      restaurant_id: { type: 'keyword' },
      name: { type: 'text', fields: { trigram: { type: 'text', analyzer: 'trigram' }, raw: { type: 'keyword' } } },
      cuisine: { type: 'text', fields: { raw: { type: 'keyword' } } },
      description: { type: 'text' },
      location: { type: 'geo_point' },
      is_open: { type: 'boolean' },
      pure_veg: { type: 'boolean' },
      rating: { type: 'float' },
      rating_count: { type: 'integer' },
      avg_prep_min: { type: 'integer' },
      min_price: { type: 'long' },
      items: {
        properties: {
          item_id: { type: 'keyword' },
          name: { type: 'text', fields: { trigram: { type: 'text', analyzer: 'trigram' } } },
          description: { type: 'text' },
          category: { type: 'keyword' },
          price: { type: 'long' },
          is_veg: { type: 'boolean' },
          available: { type: 'boolean' },
        },
      },
    },
  },
};

/** Read one restaurant + menu from the source of truth. */
export async function loadRestaurant(db, id) {
  const r = (await db.query('SELECT * FROM restaurants WHERE restaurant_id = $1', [id])).rows[0];
  if (!r) return null;
  const items = (await db.query('SELECT * FROM menu_items WHERE restaurant_id = $1 ORDER BY category, name', [id])).rows;
  return { r, items };
}

export function toDocument({ r, items }) {
  const avail = items.filter((i) => i.available && i.stock !== 0);
  return {
    restaurant_id: r.restaurant_id, name: r.name, cuisine: r.cuisine, description: r.description,
    location: { lat: r.lat, lon: r.lon }, is_open: r.is_open, pure_veg: r.pure_veg,
    rating: Number(r.rating_avg), rating_count: r.rating_count, avg_prep_min: r.avg_prep_min,
    min_price: avail.length ? Math.min(...avail.map((i) => i.price)) : null,
    items: items.map((i) => ({ item_id: i.item_id, name: i.name, description: i.description, category: i.category, price: i.price, is_veg: i.is_veg, available: i.available && i.stock !== 0 })),
  };
}

export function toMenu({ r, items }) {
  const categories = new Map();
  for (const i of items) {
    if (!categories.has(i.category)) categories.set(i.category, []);
    categories.get(i.category).push({ item_id: i.item_id, name: i.name, description: i.description, price: i.price, is_veg: i.is_veg,
      available: i.available && i.stock !== 0, stock_left: i.stock });
  }
  return {
    restaurant: { restaurant_id: r.restaurant_id, name: r.name, cuisine: r.cuisine, rating: Number(r.rating_avg), is_open: r.is_open,
      avg_prep_min: r.avg_prep_min, lat: r.lat, lon: r.lon, pure_veg: r.pure_veg },
    categories: [...categories].map(([name, list]) => ({ name, items: list })),
    version: Number(r.version),
  };
}

/** Index with external versioning: returns false if ES already has the same or a newer version. */
export async function indexDocument(doc, version) {
  try {
    await es('PUT', `/${INDEX}/_doc/${encodeURIComponent(doc.restaurant_id)}?version=${version}&version_type=external_gte`, doc);
    return true;
  } catch (err) {
    if (err.status === 409) return false;
    throw err;
  }
}

/**
 * Discovery query: geo filter + open + filters, text relevance (fuzzy + trigram), fetched wide (size)
 * and re-ranked by the caller for "nearest" / "fastest" / "rating".
 */
export function searchBody({ lat, lon, q, cuisine, veg, radiusM, size = 60 }) {
  const filter = [
    { term: { is_open: true } },
    { geo_distance: { distance: `${radiusM}m`, location: { lat, lon } } },
  ];
  if (veg) filter.push({ term: { pure_veg: true } });
  if (cuisine) filter.push({ match: { cuisine: { query: cuisine, fuzziness: 'AUTO' } } });
  const must = q ? [{
    bool: {
      should: [
        { multi_match: { query: q, fields: ['name^3', 'cuisine^2', 'items.name^2', 'items.description', 'description'], fuzziness: 'AUTO', prefix_length: 1 } },
        { match: { 'name.trigram': { query: q, minimum_should_match: '60%', boost: 1.5 } } },
        { match: { 'items.name.trigram': { query: q, minimum_should_match: '60%' } } },
      ],
      minimum_should_match: 1,
    },
  }] : [];
  return {
    size, query: { bool: { filter, must } },
    sort: q ? ['_score', { _geo_distance: { location: { lat, lon }, order: 'asc', unit: 'm' } }]
      : [{ _geo_distance: { location: { lat, lon }, order: 'asc', unit: 'm' } }],
    _source: { excludes: ['items.description'] },
  };
}
