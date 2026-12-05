const CATALOG_BASE   = '/api/catalog';
const CHAT_BASE      = '/api/chat';
const DASHBOARD_BASE = '/api/dashboard';

function buildQueryString(params = {}) {
  const qs = new URLSearchParams();
  Object.entries(params).forEach(([k, v]) => {
    if (v !== undefined && v !== null && v !== '') {
      qs.set(k, String(v));
    }
  });
  const str = qs.toString();
  return str ? `?${str}` : '';
}

async function fetchJSON(url) {
  const res = await fetch(url);
  if (!res.ok) {
    const text = await res.text();
    throw new Error(`${res.status}: ${text}`);
  }
  return res.json();
}

async function postJSON(url, body) {
  const res = await fetch(url, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  });
  if (!res.ok) {
    const text = await res.text();
    throw new Error(`${res.status}: ${text}`);
  }
  return res.json();
}

// ---- Catalog API ----
export const catalogAPI = {
  tables:       (layer) => fetchJSON(`${CATALOG_BASE}/tables${layer ? `?layer=${layer}` : ''}`),
  tableDetail:  (layer, table) => fetchJSON(`${CATALOG_BASE}/tables/${layer}/${table}`),
  tableSample:  (layer, table) => fetchJSON(`${CATALOG_BASE}/tables/${layer}/${table}/sample`),
  tableSnapshots: (layer, table) => fetchJSON(`${CATALOG_BASE}/tables/${layer}/${table}/snapshots`),
  tableHistory: (layer, table) => fetchJSON(`${CATALOG_BASE}/tables/${layer}/${table}/history`),
  tableProperties: (layer, table) => fetchJSON(`${CATALOG_BASE}/tables/${layer}/${table}/properties`),
  search:       (q) => fetchJSON(`${CATALOG_BASE}/search?q=${encodeURIComponent(q)}`),
  lineage:      () => fetchJSON(`${CATALOG_BASE}/lineage`),
  tableLineage: (table) => fetchJSON(`${CATALOG_BASE}/lineage/${table}`),
  stats:        () => fetchJSON(`${CATALOG_BASE}/stats`),
  invalidateCache: () => fetch(`${CATALOG_BASE}/cache/invalidate`, {
    method: 'POST',
    headers: { 'X-Requested-With': 'catalog-portal' },
  }).then(r => { if (!r.ok) throw new Error(`${r.status}`); return r.json(); }),
};

// ---- Chat API (existing fastapi service) ----
export const chatAPI = {
  send:        (message, conversation_id = 'default') =>
    postJSON(`${CHAT_BASE}/chat`, { message, conversation_id }),
  history:     (conversation_id = 'default') =>
    fetchJSON(`${CHAT_BASE}/chat/history?conversation_id=${conversation_id}`),
  reset:       (conversation_id = 'default') =>
    postJSON(`${CHAT_BASE}/chat/reset`, { conversation_id }),
  suggestions: () =>
    fetchJSON(`${CHAT_BASE}/chat/suggestions`),
  executeSql:  (sql, limit = 100) =>
    postJSON(`${CHAT_BASE}/sql/execute`, { sql, limit }),
};

// ---- Gold Layer Analytics Dashboard API ----
export const dashboardAPI = {
  filters:     () => fetchJSON(`${DASHBOARD_BASE}/filters`),
  olist:       (params) => fetchJSON(`${DASHBOARD_BASE}/olist${buildQueryString(params)}`),
  clickstream: (params) => fetchJSON(`${DASHBOARD_BASE}/clickstream${buildQueryString(params)}`),
};
