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

async function fetchJSON(url, { signal } = {}) {
  const res = await fetch(url, { signal });
  if (!res.ok) {
    const text = await res.text();
    throw new Error(`${res.status}: ${text}`);
  }
  return res.json();
}

async function postJSON(url, body, { signal } = {}) {
  const res = await fetch(url, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
    signal,
  });
  if (!res.ok) {
    const text = await res.text();
    throw new Error(`${res.status}: ${text}`);
  }
  return res.json();
}

// ---- Catalog API ----
export const catalogAPI = {
  tables:       (layer, opts) => fetchJSON(`${CATALOG_BASE}/tables${layer ? `?layer=${encodeURIComponent(layer)}` : ''}`, opts),
  tableDetail:  (layer, table, opts) => fetchJSON(`${CATALOG_BASE}/tables/${encodeURIComponent(layer)}/${encodeURIComponent(table)}`, opts),
  tableSample:  (layer, table, opts) => fetchJSON(`${CATALOG_BASE}/tables/${encodeURIComponent(layer)}/${encodeURIComponent(table)}/sample`, opts),
  tableSnapshots: (layer, table, opts) => fetchJSON(`${CATALOG_BASE}/tables/${encodeURIComponent(layer)}/${encodeURIComponent(table)}/snapshots`, opts),
  tableHistory: (layer, table, opts) => fetchJSON(`${CATALOG_BASE}/tables/${encodeURIComponent(layer)}/${encodeURIComponent(table)}/history`, opts),
  tableProperties: (layer, table, opts) => fetchJSON(`${CATALOG_BASE}/tables/${encodeURIComponent(layer)}/${encodeURIComponent(table)}/properties`, opts),
  search:       (q, opts) => fetchJSON(`${CATALOG_BASE}/search?q=${encodeURIComponent(q)}`, opts),
  lineage:      (opts) => fetchJSON(`${CATALOG_BASE}/lineage`, opts),
  tableLineage: (table, opts) => fetchJSON(`${CATALOG_BASE}/lineage/${encodeURIComponent(table)}`, opts),
  stats:        (opts) => fetchJSON(`${CATALOG_BASE}/stats`, opts),
  invalidateCache: (opts = {}) => fetch(`${CATALOG_BASE}/cache/invalidate`, {
    method: 'POST',
    headers: { 'X-Requested-With': 'catalog-portal' },
    signal: opts.signal,
  }).then(r => { if (!r.ok) throw new Error(`${r.status}`); return r.json(); }),
};

// ---- Chat API (existing fastapi service) ----
export const chatAPI = {
  send:        (message, conversation_id = 'default', opts) =>
    postJSON(`${CHAT_BASE}/chat`, { message, conversation_id }, opts),
  history:     (conversation_id = 'default', opts) =>
    fetchJSON(`${CHAT_BASE}/chat/history?conversation_id=${encodeURIComponent(conversation_id)}`, opts),
  reset:       (conversation_id = 'default', opts) =>
    postJSON(`${CHAT_BASE}/chat/reset`, { conversation_id }, opts),
  suggestions: (opts) =>
    fetchJSON(`${CHAT_BASE}/chat/suggestions`, opts),
  executeSql:  (sql, limit = 100, opts) =>
    postJSON(`${CHAT_BASE}/sql/execute`, { sql, limit }, opts),
};

// ---- Gold Layer Analytics Dashboard API ----
export const dashboardAPI = {
  filters:     (opts) => fetchJSON(`${DASHBOARD_BASE}/filters`, opts),
  olist:       (params, opts) => fetchJSON(`${DASHBOARD_BASE}/olist${buildQueryString(params)}`, opts),
  clickstream: (params, opts) => fetchJSON(`${DASHBOARD_BASE}/clickstream${buildQueryString(params)}`, opts),
};
