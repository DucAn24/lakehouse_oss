const AUTH_BASE      = '/api/auth';
const CATALOG_BASE   = '/api/catalog';
const CHAT_BASE      = '/api/chat';
const DASHBOARD_BASE = '/api/dashboard';

export const AUTH_TOKEN_KEY = 'lakehouse.authToken';

export function getAuthToken() {
  try {
    return localStorage.getItem(AUTH_TOKEN_KEY) || '';
  } catch {
    return '';
  }
}

export function setAuthToken(token) {
  try {
    if (token) {
      localStorage.setItem(AUTH_TOKEN_KEY, token);
    } else {
      localStorage.removeItem(AUTH_TOKEN_KEY);
    }
  } catch {
    // Ignore storage quota errors
  }
}

export function clearAuthToken() {
  setAuthToken('');
}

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

async function requestJSON(url, { method = 'GET', body, headers = {}, signal, skipAuthEvent = false } = {}) {
  const reqHeaders = { ...headers };
  const token = getAuthToken();
  if (token) {
    reqHeaders.Authorization = `Bearer ${token}`;
  }
  let payload;
  if (body !== undefined) {
    reqHeaders['Content-Type'] = 'application/json';
    payload = JSON.stringify(body);
  }

  const res = await fetch(url, {
    method,
    headers: reqHeaders,
    body: payload,
    signal,
  });

  if (!res.ok) {
    const text = await res.text();
    let detail = text;
    try {
      const parsed = JSON.parse(text);
      if (parsed && typeof parsed.detail === 'string') {
        detail = parsed.detail;
      } else if (parsed && Array.isArray(parsed.detail) && parsed.detail[0]?.msg) {
        detail = parsed.detail[0].msg;
      }
    } catch {
      // keep raw text
    }

    if (res.status === 401 && !skipAuthEvent && typeof window !== 'undefined') {
      window.dispatchEvent(new CustomEvent('lakehouse:unauthorized'));
    }

    const err = new Error(detail || `HTTP ${res.status}`);
    err.status = res.status;
    throw err;
  }

  return res.json();
}

function fetchJSON(url, opts = {}) {
  return requestJSON(url, { ...opts, method: 'GET' });
}

function postJSON(url, body, opts = {}) {
  return requestJSON(url, { ...opts, method: 'POST', body });
}

// ---- Auth & User Management API ----
export const authAPI = {
  status:         (opts) => requestJSON(`${AUTH_BASE}/status`, { ...opts, skipAuthEvent: true }),
  login:          (username, password, opts) =>
    requestJSON(`${AUTH_BASE}/login`, {
      ...opts,
      method: 'POST',
      body: { username, password },
      skipAuthEvent: true,
    }),
  me:             (opts) => requestJSON(`${AUTH_BASE}/me`, { ...opts, skipAuthEvent: true }),
  changePassword: (current_password, new_password, opts) =>
    requestJSON(`${AUTH_BASE}/change-password`, {
      ...opts,
      method: 'POST',
      body: { current_password, new_password },
      skipAuthEvent: true,
    }),
  listUsers:      (opts) => requestJSON(`${AUTH_BASE}/users`, opts),
  createUser:     (data, opts) => requestJSON(`${AUTH_BASE}/users`, { ...opts, method: 'POST', body: data }),
  updateUser:     (id, data, opts) =>
    requestJSON(`${AUTH_BASE}/users/${encodeURIComponent(id)}`, { ...opts, method: 'PATCH', body: data }),
  deleteUser:     (id, opts) =>
    requestJSON(`${AUTH_BASE}/users/${encodeURIComponent(id)}`, { ...opts, method: 'DELETE' }),
};

// ---- Catalog API ----
export const catalogAPI = {
  tables:          (layer, opts) => fetchJSON(`${CATALOG_BASE}/tables${layer ? `?layer=${encodeURIComponent(layer)}` : ''}`, opts),
  tableDetail:     (layer, table, opts) => fetchJSON(`${CATALOG_BASE}/tables/${encodeURIComponent(layer)}/${encodeURIComponent(table)}`, opts),
  tableSample:     (layer, table, opts) => fetchJSON(`${CATALOG_BASE}/tables/${encodeURIComponent(layer)}/${encodeURIComponent(table)}/sample`, opts),
  tableSnapshots:  (layer, table, opts) => fetchJSON(`${CATALOG_BASE}/tables/${encodeURIComponent(layer)}/${encodeURIComponent(table)}/snapshots`, opts),
  tableHistory:    (layer, table, opts) => fetchJSON(`${CATALOG_BASE}/tables/${encodeURIComponent(layer)}/${encodeURIComponent(table)}/history`, opts),
  tableProperties: (layer, table, opts) => fetchJSON(`${CATALOG_BASE}/tables/${encodeURIComponent(layer)}/${encodeURIComponent(table)}/properties`, opts),
  search:          (q, opts) => fetchJSON(`${CATALOG_BASE}/search?q=${encodeURIComponent(q)}`, opts),
  lineage:         (opts) => fetchJSON(`${CATALOG_BASE}/lineage`, opts),
  tableLineage:    (table, opts) => fetchJSON(`${CATALOG_BASE}/lineage/${encodeURIComponent(table)}`, opts),
  stats:           (opts) => fetchJSON(`${CATALOG_BASE}/stats`, opts),
  invalidateCache: (opts = {}) =>
    requestJSON(`${CATALOG_BASE}/cache/invalidate`, {
      ...opts,
      method: 'POST',
      headers: { 'X-Requested-With': 'catalog-portal' },
    }),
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
