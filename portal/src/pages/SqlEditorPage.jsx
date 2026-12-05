import { useState, useRef, useEffect } from 'react'
import { useSearchParams } from 'react-router-dom'
import { chatAPI } from '../api'
import QueryResultBlock from '../components/QueryResultBlock'

const HISTORY_STORAGE_KEY = 'lakehouse.sqlHistory'
const LIMIT_OPTIONS = [50, 100, 250, 500, 1000]

function loadSavedHistory() {
  try {
    const raw = localStorage.getItem(HISTORY_STORAGE_KEY)
    const parsed = raw ? JSON.parse(raw) : []
    return Array.isArray(parsed) ? parsed : []
  } catch {
    return []
  }
}

const EXAMPLE_QUERIES = [
  { label: 'Top 10 customers by order count', sql: "SELECT c.customer_unique_id, c.customer_state, count(DISTINCT f.order_id) AS order_count\nFROM lakehouse.gold.fact_orders f\nJOIN lakehouse.gold.dim_customer c ON f.customer_sk = c.customer_sk\nWHERE c.customer_sk <> -1\nGROUP BY c.customer_unique_id, c.customer_state\nORDER BY order_count DESC\nLIMIT 10" },
  { label: 'Revenue by product category', sql: "SELECT p.product_category_name_english AS category, round(sum(f.unit_price), 2) AS revenue\nFROM lakehouse.gold.fact_orders f\nJOIN lakehouse.gold.dim_product p ON f.product_sk = p.product_sk\nWHERE p.product_sk <> -1\nGROUP BY p.product_category_name_english\nORDER BY revenue DESC\nLIMIT 15" },
  { label: 'Sessions by device type', sql: "SELECT d.device, count(*) AS sessions\nFROM lakehouse.gold.fact_sessions s\nJOIN lakehouse.gold.dim_device d ON s.device_sk = d.device_sk\nWHERE d.device_sk <> -1\nGROUP BY d.device\nORDER BY sessions DESC" },
  { label: 'Clickstream conversion funnel', sql: "SELECT event_type, count(DISTINCT session_sk) AS unique_sessions, count(*) AS total_events\nFROM lakehouse.gold.fact_clickstream_events\nGROUP BY event_type\nORDER BY total_events DESC" },
]

export default function SqlEditorPage() {
  const [searchParams] = useSearchParams()
  const initialSql = searchParams.get('sql') || ''
  const [sql, setSql] = useState(initialSql)
  const [limit, setLimit] = useState(100)
  const [result, setResult] = useState(null)
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState(null)
  const [history, setHistory] = useState(loadSavedHistory)
  const textareaRef = useRef(null)

  useEffect(() => {
    const paramSql = searchParams.get('sql')
    if (paramSql) setSql(paramSql)
  }, [searchParams])

  useEffect(() => {
    try {
      localStorage.setItem(HISTORY_STORAGE_KEY, JSON.stringify(history))
    } catch {
      // Ignore storage quota errors
    }
  }, [history])

  // Auto-resize textarea
  useEffect(() => {
    if (textareaRef.current) {
      textareaRef.current.style.height = 'auto'
      textareaRef.current.style.height = Math.min(textareaRef.current.scrollHeight, 300) + 'px'
    }
  }, [sql])

  const executeQuery = async () => {
    const trimmed = sql.trim()
    if (!trimmed || loading) return

    setLoading(true)
    setError(null)
    setResult(null)

    try {
      const res = await chatAPI.executeSql(trimmed, limit)
      const queryResult = {
        sql: res.query_executed || trimmed,
        columns: res.columns || [],
        rows: res.data || [],
        row_count: res.count ?? (res.data || []).length,
        execution_ms: res.execution_time_ms,
        chart: null,
      }
      setResult(queryResult)
      setHistory(prev => [{ sql: trimmed, timestamp: new Date().toISOString(), rowCount: queryResult.row_count }, ...prev.slice(0, 19)])
    } catch (err) {
      setError(err.message || 'Query failed')
    } finally {
      setLoading(false)
    }
  }

  const handleKeyDown = (e) => {
    if ((e.ctrlKey || e.metaKey) && e.key === 'Enter') {
      e.preventDefault()
      executeQuery()
    }
  }

  const loadExample = (example) => {
    setSql(example.sql)
  }

  const loadFromHistory = (entry) => {
    setSql(entry.sql)
  }

  return (
    <div className="sql-editor-container">
      <div className="page-header">
        <h1><span className="gradient-text">SQL Editor</span></h1>
        <p>Execute queries directly against the Trino lakehouse</p>
      </div>

      <div className="sql-editor-layout">
        {/* Editor panel */}
        <div className="sql-editor-main">
          <div className="detail-card glass-card">
            <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: 12 }}>
              <h3 style={{ margin: 0 }}>Query</h3>
              <div style={{ display: 'flex', gap: 8, alignItems: 'center' }}>
                <label style={{ fontSize: '0.75rem', color: 'var(--text-muted)', display: 'flex', alignItems: 'center', gap: 4 }}>
                  Limit
                  <select
                    value={limit}
                    onChange={e => setLimit(Number(e.target.value))}
                    style={{
                      background: 'var(--bg-deep)',
                      color: 'var(--text-primary)',
                      border: '1px solid var(--border-subtle)',
                      borderRadius: 6,
                      padding: '4px 6px',
                      fontSize: '0.75rem',
                    }}
                  >
                    {LIMIT_OPTIONS.map(n => (
                      <option key={n} value={n}>{n}</option>
                    ))}
                  </select>
                </label>
                <span style={{ fontSize: '0.75rem', color: 'var(--text-muted)' }}>Ctrl+Enter to run</span>
                <button
                  className="btn"
                  onClick={executeQuery}
                  disabled={!sql.trim() || loading}
                >
                  {loading ? '⏳ Running…' : '▶ Run Query'}
                </button>
              </div>
            </div>
            <textarea
              ref={textareaRef}
              className="sql-editor-textarea"
              value={sql}
              onChange={e => setSql(e.target.value)}
              onKeyDown={handleKeyDown}
              placeholder="SELECT * FROM lakehouse.gold.dim_customer LIMIT 10"
              rows={6}
              spellCheck={false}
            />
          </div>

          {/* Error */}
          {error && (
            <div className="detail-card glass-card" style={{ marginTop: 16, borderLeft: '3px solid var(--accent-red)' }}>
              <h3 style={{ color: 'var(--accent-red)', margin: '0 0 8px' }}>Error</h3>
              <pre style={{ margin: 0, whiteSpace: 'pre-wrap', fontFamily: 'var(--font-mono)', fontSize: '0.82rem', color: 'var(--text-secondary)' }}>{error}</pre>
            </div>
          )}

          {/* Result */}
          {result && (
            <div style={{ marginTop: 16 }}>
              <QueryResultBlock result={result} />
            </div>
          )}
        </div>

        {/* Sidebar: examples + history */}
        <div className="sql-editor-sidebar">
          <div className="detail-card glass-card">
            <h3>Examples</h3>
            <div style={{ display: 'flex', flexDirection: 'column', gap: 6 }}>
              {EXAMPLE_QUERIES.map((ex, i) => (
                <button
                  key={i}
                  className="suggestion-chip"
                  style={{ textAlign: 'left', fontSize: '0.8rem' }}
                  onClick={() => loadExample(ex)}
                >
                  {ex.label}
                </button>
              ))}
            </div>
          </div>

          {history.length > 0 && (
            <div className="detail-card glass-card" style={{ marginTop: 16 }}>
              <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: 8 }}>
                <h3 style={{ margin: 0 }}>History</h3>
                <button
                  className="copy-btn"
                  onClick={() => setHistory([])}
                  title="Clear saved query history"
                >
                  Clear
                </button>
              </div>
              <div style={{ display: 'flex', flexDirection: 'column', gap: 6, maxHeight: 300, overflowY: 'auto' }}>
                {history.map((entry, i) => (
                  <button
                    key={i}
                    className="suggestion-chip"
                    style={{ textAlign: 'left', fontSize: '0.75rem' }}
                    onClick={() => loadFromHistory(entry)}
                    title={entry.sql}
                  >
                    <div style={{ overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>
                      {entry.sql.slice(0, 60)}{entry.sql.length > 60 ? '…' : ''}
                    </div>
                    <div style={{ fontSize: '0.7rem', color: 'var(--text-muted)', marginTop: 2 }}>
                      {entry.rowCount} rows · {entry.timestamp.replace('T', ' ').slice(11, 19)}
                    </div>
                  </button>
                ))}
              </div>
            </div>
          )}
        </div>
      </div>
    </div>
  )
}
