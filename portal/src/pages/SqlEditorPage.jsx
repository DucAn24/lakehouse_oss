import { useState, useRef, useEffect } from 'react'
import { chatAPI } from '../api'
import QueryResultBlock from '../components/QueryResultBlock'

const EXAMPLE_QUERIES = [
  { label: 'Top 10 customers by order count', sql: "SELECT customer_unique_id, customer_state, count(*) AS order_count\nFROM lakehouse.gold.dim_customer\nWHERE customer_sk <> -1\nGROUP BY customer_unique_id, customer_state\nORDER BY order_count DESC\nLIMIT 10" },
  { label: 'Revenue by product category', sql: "SELECT p.product_category_name_english AS category, sum(f.price) AS revenue\nFROM lakehouse.gold.fact_orders f\nJOIN lakehouse.gold.dim_product p ON f.product_sk = p.product_sk\nWHERE p.product_sk <> -1\nGROUP BY p.product_category_name_english\nORDER BY revenue DESC\nLIMIT 15" },
  { label: 'Sessions by device type', sql: "SELECT d.device_type, count(*) AS sessions\nFROM lakehouse.gold.fact_sessions s\nJOIN lakehouse.gold.dim_device d ON s.device_sk = d.device_sk\nGROUP BY d.device_type\nORDER BY sessions DESC" },
  { label: 'Show all gold tables', sql: "SHOW TABLES FROM lakehouse.gold" },
]

export default function SqlEditorPage() {
  const [sql, setSql] = useState('')
  const [result, setResult] = useState(null)
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState(null)
  const [history, setHistory] = useState([])
  const textareaRef = useRef(null)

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
      const res = await chatAPI.executeSql(trimmed)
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
              <h3>History</h3>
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
