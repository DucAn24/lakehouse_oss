import { useState, useEffect } from 'react'
import ChartRenderer from './ChartRenderer'

const PAGE_SIZE = 50

function csvCell(value) {
  if (value === null || value === undefined) return ''
  let str = String(value)
  if (typeof value !== 'number' && /^[=+\-@\t\r]/.test(str) && !/^-?\d+(?:\.\d+)?$/.test(str)) {
    str = `'${str}`
  }
  if (/[",\r\n]/.test(str)) {
    return `"${str.replace(/"/g, '""')}"`
  }
  return str
}

export default function QueryResultBlock({ result }) {
  const [showSql, setShowSql] = useState(true)
  const [copied, setCopied] = useState(false)
  const [page, setPage] = useState(0)

  useEffect(() => {
    setPage(0)
  }, [result])

  const copySQL = () => {
    navigator.clipboard.writeText(result.sql).then(() => {
      setCopied(true)
      setTimeout(() => setCopied(false), 2000)
    })
  }

  const downloadCSV = () => {
    if (!result.rows?.length || !result.columns?.length) return
    const header = result.columns.map(csvCell).join(',')
    const lines = result.rows.map(row => result.columns.map(col => csvCell(row[col])).join(','))
    const blob = new Blob([[header, ...lines].join('\r\n')], { type: 'text/csv;charset=utf-8;' })
    const url = URL.createObjectURL(blob)
    const link = document.createElement('a')
    link.href = url
    link.download = 'query-result.csv'
    document.body.appendChild(link)
    link.click()
    document.body.removeChild(link)
    URL.revokeObjectURL(url)
  }

  const totalRows = result.rows?.length || 0
  const totalPages = Math.max(1, Math.ceil(totalRows / PAGE_SIZE))
  const startIdx = page * PAGE_SIZE
  const visibleRows = (result.rows || []).slice(startIdx, startIdx + PAGE_SIZE)

  return (
    <div className="query-result-block">
      {/* SQL */}
      <div className="query-result-header">
        <span onClick={() => setShowSql(!showSql)} style={{ cursor: 'pointer' }}>
          {showSql ? '▾' : '▸'} SQL Query
          {result.execution_ms != null && (
            <span style={{ marginLeft: 8, fontWeight: 400, opacity: 0.6 }}>{result.execution_ms}ms</span>
          )}
        </span>
        <div style={{ display: 'flex', gap: 6 }}>
          {totalRows > 0 && (
            <button className="copy-btn" onClick={downloadCSV}>
              ⬇ CSV
            </button>
          )}
          <button className="copy-btn" onClick={copySQL}>
            {copied ? '✓ Copied' : '📋 Copy'}
          </button>
        </div>
      </div>
      {showSql && (
        <div className="query-sql">{result.sql}</div>
      )}

      {/* Chart */}
      {result.chart && (
        <div className="query-chart-container">
          <ChartRenderer chart={result.chart} />
        </div>
      )}

      {/* Data table */}
      {totalRows > 0 && (
        <div className="query-data-table">
          <table className="sample-table">
            <thead>
              <tr>
                {result.columns.map(col => <th key={col}>{col}</th>)}
              </tr>
            </thead>
            <tbody>
              {visibleRows.map((row, i) => (
                <tr key={startIdx + i}>
                  {result.columns.map(col => (
                    <td key={col} title={String(row[col] ?? '')}>
                      {row[col] === null ? <span style={{ opacity: 0.3 }}>null</span> : String(row[col])}
                    </td>
                  ))}
                </tr>
              ))}
            </tbody>
          </table>
          {(totalRows > PAGE_SIZE || result.row_count > totalRows) && (
            <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', padding: '8px 12px', fontSize: '0.75rem', color: 'var(--text-muted)' }}>
              <span>
                Showing {startIdx + 1}–{Math.min(startIdx + PAGE_SIZE, totalRows)} of {result.row_count ?? totalRows} rows
              </span>
              {totalPages > 1 && (
                <div style={{ display: 'flex', gap: 6, alignItems: 'center' }}>
                  <button
                    className="copy-btn"
                    onClick={() => setPage(p => Math.max(0, p - 1))}
                    disabled={page === 0}
                  >
                    ← Prev
                  </button>
                  <span>Page {page + 1} / {totalPages}</span>
                  <button
                    className="copy-btn"
                    onClick={() => setPage(p => Math.min(totalPages - 1, p + 1))}
                    disabled={page >= totalPages - 1}
                  >
                    Next →
                  </button>
                </div>
              )}
            </div>
          )}
        </div>
      )}
    </div>
  )
}
