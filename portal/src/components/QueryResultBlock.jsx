import { useState, useEffect } from 'react'
import { usePortal } from '../context/PortalContext'
import ChartRenderer from './ChartRenderer'
import {
  CheckIcon,
  ChevronDownIcon,
  ChevronRightIcon,
  CopyIcon,
  DownloadIcon,
} from './Icons'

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
  const { isExecutive } = usePortal()
  const [showSql, setShowSql] = useState(!isExecutive)
  const [copied, setCopied] = useState(false)
  const [page, setPage] = useState(0)

  useEffect(() => {
    setPage(0)
    setShowSql(!isExecutive)
  }, [result, isExecutive])

  const copySQL = () => {
    navigator.clipboard.writeText(result.sql).then(() => {
      setCopied(true)
      setTimeout(() => setCopied(false), 2000)
    })
  }

  const downloadCSV = () => {
    if (!result.rows?.length || !result.columns?.length) return
    const header = result.columns.map(csvCell).join(',')
    const lines = result.rows.map((row) => result.columns.map((col) => csvCell(row[col])).join(','))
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
      {/* Header */}
      <div className="query-result-header">
        <button
          type="button"
          className="query-result-toggle"
          onClick={() => setShowSql((prev) => !prev)}
        >
          {showSql ? <ChevronDownIcon size={14} /> : <ChevronRightIcon size={14} />}
          <span>{showSql ? 'SQL Query' : 'View SQL query'}</span>
          {result.execution_ms != null && (
            <span className="query-exec-ms">({result.execution_ms} ms)</span>
          )}
        </button>
        <div style={{ display: 'flex', gap: 6 }}>
          {totalRows > 0 && (
            <button type="button" className="copy-btn" onClick={downloadCSV}>
              <DownloadIcon size={13} />
              <span>Export CSV</span>
            </button>
          )}
          <button type="button" className="copy-btn" onClick={copySQL}>
            {copied ? <CheckIcon size={13} /> : <CopyIcon size={13} />}
            <span>{copied ? 'Copied' : 'Copy SQL'}</span>
          </button>
        </div>
      </div>

      {showSql && <div className="query-sql">{result.sql}</div>}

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
                {result.columns.map((col) => (
                  <th key={col}>{col}</th>
                ))}
              </tr>
            </thead>
            <tbody>
              {visibleRows.map((row, i) => (
                <tr key={startIdx + i}>
                  {result.columns.map((col) => (
                    <td key={col} title={String(row[col] ?? '')}>
                      {row[col] === null ? <span style={{ opacity: 0.4 }}>null</span> : String(row[col])}
                    </td>
                  ))}
                </tr>
              ))}
            </tbody>
          </table>
          {(totalRows > PAGE_SIZE || result.row_count > totalRows) && (
            <div className="query-pagination">
              <span>
                Showing {startIdx + 1}–{Math.min(startIdx + PAGE_SIZE, totalRows)} of {result.row_count ?? totalRows} rows
              </span>
              {totalPages > 1 && (
                <div style={{ display: 'flex', gap: 6, alignItems: 'center' }}>
                  <button
                    type="button"
                    className="copy-btn"
                    onClick={() => setPage((p) => Math.max(0, p - 1))}
                    disabled={page === 0}
                  >
                    Prev
                  </button>
                  <span>
                    Page {page + 1} / {totalPages}
                  </span>
                  <button
                    type="button"
                    className="copy-btn"
                    onClick={() => setPage((p) => Math.min(totalPages - 1, p + 1))}
                    disabled={page >= totalPages - 1}
                  >
                    Next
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
