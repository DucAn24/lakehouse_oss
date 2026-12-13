import { useState, useEffect } from 'react'
import { useNavigate } from 'react-router-dom'
import { catalogAPI } from '../api'
import { useAuth } from '../context/AuthContext'
import { ClockIcon } from './Icons'

export default function TableHistory({ layer, table }) {
  const navigate = useNavigate()
  const { canExecuteSql } = useAuth()
  const [data, setData] = useState(null)
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState(null)

  const openTimeTravel = (snapshotId) => {
    const fqTable = data?.table || `lakehouse.${layer}.${table}`
    const query = `SELECT * FROM ${fqTable} FOR VERSION AS OF ${snapshotId} LIMIT 50`
    navigate(`/sql?sql=${encodeURIComponent(query)}`)
  }

  useEffect(() => {
    setLoading(true)
    setError(null)
    catalogAPI.tableHistory(layer, table)
      .then(setData)
      .catch((e) => setError(e.message))
      .finally(() => setLoading(false))
  }, [layer, table])

  if (loading) {
    return (
      <div className="loading-container">
        <div className="spinner" />
        <span>Loading history…</span>
      </div>
    )
  }

  if (error) {
    return <p style={{ color: 'var(--accent-red)', fontSize: '0.85rem' }}>{error}</p>
  }

  if (!data?.history?.length) {
    return <p style={{ color: 'var(--text-muted)', fontSize: '0.85rem' }}>No history yet</p>
  }

  return (
    <div className="sample-table-wrapper">
      <table className="sample-table">
        <thead>
          <tr>
            <th>Made Current At</th>
            <th>Snapshot ID</th>
            {canExecuteSql && <th>Time Travel</th>}
          </tr>
        </thead>
        <tbody>
          {data.history.map((entry, i) => (
            <tr key={i}>
              <td>{entry.made_current_at?.replace('T', ' ').slice(0, 19)}</td>
              <td style={{ fontFamily: 'var(--font-mono)', fontSize: '0.75rem' }}>{entry.snapshot_id}</td>
              {canExecuteSql && (
                <td>
                  <button
                    type="button"
                    className="copy-btn"
                    onClick={() => openTimeTravel(entry.snapshot_id)}
                    title="Open time-travel query in SQL Workbench"
                  >
                    <ClockIcon size={12} />
                    <span>Time travel</span>
                  </button>
                </td>
              )}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  )
}
