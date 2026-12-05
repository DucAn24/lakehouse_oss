import { useState, useEffect } from 'react'
import { catalogAPI } from '../api'

export default function TableHistory({ layer, table }) {
  const [data, setData] = useState(null)
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState(null)

  useEffect(() => {
    setLoading(true)
    setError(null)
    catalogAPI.tableHistory(layer, table)
      .then(setData)
      .catch(e => setError(e.message))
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
          </tr>
        </thead>
        <tbody>
          {data.history.map((entry, i) => (
            <tr key={i}>
              <td>{entry.made_current_at?.replace('T', ' ').slice(0, 19)}</td>
              <td style={{ fontFamily: 'var(--font-mono)', fontSize: '0.75rem' }}>{entry.snapshot_id}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  )
}
