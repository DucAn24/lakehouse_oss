import { useState, useEffect } from 'react'
import { catalogAPI } from '../api'

const fmt = (n) => (n == null ? '—' : Number(n).toLocaleString())

export default function TableProperties({ layer, table }) {
  const [data, setData] = useState(null)
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState(null)
  const [showAll, setShowAll] = useState(false)

  useEffect(() => {
    setLoading(true)
    setError(null)
    catalogAPI.tableProperties(layer, table)
      .then(setData)
      .catch((e) => setError(e.message))
      .finally(() => setLoading(false))
  }, [layer, table])

  if (loading) {
    return (
      <div className="loading-container">
        <div className="spinner" />
        <span>Loading properties…</span>
      </div>
    )
  }

  if (error) {
    return <p style={{ color: 'var(--accent-red)', fontSize: '0.85rem' }}>{error}</p>
  }

  if (!data) {
    return <p style={{ color: 'var(--text-muted)', fontSize: '0.85rem' }}>No metadata available</p>
  }

  const props = data.properties || {}
  const propEntries = Object.entries(props)
  const visibleProps = showAll ? propEntries : propEntries.slice(0, 6)

  return (
    <div>
      {/* Format overview */}
      <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: 10, marginBottom: 16 }}>
        <div className="detail-stat">
          <span className="label">Format Version</span>
          <span className="value">v{data.format_version}</span>
        </div>
        <div className="detail-stat">
          <span className="label">Snapshots</span>
          <span className="value">{fmt(data.snapshot_count)}</span>
        </div>
        <div className="detail-stat">
          <span className="label">Last Updated</span>
          <span className="value" style={{ fontSize: '0.78rem' }}>
            {data.last_updated?.replace('T', ' ').slice(0, 19) || '—'}
          </span>
        </div>
        <div className="detail-stat">
          <span className="label">Table UUID</span>
          <span className="value" style={{ fontFamily: 'var(--font-mono)', fontSize: '0.74rem' }}>
            {data.table_uuid?.slice(0, 8)}…
          </span>
        </div>
      </div>

      {/* Partition spec */}
      {data.partition_spec?.length > 0 && (
        <div style={{ marginBottom: 16 }}>
          <h4 style={{ fontSize: '0.8rem', fontWeight: 600, margin: '0 0 6px', color: 'var(--text-secondary)' }}>
            Partition Spec
          </h4>
          <div style={{ display: 'flex', flexWrap: 'wrap', gap: 6 }}>
            {data.partition_spec.map((p, i) => (
              <span key={i} className="col-test-badge">
                {p.transform === 'identity' ? p.column : `${p.transform}(${p.column})`}
              </span>
            ))}
          </div>
        </div>
      )}

      {/* Sort order */}
      {data.sort_order?.length > 0 && (
        <div style={{ marginBottom: 16 }}>
          <h4 style={{ fontSize: '0.8rem', fontWeight: 600, margin: '0 0 6px', color: 'var(--text-secondary)' }}>
            Sort Order
          </h4>
          <div style={{ display: 'flex', flexWrap: 'wrap', gap: 6 }}>
            {data.sort_order.map((s, i) => (
              <span key={i} className="col-test-badge">
                {s.column} {s.direction}
              </span>
            ))}
          </div>
        </div>
      )}

      {/* Table properties */}
      {propEntries.length > 0 && (
        <div>
          <h4 style={{ fontSize: '0.8rem', fontWeight: 600, margin: '0 0 6px', color: 'var(--text-secondary)' }}>
            Table Properties ({propEntries.length})
          </h4>
          <div style={{ display: 'flex', flexDirection: 'column', gap: 2 }}>
            {visibleProps.map(([key, value]) => (
              <div
                key={key}
                style={{
                  display: 'flex',
                  justifyContent: 'space-between',
                  fontSize: '0.78rem',
                  padding: '5px 0',
                  borderBottom: '1px solid var(--border-subtle)',
                }}
              >
                <span style={{ color: 'var(--text-secondary)', fontFamily: 'var(--font-mono)' }}>{key}</span>
                <span
                  style={{
                    color: 'var(--text-primary)',
                    fontFamily: 'var(--font-mono)',
                    maxWidth: '50%',
                    overflow: 'hidden',
                    textOverflow: 'ellipsis',
                  }}
                  title={String(value)}
                >
                  {String(value)}
                </span>
              </div>
            ))}
          </div>
          {propEntries.length > 6 && (
            <button
              type="button"
              onClick={() => setShowAll(!showAll)}
              style={{
                marginTop: 8,
                background: 'none',
                border: 'none',
                color: 'var(--accent-primary)',
                cursor: 'pointer',
                fontFamily: 'var(--font-sans)',
                fontSize: '0.78rem',
                fontWeight: 500,
                padding: 0,
              }}
            >
              {showAll ? 'Show less' : `Show all ${propEntries.length} properties`}
            </button>
          )}
        </div>
      )}

      {/* Location */}
      <div style={{ marginTop: 16 }}>
        <h4 style={{ fontSize: '0.8rem', fontWeight: 600, margin: '0 0 6px', color: 'var(--text-secondary)' }}>
          Metadata Location
        </h4>
        <div style={{ fontFamily: 'var(--font-mono)', fontSize: '0.73rem', color: 'var(--text-muted)', wordBreak: 'break-all' }}>
          {data.metadata_location || '—'}
        </div>
      </div>
    </div>
  )
}
