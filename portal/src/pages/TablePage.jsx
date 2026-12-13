import { useState, useEffect } from 'react'
import { useParams, useNavigate } from 'react-router-dom'
import { catalogAPI } from '../api'
import { useAuth } from '../context/AuthContext'
import { AccessDenied } from '../components/ProtectedRoute'
import ColumnTable from '../components/ColumnTable'
import SampleData from '../components/SampleData'
import Snapshots from '../components/Snapshots'
import TableHistory from '../components/TableHistory'
import TableProperties from '../components/TableProperties'
import DQBadge from '../components/DQBadge'
import { ArrowLeftIcon, LineageIcon, RefreshIcon } from '../components/Icons'

export default function TablePage() {
  const { layer, table } = useParams()
  const navigate = useNavigate()
  const { canAccessLayer, canInvalidateCache } = useAuth()
  const layerAllowed = canAccessLayer(layer)
  const [info, setInfo] = useState(null)
  const [loading, setLoading] = useState(true)

  useEffect(() => {
    if (!layerAllowed) {
      setLoading(false)
      return
    }
    setLoading(true)
    catalogAPI.tableDetail(layer, table)
      .then(setInfo)
      .catch((err) => console.error(err))
      .finally(() => setLoading(false))
  }, [layer, table, layerAllowed])

  if (!layerAllowed) {
    return (
      <AccessDenied
        title="Layer Restricted"
        message={`Your account does not have permission to inspect tables in the '${layer}' layer.`}
        backTo="/catalog"
        backLabel="Back to Gold Catalog"
      />
    )
  }

  if (loading) {
    return (
      <div className="loading-container">
        <div className="spinner" />
        <span>Loading table details…</span>
      </div>
    )
  }

  if (!info) {
    return (
      <div className="empty-state">
        <h3>Table not found</h3>
        <p>{layer}/{table}</p>
      </div>
    )
  }

  return (
    <div className="table-detail animate-fade-in">
      <button type="button" className="back-btn" onClick={() => navigate('/catalog')}>
        <ArrowLeftIcon size={14} />
        <span>Back to Data Catalog</span>
      </button>

      <div className="table-detail-topbar">
        <div>
          <div className="table-detail-header">
            <h1>{info.name}</h1>
            <span className={`badge badge-${info.layer}`}>{info.layer}</span>
            <DQBadge score={info.dq_score} />
          </div>
          {info.description && (
            <p style={{ color: 'var(--text-secondary)', marginTop: 6, fontSize: '0.88rem', maxWidth: 740 }}>
              {info.description}
            </p>
          )}
        </div>

        <div className="table-detail-actions">
          <button
            type="button"
            className="btn"
            onClick={() => navigate(`/lineage?focus=${table}`)}
          >
            <LineageIcon size={14} />
            <span>View Lineage</span>
          </button>
          {canInvalidateCache && (
            <button
              type="button"
              className="btn"
              onClick={() => {
                catalogAPI.invalidateCache()
                  .then(() => window.location.reload())
                  .catch((err) => console.error('Cache invalidation failed:', err))
              }}
            >
              <RefreshIcon size={14} />
              <span>Refresh Metadata</span>
            </button>
          )}
        </div>
      </div>

      <div className="detail-grid">
        {/* Main content */}
        <div className="detail-main-stack">
          <div className="detail-card surface-card">
            <h3>Columns ({info.columns?.length || 0})</h3>
            <ColumnTable columns={info.columns} />
          </div>

          <div className="detail-card surface-card">
            <h3>Sample Data</h3>
            <SampleData layer={layer} table={table} />
          </div>

          <div className="detail-card surface-card">
            <h3>Snapshots</h3>
            <Snapshots layer={layer} table={table} />
          </div>

          <div className="detail-card surface-card">
            <h3>Snapshot History</h3>
            <TableHistory layer={layer} table={table} />
          </div>

          <div className="detail-card surface-card">
            <h3>Iceberg Properties</h3>
            <TableProperties layer={layer} table={table} />
          </div>
        </div>

        {/* Sidebar metadata */}
        <div className="detail-sidebar">
          <div className="detail-card surface-card">
            <h3>Overview</h3>
            <div className="detail-stat">
              <span className="label">Layer</span>
              <span className="value" style={{ textTransform: 'capitalize' }}>{info.layer}</span>
            </div>
            <div className="detail-stat">
              <span className="label">Columns</span>
              <span className="value">{info.column_count ?? '—'}</span>
            </div>
            {info.row_count != null && (
              <div className="detail-stat">
                <span className="label">Row Count</span>
                <span className="value">{Number(info.row_count).toLocaleString()}</span>
              </div>
            )}
            <div className="detail-stat">
              <span className="label">DQ Score</span>
              <span className="value">
                <DQBadge score={info.dq_score} />
              </span>
            </div>
            {info.dq_last_checked && (
              <div className="detail-stat">
                <span className="label">Last DQ Check</span>
                <span className="value" style={{ fontSize: '0.79rem' }}>{info.dq_last_checked}</span>
              </div>
            )}
          </div>

          <div className="detail-card surface-card">
            <h3>Storage</h3>
            {info.identifier && (
              <div className="detail-stat">
                <span className="label">Iceberg table</span>
                <span className="value" style={{ fontFamily: 'var(--font-mono)', fontSize: '0.76rem' }}>
                  {info.identifier}
                </span>
              </div>
            )}
            <div style={{ fontFamily: 'var(--font-mono)', fontSize: '0.75rem', color: 'var(--text-secondary)', wordBreak: 'break-all', marginTop: 6 }}>
              {info.path}
            </div>
          </div>

          {info.primary_keys?.length > 0 && (
            <div className="detail-card surface-card">
              <h3>Primary Keys</h3>
              <div style={{ display: 'flex', flexWrap: 'wrap', gap: 6 }}>
                {info.primary_keys.map((k) => (
                  <span key={k} className="col-test-badge">{k}</span>
                ))}
              </div>
            </div>
          )}

          {info.columns?.some((c) => c.fk) && (
            <div className="detail-card surface-card">
              <h3>Relationships</h3>
              {info.columns.filter((c) => c.fk).map((c) => (
                <div key={c.column} className="detail-stat">
                  <span className="label" style={{ fontFamily: 'var(--font-mono)', fontSize: '0.76rem' }}>{c.column}</span>
                  <span className="value col-fk" style={{ fontSize: '0.76rem' }}>→ {c.fk}</span>
                </div>
              ))}
            </div>
          )}
        </div>
      </div>
    </div>
  )
}
