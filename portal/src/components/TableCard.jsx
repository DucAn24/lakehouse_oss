import { useNavigate } from 'react-router-dom'
import DQBadge from './DQBadge'
import { ColumnsIcon, RowsIcon } from './Icons'

export default function TableCard({ table }) {
  const navigate = useNavigate()

  return (
    <div
      className="table-card surface-card animate-slide-up"
      onClick={() => navigate(`/catalog/${table.layer}/${table.name}`)}
    >
      <div>
        <div className="table-card-header">
          <span className="table-card-name">{table.name}</span>
          <span className={`badge badge-${table.layer}`}>{table.layer}</span>
        </div>

        {table.description && (
          <div className="table-card-desc" style={{ marginTop: 6 }}>{table.description}</div>
        )}

        {table.matches?.length > 0 && (
          <div className="table-card-matches" style={{ marginTop: 8 }}>
            {table.matches.map((m, i) => (
              <span key={i} className="col-test-badge">{m}</span>
            ))}
          </div>
        )}
      </div>

      <div className="table-card-meta">
        <span>
          <ColumnsIcon size={13} />
          {table.column_count ?? '?'} cols
        </span>
        {table.row_count !== null && table.row_count !== undefined && (
          <span>
            <RowsIcon size={13} />
            {Number(table.row_count).toLocaleString()} rows
          </span>
        )}
        {table.dq_score !== null && table.dq_score !== undefined && (
          <DQBadge score={table.dq_score} />
        )}
      </div>
    </div>
  )
}
