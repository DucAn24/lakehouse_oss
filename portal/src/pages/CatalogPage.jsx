import { useState, useEffect, useMemo } from 'react'
import { catalogAPI } from '../api'
import { useAuth } from '../context/AuthContext'
import TableCard from '../components/TableCard'
import { SearchIcon } from '../components/Icons'

const ALL_LAYERS = ['all', 'bronze', 'silver', 'gold']

export default function CatalogPage() {
  const { allowedLayers } = useAuth()
  const isGoldOnly = allowedLayers.length === 1 && allowedLayers[0] === 'gold'
  const availableLayerTabs = useMemo(
    () => (isGoldOnly ? ['gold'] : ALL_LAYERS),
    [isGoldOnly],
  )

  const [tables, setTables] = useState([])
  const [stats, setStats] = useState(null)
  const [loading, setLoading] = useState(true)
  const [layer, setLayer] = useState(() => (isGoldOnly ? 'gold' : 'all'))
  const [search, setSearch] = useState('')
  const [searchResults, setSearchResults] = useState(null)
  const [searching, setSearching] = useState(false)

  useEffect(() => {
    if (isGoldOnly && layer !== 'gold') {
      setLayer('gold')
    }
  }, [isGoldOnly, layer])

  useEffect(() => {
    Promise.all([
      catalogAPI.tables(),
      catalogAPI.stats(),
    ]).then(([tablesRes, statsRes]) => {
      setTables(tablesRes.tables || [])
      setStats(statsRes)
    }).catch((err) => {
      console.error('Failed to load catalog:', err)
    }).finally(() => setLoading(false))
  }, [])

  // Query backend /search so column names & column descriptions are searchable too
  useEffect(() => {
    const q = search.trim()
    if (!q) {
      setSearchResults(null)
      setSearching(false)
      return
    }
    let cancelled = false
    setSearching(true)
    const timer = setTimeout(() => {
      catalogAPI.search(q)
        .then((res) => {
          if (!cancelled) setSearchResults(res.results || [])
        })
        .catch(() => {
          if (!cancelled) setSearchResults(null)
        })
        .finally(() => {
          if (!cancelled) setSearching(false)
        })
    }, 200)
    return () => {
      cancelled = true
      clearTimeout(timer)
    }
  }, [search])

  const filtered = useMemo(() => {
    const q = search.trim().toLowerCase()
    let result = q && searchResults !== null ? searchResults : tables
    if (q && searchResults === null) {
      result = result.filter((t) =>
        t.name.toLowerCase().includes(q) ||
        (t.description || '').toLowerCase().includes(q)
      )
    }
    if (layer !== 'all') {
      result = result.filter((t) => t.layer === layer)
    }
    return result
  }, [tables, searchResults, layer, search])

  return (
    <div className="animate-fade-in">
      <div className="page-header">
        <h1>Data Catalog</h1>
        <p>Browse governed tables, schemas, and quality scores across all lakehouse layers.</p>
      </div>

      {/* Stats */}
      {stats && (
        <div className="stats-bar">
          <div className="stat-card surface-card">
            <div className="stat-card-label">Total Tables</div>
            <div className="stat-card-value">{stats.total_tables}</div>
            <div className="stat-card-sub">Registered Iceberg assets</div>
          </div>
          {stats.layers && Object.entries(stats.layers).map(([l, count]) => (
            <div className="stat-card surface-card" key={l}>
              <div className="stat-card-label">{l}</div>
              <div className="stat-card-value">{count}</div>
              <div className="stat-card-sub">tables</div>
            </div>
          ))}
          {stats.total_gold_rows > 0 && (
            <div className="stat-card surface-card">
              <div className="stat-card-label">Gold Rows</div>
              <div className="stat-card-value">{Number(stats.total_gold_rows).toLocaleString()}</div>
              <div className="stat-card-sub">analytics records</div>
            </div>
          )}
        </div>
      )}

      {/* Search + Layer filter toolbar */}
      <div className="catalog-toolbar">
        <div className="search-bar">
          <SearchIcon size={15} />
          <input
            type="text"
            placeholder="Search tables, columns, descriptions…"
            value={search}
            onChange={(e) => setSearch(e.target.value)}
          />
        </div>

        <div className="layer-tabs">
          {availableLayerTabs.map((l) => (
            <button
              key={l}
              type="button"
              className={`layer-tab${layer === l ? ' active' : ''}`}
              onClick={() => setLayer(l)}
            >
              {l} {l !== 'all' && stats?.layers?.[l] != null ? `(${stats.layers[l]})` : ''}
            </button>
          ))}
        </div>
      </div>

      {/* Table grid */}
      {loading || searching ? (
        <div className="loading-container">
          <div className="spinner" />
          <span>{searching ? 'Searching catalog…' : 'Loading catalog…'}</span>
        </div>
      ) : filtered.length === 0 ? (
        <div className="empty-state">
          <h3>No tables found</h3>
          <p>{search ? 'Try a different search term' : 'No tables registered in this layer'}</p>
        </div>
      ) : (
        <div className="table-grid">
          {filtered.map((t) => (
            <TableCard key={`${t.layer}/${t.name}`} table={t} />
          ))}
        </div>
      )}
    </div>
  )
}
