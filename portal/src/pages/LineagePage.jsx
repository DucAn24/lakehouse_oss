import { useState, useEffect } from 'react'
import { useSearchParams, useNavigate } from 'react-router-dom'
import { catalogAPI } from '../api'
import { useAuth } from '../context/AuthContext'
import LineageGraph from '../components/LineageGraph'

const LAYER_COLORS = {
  source: { bg: 'var(--accent-indigo)', label: 'Source (Postgres)' },
  bronze: { bg: 'var(--accent-bronze)', label: 'Bronze' },
  silver: { bg: 'var(--text-muted)', label: 'Silver' },
  gold:   { bg: 'var(--accent-amber)', label: 'Gold' },
}

export default function LineagePage() {
  const [graph, setGraph] = useState(null)
  const [loading, setLoading] = useState(true)
  const [searchParams] = useSearchParams()
  const navigate = useNavigate()
  const { allowedLayers, canAccessLayer } = useAuth()
  const isGoldOnly = allowedLayers.length === 1 && allowedLayers[0] === 'gold'
  const focusTable = searchParams.get('focus')

  useEffect(() => {
    const controller = new AbortController()
    setLoading(true)
    const fetcher = focusTable
      ? catalogAPI.tableLineage(focusTable, { signal: controller.signal })
      : catalogAPI.lineage({ signal: controller.signal })

    fetcher
      .then((data) => {
        if (controller.signal.aborted) return
        const nextGraph = focusTable && data?.focus
          ? {
              ...data,
              nodes: (data.nodes || []).map((n) => ({
                ...n,
                highlight: data.focus?.includes(n.id),
              })),
            }
          : data
        setGraph(nextGraph)
      })
      .catch((err) => {
        if (err?.name !== 'AbortError') console.error(err)
      })
      .finally(() => {
        if (!controller.signal.aborted) setLoading(false)
      })

    return () => controller.abort()
  }, [focusTable])

  const handleNodeClick = (nodeData) => {
    if (nodeData.table && nodeData.layer !== 'source' && canAccessLayer(nodeData.layer)) {
      navigate(`/catalog/${nodeData.layer}/${nodeData.table}`)
    }
  }

  const visibleLegendEntries = isGoldOnly
    ? Object.entries(LAYER_COLORS).filter(([key]) => key === 'gold')
    : Object.entries(LAYER_COLORS)

  return (
    <div className="animate-fade-in">
      <div className="page-header">
        <h1>Data Lineage</h1>
        <p>
          {focusTable ? (
            <>
              Lineage for <strong>{focusTable}</strong> —{' '}
              <a
                href="/lineage"
                onClick={(e) => {
                  e.preventDefault()
                  navigate('/lineage')
                }}
              >
                View full graph
              </a>
            </>
          ) : (
            'End-to-end dependency graph from operational sources through Bronze, Silver, and Gold models.'
          )}
        </p>
      </div>

      {/* Legend */}
      <div className="lineage-legend">
        {visibleLegendEntries.map(([key, { bg, label }]) => (
          <div className="legend-item" key={key}>
            <div className="legend-dot" style={{ background: bg }} />
            <span>{label}</span>
          </div>
        ))}
      </div>

      {/* Graph */}
      {loading ? (
        <div className="loading-container">
          <div className="spinner" />
          <span>Building lineage graph…</span>
        </div>
      ) : (
        <div className="lineage-container">
          <LineageGraph graph={graph} onNodeClick={handleNodeClick} />
        </div>
      )}
    </div>
  )
}
