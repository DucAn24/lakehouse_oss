import { useNavigate } from 'react-router-dom'
import {
  Chart as ChartJS,
  CategoryScale,
  LinearScale,
  BarElement,
  LineElement,
  PointElement,
  ArcElement,
  BarController,
  LineController,
  DoughnutController,
  Title,
  Tooltip,
  Legend,
  Filler,
} from 'chart.js'

ChartJS.register(
  CategoryScale,
  LinearScale,
  BarElement,
  LineElement,
  PointElement,
  ArcElement,
  BarController,
  LineController,
  DoughnutController,
  Title,
  Tooltip,
  Legend,
  Filler,
)

export const CHART_COLORS = [
  '#00d4ff',
  '#7c3aed',
  '#10b981',
  '#f59e0b',
  '#ec4899',
  '#6366f1',
  '#14b8a6',
  '#ef4444',
  '#8b5cf6',
  '#38bdf8',
]

export const CHART_BG_COLORS = [
  'rgba(0, 212, 255, 0.28)',
  'rgba(124, 58, 237, 0.28)',
  'rgba(16, 185, 129, 0.28)',
  'rgba(245, 158, 11, 0.28)',
  'rgba(236, 72, 153, 0.28)',
  'rgba(99, 102, 241, 0.28)',
  'rgba(20, 184, 166, 0.28)',
  'rgba(239, 68, 68, 0.28)',
  'rgba(139, 92, 246, 0.28)',
  'rgba(56, 189, 248, 0.28)',
]

export function fmtNumber(val, decimals = 0) {
  if (val === null || val === undefined || Number.isNaN(Number(val))) return '—'
  return Number(val).toLocaleString(undefined, {
    minimumFractionDigits: decimals,
    maximumFractionDigits: decimals,
  })
}

export function fmtCurrency(val, currency = 'USD', compact = false) {
  if (val === null || val === undefined || Number.isNaN(Number(val))) return '—'
  const num = Number(val)
  const symbol = currency === 'BRL' ? 'R$' : '$'
  if (compact && Math.abs(num) >= 1_000_000) {
    return `${symbol}${(num / 1_000_000).toFixed(2)}M`
  }
  if (compact && Math.abs(num) >= 10_000) {
    return `${symbol}${(num / 1_000).toFixed(1)}K`
  }
  return `${symbol}${num.toLocaleString(undefined, {
    minimumFractionDigits: 2,
    maximumFractionDigits: 2,
  })}`
}

export function fmtPct(val, decimals = 1) {
  if (val === null || val === undefined || Number.isNaN(Number(val))) return '—'
  return `${Number(val).toFixed(decimals)}%`
}

export function baseChartOptions({ horizontal = false, dualAxis = false, showLegend = false, onBarClick } = {}) {
  const opts = {
    responsive: true,
    maintainAspectRatio: false,
    indexAxis: horizontal ? 'y' : 'x',
    interaction: {
      mode: dualAxis ? 'index' : 'nearest',
      intersect: !dualAxis,
    },
    onClick: onBarClick
      ? (_evt, elements, chart) => {
          if (elements && elements.length > 0) {
            const idx = elements[0].index
            const label = chart.data.labels?.[idx]
            if (label) onBarClick(String(label))
          }
        }
      : undefined,
    plugins: {
      legend: {
        display: showLegend,
        labels: {
          color: '#94a3b8',
          font: { family: 'Inter', size: 11 },
          boxWidth: 12,
        },
      },
      tooltip: {
        backgroundColor: '#1a2236',
        titleColor: '#f0f4f8',
        bodyColor: '#cbd5e1',
        borderColor: 'rgba(0, 212, 255, 0.25)',
        borderWidth: 1,
        cornerRadius: 8,
        padding: 10,
      },
    },
    scales: {
      x: {
        ticks: { color: '#64748b', font: { family: 'Inter', size: 10 }, maxRotation: 40 },
        grid: { color: 'rgba(148, 163, 184, 0.06)' },
      },
      y: {
        position: 'left',
        ticks: { color: '#64748b', font: { family: 'Inter', size: 10 } },
        grid: { color: 'rgba(148, 163, 184, 0.06)' },
      },
    },
  }

  if (dualAxis) {
    opts.scales.y1 = {
      position: 'right',
      ticks: { color: '#a78bfa', font: { family: 'Inter', size: 10 } },
      grid: { drawOnChartArea: false },
    }
  }

  return opts
}

export function doughnutOptions() {
  return {
    responsive: true,
    maintainAspectRatio: false,
    cutout: '64%',
    plugins: {
      legend: {
        position: 'right',
        labels: {
          color: '#94a3b8',
          font: { family: 'Inter', size: 11 },
          padding: 12,
          boxWidth: 12,
        },
      },
      tooltip: {
        backgroundColor: '#1a2236',
        titleColor: '#f0f4f8',
        bodyColor: '#cbd5e1',
        borderColor: 'rgba(0, 212, 255, 0.25)',
        borderWidth: 1,
        cornerRadius: 8,
      },
    },
  }
}

export function KpiCard({ label, value, sub, badge, badgeTone = 'info', accent = 'cyan' }) {
  return (
    <div className={`dashboard-kpi glass-card accent-${accent}`}>
      <div className="dashboard-kpi-top">
        <span className="dashboard-kpi-label">{label}</span>
        {badge && <span className={`dashboard-kpi-badge tone-${badgeTone}`}>{badge}</span>}
      </div>
      <div className="dashboard-kpi-value">{value}</div>
      {sub && <div className="dashboard-kpi-sub">{sub}</div>}
    </div>
  )
}

export function WidgetCard({ title, subtitle, models = [], sql, span = 1, children }) {
  const navigate = useNavigate()

  return (
    <div className={`dashboard-widget glass-card span-${span}`}>
      <div className="dashboard-widget-header">
        <div>
          <h3 className="dashboard-widget-title">{title}</h3>
          {subtitle && <p className="dashboard-widget-subtitle">{subtitle}</p>}
        </div>
        <div className="dashboard-widget-actions">
          {models.map((m) => (
            <button
              key={m}
              type="button"
              className="gold-model-tag"
              title={`Inspect lakehouse.gold.${m} in Data Catalog`}
              onClick={() => navigate(`/catalog/gold/${m}`)}
            >
              {m}
            </button>
          ))}
          {sql && (
            <button
              type="button"
              className="widget-sql-btn"
              title="Open Gold SQL query in SQL Editor"
              onClick={() => navigate(`/sql?sql=${encodeURIComponent(sql)}`)}
            >
              &lt;/&gt; SQL
            </button>
          )}
        </div>
      </div>
      <div className="dashboard-widget-body">{children}</div>
    </div>
  )
}

export function FunnelStages({ stages = [] }) {
  if (!stages.length) {
    return <div className="widget-empty">No clickstream events found for the selected filters.</div>
  }

  const maxSessions = Math.max(...stages.map((s) => Number(s.unique_sessions) || 0), 1)

  return (
    <div className="funnel-list">
      {stages.map((stage, idx) => {
        const sessions = Number(stage.unique_sessions) || 0
        const events = Number(stage.total_events) || 0
        const widthPct = Math.max((sessions / maxSessions) * 100, 6)
        const prevSessions = idx > 0 ? Number(stages[idx - 1].unique_sessions) || 0 : null
        const stepPct = prevSessions ? ((sessions / prevSessions) * 100).toFixed(1) : null

        return (
          <div className="funnel-row" key={stage.event_type || idx}>
            <div className="funnel-row-meta">
              <div className="funnel-stage-name">
                <span className="funnel-step-num">{idx + 1}</span>
                <span>{stage.event_type}</span>
              </div>
              <div className="funnel-stage-stats">
                <strong>{fmtNumber(sessions)}</strong> sessions
                <span className="funnel-dot">·</span>
                <span>{fmtNumber(events)} events</span>
                {stepPct && (
                  <>
                    <span className="funnel-dot">·</span>
                    <span className="funnel-step-rate">{stepPct}% from prev</span>
                  </>
                )}
              </div>
            </div>
            <div className="funnel-bar-track">
              <div
                className="funnel-bar-fill"
                style={{
                  width: `${widthPct}%`,
                  background: `linear-gradient(90deg, ${CHART_COLORS[idx % CHART_COLORS.length]}, #7c3aed)`,
                }}
              />
              <span className="funnel-bar-pct">{fmtPct(stage.conversion_rate_pct, 1)}</span>
            </div>
          </div>
        )
      })}
    </div>
  )
}

export function GoldModelStrip({ models = [] }) {
  const navigate = useNavigate()
  if (!models.length) return null

  return (
    <div className="gold-models-bar glass-card">
      <span className="gold-models-title">
        <span className="badge badge-gold">Gold Star Schema</span>
        <span>Models powering this view:</span>
      </span>
      <div className="gold-models-list">
        {models.map((m) => (
          <button
            key={m}
            type="button"
            className="gold-model-chip"
            onClick={() => navigate(`/catalog/gold/${m}`)}
            title={`Inspect lakehouse.gold.${m}`}
          >
            {m.startsWith('fact_') ? '📊 ' : '📐 '}
            {m}
          </button>
        ))}
      </div>
    </div>
  )
}
