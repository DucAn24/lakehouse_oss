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
import { usePortal } from '../context/PortalContext'
import { useAuth } from '../context/AuthContext'
import { ExternalCodeIcon } from './Icons'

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
  '#2563eb',
  '#4f46e5',
  '#0d9488',
  '#059669',
  '#d97706',
  '#64748b',
  '#7c3aed',
  '#e11d48',
  '#0284c7',
  '#475569',
]

export const CHART_BG_COLORS = [
  'rgba(37, 99, 235, 0.82)',
  'rgba(79, 70, 229, 0.82)',
  'rgba(13, 148, 136, 0.82)',
  'rgba(5, 150, 105, 0.82)',
  'rgba(217, 119, 6, 0.82)',
  'rgba(100, 116, 139, 0.82)',
  'rgba(124, 58, 237, 0.82)',
  'rgba(225, 29, 72, 0.82)',
  'rgba(2, 132, 199, 0.82)',
  'rgba(71, 85, 105, 0.82)',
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

export function baseChartOptions({ horizontal = false, dualAxis = false, showLegend = false, onBarClick, isDark = false } = {}) {
  const tickColor = isDark ? '#a1a1aa' : '#64748b'
  const gridColor = isDark ? 'rgba(255, 255, 255, 0.06)' : '#f1f5f9'
  const legendColor = isDark ? '#d4d4d8' : '#475569'
  const tooltipBg = isDark ? '#18181b' : '#0f172a'
  const tooltipBorder = isDark ? '#27272a' : '#1e293b'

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
          color: legendColor,
          font: { family: 'Inter', size: 11, weight: '500' },
          boxWidth: 10,
          usePointStyle: true,
          pointStyle: 'circle',
        },
      },
      tooltip: {
        backgroundColor: tooltipBg,
        titleColor: '#f8fafc',
        bodyColor: '#cbd5e1',
        borderColor: tooltipBorder,
        borderWidth: 1,
        cornerRadius: 8,
        padding: 10,
        titleFont: { family: 'Inter', size: 12, weight: '600' },
        bodyFont: { family: 'Inter', size: 11 },
      },
    },
    scales: {
      x: {
        border: { display: false },
        ticks: { color: tickColor, font: { family: 'Inter', size: 11 }, maxRotation: 35 },
        grid: { color: horizontal ? gridColor : 'transparent' },
      },
      y: {
        position: 'left',
        border: { display: false },
        ticks: { color: tickColor, font: { family: 'Inter', size: 11 } },
        grid: { color: horizontal ? 'transparent' : gridColor },
      },
    },
  }

  if (dualAxis) {
    opts.scales.y1 = {
      position: 'right',
      border: { display: false },
      ticks: { color: isDark ? '#818cf8' : '#4f46e5', font: { family: 'Inter', size: 11 } },
      grid: { drawOnChartArea: false },
    }
  }

  return opts
}

export function doughnutOptions({ isDark = false } = {}) {
  return {
    responsive: true,
    maintainAspectRatio: false,
    cutout: '66%',
    plugins: {
      legend: {
        position: 'right',
        labels: {
          color: isDark ? '#d4d4d8' : '#475569',
          font: { family: 'Inter', size: 11, weight: '500' },
          padding: 14,
          boxWidth: 10,
          usePointStyle: true,
          pointStyle: 'circle',
        },
      },
      tooltip: {
        backgroundColor: isDark ? '#18181b' : '#0f172a',
        titleColor: '#f8fafc',
        bodyColor: '#cbd5e1',
        borderColor: isDark ? '#27272a' : '#1e293b',
        borderWidth: 1,
        cornerRadius: 8,
        padding: 10,
      },
    },
  }
}

export function KpiCard({ label, value, sub, badge, badgeTone = 'info', accent = 'cyan' }) {
  return (
    <div className="dashboard-kpi surface-card">
      <div className="dashboard-kpi-top">
        <div className="dashboard-kpi-label-wrap">
          <span className={`kpi-dot ${accent}`} aria-hidden="true" />
          <span className="dashboard-kpi-label">{label}</span>
        </div>
        {badge && <span className={`dashboard-kpi-badge tone-${badgeTone}`}>{badge}</span>}
      </div>
      <div className="dashboard-kpi-value">{value}</div>
      {sub && <div className="dashboard-kpi-sub">{sub}</div>}
    </div>
  )
}

export function WidgetCard({ title, subtitle, models = [], sql, span = 1, children }) {
  const navigate = useNavigate()
  const { isExecutive } = usePortal()
  const { canExecuteSql } = useAuth()

  return (
    <div className={`dashboard-widget surface-card span-${span}`}>
      <div className="dashboard-widget-header">
        <div>
          <h3 className="dashboard-widget-title">{title}</h3>
          {subtitle && <p className="dashboard-widget-subtitle">{subtitle}</p>}
        </div>
        <div className="dashboard-widget-actions">
          {!isExecutive &&
            models.map((m) => (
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
          {sql && canExecuteSql && (
            <button
              type="button"
              className={`widget-sql-btn${isExecutive ? ' executive-subtle' : ''}`}
              title="Open query in SQL Workbench"
              onClick={() => navigate(`/sql?sql=${encodeURIComponent(sql)}`)}
            >
              <ExternalCodeIcon />
              <span>SQL</span>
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
  const funnelPalette = ['#2563eb', '#3b82f6', '#4f46e5', '#0d9488', '#059669']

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
                <span>{String(stage.event_type || '').replace(/_/g, ' ')}</span>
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
                  background: funnelPalette[idx % funnelPalette.length],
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
    <div className="gold-models-bar surface-card">
      <span className="gold-models-title">
        <span className="badge badge-gold">Gold Schema</span>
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
            <span className="gold-model-kind">{m.startsWith('fact_') ? 'FACT' : 'DIM'}</span>
            <span>{m}</span>
          </button>
        ))}
      </div>
    </div>
  )
}
