import { useMemo } from 'react'
import { Chart as ChartJS, CategoryScale, LinearScale, BarElement, LineElement, PointElement, ArcElement, Title, Tooltip, Legend, Filler } from 'chart.js'
import { Bar, Line, Pie } from 'react-chartjs-2'
import { usePortal } from '../context/PortalContext'

ChartJS.register(CategoryScale, LinearScale, BarElement, LineElement, PointElement, ArcElement, Title, Tooltip, Legend, Filler)

const PALETTE = [
  '#2563eb',
  '#4f46e5',
  '#0d9488',
  '#059669',
  '#d97706',
  '#64748b',
  '#7c3aed',
  '#e11d48',
]

const BAR_FILLS = [
  'rgba(37, 99, 235, 0.82)',
  'rgba(79, 70, 229, 0.82)',
  'rgba(13, 148, 136, 0.82)',
  'rgba(5, 150, 105, 0.82)',
  'rgba(217, 119, 6, 0.82)',
  'rgba(100, 116, 139, 0.82)',
  'rgba(124, 58, 237, 0.82)',
  'rgba(225, 29, 72, 0.82)',
]

const LINE_AREA_FILLS = [
  'rgba(37, 99, 235, 0.1)',
  'rgba(79, 70, 229, 0.1)',
  'rgba(13, 148, 136, 0.1)',
  'rgba(5, 150, 105, 0.1)',
  'rgba(217, 119, 6, 0.1)',
  'rgba(100, 116, 139, 0.1)',
  'rgba(124, 58, 237, 0.1)',
  'rgba(225, 29, 72, 0.1)',
]

function buildOptions(chartType, isDark) {
  const tickColor = isDark ? '#a1a1aa' : '#64748b'
  const gridColor = isDark ? 'rgba(255, 255, 255, 0.06)' : '#f1f5f9'
  const legendColor = isDark ? '#d4d4d8' : '#475569'
  const tooltipBg = isDark ? '#18181b' : '#0f172a'
  const tooltipBorder = isDark ? '#27272a' : '#1e293b'

  const options = {
    responsive: true,
    maintainAspectRatio: false,
    plugins: {
      legend: {
        labels: {
          color: legendColor,
          font: { family: 'Inter', size: 11, weight: '500' },
          usePointStyle: true,
          pointStyle: 'circle',
          boxWidth: 10,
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
        bodyFont: { family: 'Inter', size: 11 },
        titleFont: { family: 'Inter', size: 12, weight: 600 },
      },
    },
  }

  if (chartType !== 'pie') {
    const stacked = chartType === 'stacked_bar'
    options.scales = {
      x: {
        stacked,
        border: { display: false },
        ticks: { color: tickColor, font: { family: 'Inter', size: 11 } },
        grid: { color: 'transparent' },
      },
      y: {
        stacked,
        border: { display: false },
        ticks: { color: tickColor, font: { family: 'Inter', size: 11 } },
        grid: { color: gridColor },
      },
    }
  }

  return options
}

function buildDatasets(chart, isDark) {
  const borderBg = isDark ? '#13161b' : '#ffffff'
  return (chart.datasets || []).map((ds, i) => ({
    label: ds.label,
    data: ds.data,
    backgroundColor:
      chart.type === 'pie'
        ? PALETTE.slice(0, ds.data.length)
        : chart.type === 'line'
          ? LINE_AREA_FILLS[i % LINE_AREA_FILLS.length]
          : BAR_FILLS[i % BAR_FILLS.length],
    borderColor: chart.type === 'pie' ? borderBg : PALETTE[i % PALETTE.length],
    borderWidth: chart.type === 'line' ? 2 : chart.type === 'pie' ? 2 : 0,
    borderRadius: chart.type === 'bar' || chart.type === 'stacked_bar' ? 4 : 0,
    tension: 0.35,
    fill: chart.type === 'line',
    pointRadius: 3,
    pointBackgroundColor: PALETTE[i % PALETTE.length],
  }))
}

export default function ChartRenderer({ chart }) {
  const { isDark } = usePortal()

  const data = useMemo(() => ({
    labels: chart.labels || [],
    datasets: buildDatasets(chart, isDark),
  }), [chart, isDark])

  if (chart.type === 'metric') {
    return (
      <div style={{ textAlign: 'center', padding: '18px 12px' }}>
        <div style={{ fontSize: '0.78rem', fontWeight: 600, color: 'var(--text-muted)', marginBottom: 4, textTransform: 'uppercase', letterSpacing: '0.04em' }}>
          {chart.label}
        </div>
        <div className="tabular-nums" style={{ fontSize: '2rem', fontWeight: 700, color: 'var(--text-primary)', letterSpacing: '-0.03em' }}>
          {typeof chart.value === 'number' ? chart.value.toLocaleString() : chart.value}
        </div>
      </div>
    )
  }

  const options = buildOptions(chart.type, isDark)

  if (chart.type === 'pie') {
    return (
      <div style={{ height: 280 }}>
        <Pie data={data} options={options} />
      </div>
    )
  }

  if (chart.type === 'stacked_bar') {
    return (
      <div style={{ height: 280 }}>
        <Bar data={data} options={options} />
      </div>
    )
  }

  if (chart.type === 'line') {
    return (
      <div style={{ height: 280 }}>
        <Line data={data} options={options} />
      </div>
    )
  }

  return (
    <div style={{ height: 280 }}>
      <Bar data={data} options={options} />
    </div>
  )
}
