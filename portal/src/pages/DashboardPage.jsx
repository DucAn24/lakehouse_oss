import { useState, useEffect, useCallback, useMemo, useRef } from 'react'
import { Bar, Chart, Doughnut } from 'react-chartjs-2'
import { dashboardAPI } from '../api'
import { usePortal } from '../context/PortalContext'
import { ClockIcon, CloseIcon, RefreshIcon } from '../components/Icons'
import {
  CHART_COLORS,
  CHART_BG_COLORS,
  fmtNumber,
  fmtCurrency,
  fmtPct,
  baseChartOptions,
  doughnutOptions,
  KpiCard,
  WidgetCard,
  FunnelStages,
  GoldModelStrip,
} from '../components/DashboardWidgets'

const ALL_GOLD_MODELS = [
  'fact_orders',
  'fact_reviews',
  'fact_click_orders',
  'fact_sessions',
  'fact_clickstream_events',
  'fact_click_reviews',
  'dim_date',
  'dim_customer',
  'dim_product',
  'dim_seller',
  'dim_click_customer',
  'dim_click_product',
  'dim_device',
  'dim_traffic_source',
]

const EMPTY_FILTERS = {
  date_from: '',
  date_to: '',
  region: '',
  category: '',
  status_category: '',
  country: '',
  device: '',
  traffic_source: '',
}

export default function DashboardPage() {
  const { isDark, isExecutive } = usePortal()
  const [activeTab, setActiveTab] = useState('overview')
  const [filterMeta, setFilterMeta] = useState(null)
  const [filters, setFilters] = useState(EMPTY_FILTERS)
  const [olistData, setOlistData] = useState(null)
  const [clickData, setClickData] = useState(null)
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState(null)
  const abortRef = useRef(null)

  useEffect(() => {
    const controller = new AbortController()
    dashboardAPI
      .filters({ signal: controller.signal })
      .then((res) => {
        if (!controller.signal.aborted) setFilterMeta(res)
      })
      .catch(() => {})
    return () => controller.abort()
  }, [])

  const olistParams = useMemo(
    () => ({
      date_from: filters.date_from,
      date_to: filters.date_to,
      region: filters.region,
      category: filters.category,
      status_category: filters.status_category,
    }),
    [filters.date_from, filters.date_to, filters.region, filters.category, filters.status_category],
  )

  const clickParams = useMemo(
    () => ({
      date_from: filters.date_from,
      date_to: filters.date_to,
      country: filters.country,
      device: filters.device,
      traffic_source: filters.traffic_source,
    }),
    [filters.date_from, filters.date_to, filters.country, filters.device, filters.traffic_source],
  )

  const loadData = useCallback(async () => {
    abortRef.current?.abort()
    const controller = new AbortController()
    abortRef.current = controller

    setLoading(true)
    setError(null)
    try {
      const needOlist = activeTab === 'overview' || activeTab === 'olist'
      const needClick = activeTab === 'overview' || activeTab === 'clickstream'
      const [olistRes, clickRes] = await Promise.all([
        needOlist ? dashboardAPI.olist(olistParams, { signal: controller.signal }) : Promise.resolve(null),
        needClick ? dashboardAPI.clickstream(clickParams, { signal: controller.signal }) : Promise.resolve(null),
      ])
      if (controller.signal.aborted) return
      if (olistRes) setOlistData(olistRes)
      if (clickRes) setClickData(clickRes)
    } catch (err) {
      if (err?.name === 'AbortError' || controller.signal.aborted) return
      setError(err.message || 'Failed to load Gold layer analytics')
    } finally {
      if (abortRef.current === controller) {
        setLoading(false)
      }
    }
  }, [activeTab, olistParams, clickParams])

  useEffect(() => {
    loadData()
    return () => abortRef.current?.abort()
  }, [loadData])

  const updateFilter = (key, value) => {
    setFilters((prev) => ({
      ...prev,
      [key]: prev[key] === value ? '' : value,
    }))
  }

  const setFieldValue = (key, value) => {
    setFilters((prev) => ({ ...prev, [key]: value }))
  }

  const resetFilters = () => setFilters(EMPTY_FILTERS)

  const activeFilterEntries = Object.entries(filters).filter(([, v]) => v !== '')

  const totalExecMs =
    (olistData?.execution_time_ms || 0) + (clickData?.execution_time_ms || 0)

  const ok = olistData?.kpis || {}
  const ck = clickData?.kpis || {}
  const oq = olistData?.queries || {}
  const cq = clickData?.queries || {}

  const doughnutBorder = isDark ? '#13161b' : '#ffffff'

  // ---- Chart datasets ----
  const olistTrendChart = useMemo(() => {
    const rows = olistData?.monthly_trend || []
    return {
      labels: rows.map((r) => r.period),
      datasets: [
        {
          type: 'bar',
          label: 'Revenue (BRL)',
          data: rows.map((r) => r.revenue),
          backgroundColor: 'rgba(37, 99, 235, 0.82)',
          borderRadius: 4,
          borderWidth: 0,
          yAxisID: 'y',
        },
        {
          type: 'line',
          label: 'Orders',
          data: rows.map((r) => r.orders),
          borderColor: '#4f46e5',
          backgroundColor: 'rgba(79, 70, 229, 0.08)',
          borderWidth: 2,
          pointRadius: 2.5,
          tension: 0.35,
          yAxisID: 'y1',
        },
      ],
    }
  }, [olistData])

  const olistCategoryChart = useMemo(() => {
    const rows = olistData?.top_categories || []
    return {
      labels: rows.map((r) => r.category),
      datasets: [
        {
          label: 'Revenue (BRL)',
          data: rows.map((r) => r.revenue),
          backgroundColor: CHART_BG_COLORS,
          borderWidth: 0,
          borderRadius: 4,
        },
      ],
    }
  }, [olistData])

  const olistRegionChart = useMemo(() => {
    const rows = olistData?.by_region || []
    return {
      labels: rows.map((r) => r.region),
      datasets: [
        {
          label: 'Revenue (BRL)',
          data: rows.map((r) => r.revenue),
          backgroundColor: 'rgba(13, 148, 136, 0.82)',
          borderWidth: 0,
          borderRadius: 4,
        },
      ],
    }
  }, [olistData])

  const olistStateChart = useMemo(() => {
    const rows = olistData?.by_state || []
    return {
      labels: rows.map((r) => r.state),
      datasets: [
        {
          label: 'Revenue (BRL)',
          data: rows.map((r) => r.revenue),
          backgroundColor: 'rgba(79, 70, 229, 0.82)',
          borderWidth: 0,
          borderRadius: 4,
        },
      ],
    }
  }, [olistData])

  const olistPaymentChart = useMemo(() => {
    const rows = olistData?.payment_mix || []
    return {
      labels: rows.map((r) => r.payment_type),
      datasets: [
        {
          data: rows.map((r) => r.revenue),
          backgroundColor: CHART_COLORS.slice(0, rows.length),
          borderColor: doughnutBorder,
          borderWidth: 2,
        },
      ],
    }
  }, [olistData, doughnutBorder])

  const olistWeekdayChart = useMemo(() => {
    const rows = olistData?.weekday_pattern || []
    return {
      labels: rows.map((r) => r.day_name),
      datasets: [
        {
          label: 'Orders',
          data: rows.map((r) => r.orders),
          backgroundColor: rows.map((r) =>
            r.is_weekend ? 'rgba(217, 119, 6, 0.82)' : 'rgba(37, 99, 235, 0.82)',
          ),
          borderWidth: 0,
          borderRadius: 4,
        },
      ],
    }
  }, [olistData])

  const olistReviewDistChart = useMemo(() => {
    const rows = olistData?.review_distribution || []
    const scorePalette = {
      1: 'rgba(220, 38, 38, 0.82)',
      2: 'rgba(234, 88, 12, 0.82)',
      3: 'rgba(217, 119, 6, 0.82)',
      4: 'rgba(37, 99, 235, 0.82)',
      5: 'rgba(5, 150, 105, 0.82)',
    }
    return {
      labels: rows.map((r) => `${r.review_score} ★`),
      datasets: [
        {
          label: 'Reviews',
          data: rows.map((r) => r.review_count),
          backgroundColor: rows.map((r) => scorePalette[r.review_score] || 'rgba(37, 99, 235, 0.82)'),
          borderWidth: 0,
          borderRadius: 4,
        },
      ],
    }
  }, [olistData])

  const clickTrendChart = useMemo(() => {
    const rows = clickData?.revenue_trend || []
    return {
      labels: rows.map((r) => r.period),
      datasets: [
        {
          type: 'bar',
          label: 'Revenue (USD)',
          data: rows.map((r) => r.revenue_usd),
          backgroundColor: 'rgba(5, 150, 105, 0.82)',
          borderWidth: 0,
          borderRadius: 4,
          yAxisID: 'y',
        },
        {
          type: 'line',
          label: 'Sessions',
          data: rows.map((r) => r.sessions),
          borderColor: '#2563eb',
          backgroundColor: 'rgba(37, 99, 235, 0.08)',
          borderWidth: 2,
          pointRadius: 2.5,
          tension: 0.35,
          yAxisID: 'y1',
        },
      ],
    }
  }, [clickData])

  const clickDeviceChart = useMemo(() => {
    const rows = clickData?.by_device || []
    return {
      labels: rows.map((r) => r.device),
      datasets: [
        {
          data: rows.map((r) => r.revenue_usd),
          backgroundColor: CHART_COLORS.slice(0, rows.length),
          borderColor: doughnutBorder,
          borderWidth: 2,
        },
      ],
    }
  }, [clickData, doughnutBorder])

  const clickTrafficChart = useMemo(() => {
    const rows = clickData?.by_traffic_source || []
    return {
      labels: rows.map((r) => r.traffic_source),
      datasets: [
        {
          label: 'Revenue (USD)',
          data: rows.map((r) => r.revenue_usd),
          backgroundColor: 'rgba(37, 99, 235, 0.82)',
          borderWidth: 0,
          borderRadius: 4,
        },
      ],
    }
  }, [clickData])

  const clickCountryChart = useMemo(() => {
    const rows = clickData?.by_country || []
    return {
      labels: rows.map((r) => r.country),
      datasets: [
        {
          label: 'Revenue (USD)',
          data: rows.map((r) => r.revenue_usd),
          backgroundColor: CHART_BG_COLORS,
          borderWidth: 0,
          borderRadius: 4,
        },
      ],
    }
  }, [clickData])

  const clickAgeChart = useMemo(() => {
    const rows = clickData?.customer_segments || []
    return {
      labels: rows.map((r) => r.age_group),
      datasets: [
        {
          label: 'Revenue (USD)',
          data: rows.map((r) => r.revenue_usd),
          backgroundColor: 'rgba(79, 70, 229, 0.82)',
          borderWidth: 0,
          borderRadius: 4,
        },
      ],
    }
  }, [clickData])

  const clickSentimentChart = useMemo(() => {
    const rows = clickData?.sentiment_breakdown || []
    const toneColor = (s) => {
      if (s === 'POSITIVE') return '#059669'
      if (s === 'NEGATIVE') return '#dc2626'
      if (s === 'NEUTRAL') return '#d97706'
      return '#64748b'
    }
    return {
      labels: rows.map((r) => r.sentiment),
      datasets: [
        {
          data: rows.map((r) => r.review_count),
          backgroundColor: rows.map((r) => toneColor(r.sentiment)),
          borderColor: doughnutBorder,
          borderWidth: 2,
        },
      ],
    }
  }, [clickData, doughnutBorder])

  const activeModels =
    activeTab === 'olist'
      ? olistData?.models_used || []
      : activeTab === 'clickstream'
        ? clickData?.models_used || []
        : ALL_GOLD_MODELS

  return (
    <div className="dashboard-page animate-fade-in">
      {/* Header */}
      <div className="dashboard-topbar">
        <div className="page-header" style={{ marginBottom: 0 }}>
          <h1>{isExecutive ? 'Executive Overview' : 'Gold Layer Analytics'}</h1>
          <p>
            {isExecutive ? (
              'Consolidated marketplace GMV, storefront revenue, fulfillment SLA, and conversion performance.'
            ) : (
              <>
                Interactive BI over <code className="page-header-code">lakehouse.gold.*</code> Kimball Star Schema on Apache Iceberg &amp; Trino
              </>
            )}
          </p>
        </div>
        <div className="dashboard-topbar-right">
          {!isExecutive && totalExecMs > 0 && !loading && (
            <span className="dashboard-exec-pill" title="Trino Gold query latency">
              <ClockIcon size={13} />
              <span className="tabular-nums">{totalExecMs} ms</span>
            </span>
          )}
          <button type="button" className="btn" onClick={() => loadData()} disabled={loading}>
            <RefreshIcon size={14} />
            <span>{loading ? 'Refreshing…' : 'Refresh'}</span>
          </button>
        </div>
      </div>

      {/* Domain Switcher Tabs */}
      <div className="dashboard-tabs-row">
        <div className="segmented-tabs">
          <button
            type="button"
            className={`layer-tab${activeTab === 'overview' ? ' active' : ''}`}
            onClick={() => setActiveTab('overview')}
          >
            Executive Overview
          </button>
          <button
            type="button"
            className={`layer-tab${activeTab === 'olist' ? ' active' : ''}`}
            onClick={() => setActiveTab('olist')}
          >
            Olist Marketplace (BRL)
          </button>
          <button
            type="button"
            className={`layer-tab${activeTab === 'clickstream' ? ' active' : ''}`}
            onClick={() => setActiveTab('clickstream')}
          >
            Clickstream &amp; Funnel (USD)
          </button>
        </div>
      </div>

      {/* Gold Star Schema Model Strip (Analyst view only) */}
      {!isExecutive && <GoldModelStrip models={activeModels} />}

      {/* Interactive Cross-Filter Bar */}
      <div className="dashboard-filter-bar surface-card">
        <div className="filter-group">
          <label htmlFor="dash-date-from">From Date</label>
          <input
            id="dash-date-from"
            type="date"
            value={filters.date_from}
            min={filterMeta?.date_bounds?.min_date || undefined}
            max={filterMeta?.date_bounds?.max_date || undefined}
            onChange={(e) => setFieldValue('date_from', e.target.value)}
          />
        </div>
        <div className="filter-group">
          <label htmlFor="dash-date-to">To Date</label>
          <input
            id="dash-date-to"
            type="date"
            value={filters.date_to}
            min={filterMeta?.date_bounds?.min_date || undefined}
            max={filterMeta?.date_bounds?.max_date || undefined}
            onChange={(e) => setFieldValue('date_to', e.target.value)}
          />
        </div>

        {(activeTab === 'overview' || activeTab === 'olist') && (
          <>
            <div className="filter-group">
              <label htmlFor="dash-region">Olist Region</label>
              <select
                id="dash-region"
                value={filters.region}
                onChange={(e) => setFieldValue('region', e.target.value)}
              >
                <option value="">All Regions</option>
                {(filterMeta?.olist?.regions || []).map((r) => (
                  <option key={r} value={r}>
                    {r}
                  </option>
                ))}
              </select>
            </div>
            <div className="filter-group">
              <label htmlFor="dash-category">Product Category</label>
              <select
                id="dash-category"
                value={filters.category}
                onChange={(e) => setFieldValue('category', e.target.value)}
              >
                <option value="">All Categories</option>
                {(filterMeta?.olist?.categories || []).map((c) => (
                  <option key={c} value={c}>
                    {c}
                  </option>
                ))}
              </select>
            </div>
            {activeTab === 'olist' && (
              <div className="filter-group">
                <label htmlFor="dash-status">Order Status</label>
                <select
                  id="dash-status"
                  value={filters.status_category}
                  onChange={(e) => setFieldValue('status_category', e.target.value)}
                >
                  <option value="">All Statuses</option>
                  {(filterMeta?.olist?.statuses || []).map((s) => (
                    <option key={s} value={s}>
                      {s}
                    </option>
                  ))}
                </select>
              </div>
            )}
          </>
        )}

        {(activeTab === 'overview' || activeTab === 'clickstream') && (
          <>
            <div className="filter-group">
              <label htmlFor="dash-country">Clickstream Country</label>
              <select
                id="dash-country"
                value={filters.country}
                onChange={(e) => setFieldValue('country', e.target.value)}
              >
                <option value="">All Countries</option>
                {(filterMeta?.clickstream?.countries || []).map((c) => (
                  <option key={c} value={c}>
                    {c}
                  </option>
                ))}
              </select>
            </div>
            <div className="filter-group">
              <label htmlFor="dash-device">Device</label>
              <select
                id="dash-device"
                value={filters.device}
                onChange={(e) => setFieldValue('device', e.target.value)}
              >
                <option value="">All Devices</option>
                {(filterMeta?.clickstream?.devices || []).map((d) => (
                  <option key={d} value={d}>
                    {d}
                  </option>
                ))}
              </select>
            </div>
            {activeTab === 'clickstream' && (
              <div className="filter-group">
                <label htmlFor="dash-source">Traffic Source</label>
                <select
                  id="dash-source"
                  value={filters.traffic_source}
                  onChange={(e) => setFieldValue('traffic_source', e.target.value)}
                >
                  <option value="">All Sources</option>
                  {(filterMeta?.clickstream?.traffic_sources || []).map((s) => (
                    <option key={s} value={s}>
                      {s}
                    </option>
                  ))}
                </select>
              </div>
            )}
          </>
        )}

        {activeFilterEntries.length > 0 && (
          <button type="button" className="btn filter-reset-btn" onClick={resetFilters}>
            <CloseIcon size={13} />
            <span>Clear ({activeFilterEntries.length})</span>
          </button>
        )}
      </div>

      {/* Active filter pills */}
      {activeFilterEntries.length > 0 && (
        <div className="active-filters-row">
          {activeFilterEntries.map(([k, v]) => (
            <button
              key={k}
              type="button"
              className="active-filter-chip"
              onClick={() => setFieldValue(k, '')}
            >
              <span>{k.replace('_', ' ')}:</span> <strong>{v}</strong> <CloseIcon size={12} />
            </button>
          ))}
        </div>
      )}

      {/* Error banner */}
      {error && (
        <div
          className="detail-card surface-card"
          style={{ borderLeft: '3px solid var(--accent-red)' }}
        >
          <h3 style={{ color: 'var(--accent-red)', marginBottom: 6 }}>
            Gold Layer Query Unavailable
          </h3>
          <p style={{ color: 'var(--text-secondary)', fontSize: '0.86rem' }}>{error}</p>
        </div>
      )}

      {loading && (
        (activeTab === 'olist' && !olistData) ||
        (activeTab === 'clickstream' && !clickData) ||
        (activeTab === 'overview' && !olistData && !clickData)
      ) ? (
        <div className="loading-container">
          <div className="spinner" />
          <span>Loading analytics…</span>
        </div>
      ) : (
        <>
          {/* ==================== TAB 1: EXECUTIVE OVERVIEW ==================== */}
          {activeTab === 'overview' && (
            <div className="dashboard-section">
              <div className="dashboard-kpi-grid">
                <KpiCard
                  label="Olist Marketplace GMV"
                  value={fmtCurrency(ok.total_revenue, 'BRL', true)}
                  sub={`${fmtNumber(ok.total_orders)} orders · AOV ${fmtCurrency(ok.avg_order_value, 'BRL')}`}
                  badge="BRL"
                  accent="cyan"
                />
                <KpiCard
                  label="Olist Customers & Sellers"
                  value={fmtNumber(ok.unique_customers)}
                  sub={`${fmtNumber(ok.active_sellers)} active sellers · ${fmtNumber(ok.items_sold)} items`}
                  accent="violet"
                />
                <KpiCard
                  label="Olist Review & SLA"
                  value={`${fmtNumber(ok.avg_review_score, 2)} / 5`}
                  sub={`${fmtNumber(ok.avg_delivery_days, 1)}d avg delivery · ${fmtPct(ok.late_delivery_pct)} late`}
                  badge={`${fmtPct(ok.positive_review_pct, 0)} positive`}
                  badgeTone="good"
                  accent="amber"
                />
                <KpiCard
                  label="Storefront Revenue"
                  value={fmtCurrency(ck.total_revenue_usd, 'USD', true)}
                  sub={`${fmtNumber(ck.total_orders)} orders · AOV ${fmtCurrency(ck.avg_order_value_usd, 'USD')}`}
                  badge="USD"
                  accent="green"
                />
                <KpiCard
                  label="Sessions & Event Stream"
                  value={fmtNumber(ck.total_sessions)}
                  sub={`${fmtNumber(ck.total_events)} events · ${fmtNumber(ck.paying_customers)} buyers`}
                  badge={`${fmtPct(ck.session_to_order_pct)} conv`}
                  badgeTone="info"
                  accent="cyan"
                />
                <KpiCard
                  label="Storefront Rating & Sentiment"
                  value={`${fmtNumber(ck.avg_rating, 2)} / 5`}
                  sub={`${fmtNumber(ck.total_reviews)} product reviews · ${fmtPct(ck.avg_discount_pct)} avg disc`}
                  badge={`${fmtPct(ck.positive_sentiment_pct, 0)} positive`}
                  badgeTone="good"
                  accent="violet"
                />
              </div>

              <div className="dashboard-grid">
                <WidgetCard
                  title="Olist Monthly Revenue & Order Trend"
                  subtitle={isExecutive ? 'Monthly GMV (BRL) vs completed order volume' : 'GMV (BRL) vs distinct orders across dim_date.year_month'}
                  models={['fact_orders', 'dim_date']}
                  sql={oq.monthly_trend}
                >
                  <div className="chart-box">
                    <Chart
                      type="bar"
                      data={olistTrendChart}
                      options={baseChartOptions({ dualAxis: true, showLegend: true, isDark })}
                    />
                  </div>
                </WidgetCard>

                <WidgetCard
                  title="Clickstream Conversion Funnel"
                  subtitle={isExecutive ? 'Customer journey progression from session to purchase' : 'Session progression across fact_clickstream_events stages'}
                  models={['fact_clickstream_events', 'fact_sessions']}
                  sql={cq.funnel}
                >
                  <FunnelStages stages={clickData?.funnel || []} />
                </WidgetCard>

                <WidgetCard
                  title="Top Olist Product Categories"
                  subtitle="Click any bar to cross-filter by category"
                  models={['fact_orders', 'dim_product']}
                  sql={oq.top_categories}
                >
                  <div className="chart-box">
                    <Bar
                      data={olistCategoryChart}
                      options={baseChartOptions({
                        horizontal: true,
                        isDark,
                        onBarClick: (val) => updateFilter('category', val),
                      })}
                    />
                  </div>
                </WidgetCard>

                <WidgetCard
                  title="Clickstream Revenue by Country"
                  subtitle="Click any bar to cross-filter by country"
                  models={['fact_click_orders', 'dim_click_customer']}
                  sql={cq.by_country}
                >
                  <div className="chart-box">
                    <Bar
                      data={clickCountryChart}
                      options={baseChartOptions({
                        horizontal: true,
                        isDark,
                        onBarClick: (val) => updateFilter('country', val),
                      })}
                    />
                  </div>
                </WidgetCard>
              </div>
            </div>
          )}

          {/* ==================== TAB 2: OLIST MARKETPLACE ==================== */}
          {activeTab === 'olist' && (
            <div className="dashboard-section">
              <div className="dashboard-kpi-grid">
                <KpiCard
                  label="Total GMV (BRL)"
                  value={fmtCurrency(ok.total_revenue, 'BRL', true)}
                  sub={`Merchandise ${fmtCurrency(ok.merchandise_value, 'BRL', true)} + Freight ${fmtCurrency(ok.freight_total, 'BRL', true)}`}
                  accent="cyan"
                />
                <KpiCard
                  label="Orders & Items"
                  value={fmtNumber(ok.total_orders)}
                  sub={`${fmtNumber(ok.items_sold)} order items sold`}
                  accent="violet"
                />
                <KpiCard
                  label="Avg Order Value"
                  value={fmtCurrency(ok.avg_order_value, 'BRL')}
                  sub="Per distinct Olist order"
                  accent="green"
                />
                <KpiCard
                  label="Customers & Sellers"
                  value={fmtNumber(ok.unique_customers)}
                  sub={`${fmtNumber(ok.active_sellers)} active marketplace sellers`}
                  accent="cyan"
                />
                <KpiCard
                  label="Avg Delivery Time"
                  value={`${fmtNumber(ok.avg_delivery_days, 1)} days`}
                  sub="Purchase to customer delivery"
                  badge={`${fmtPct(ok.late_delivery_pct)} late`}
                  badgeTone={Number(ok.late_delivery_pct) > 10 ? 'warn' : 'good'}
                  accent="amber"
                />
                <KpiCard
                  label="Customer Review Score"
                  value={`${fmtNumber(ok.avg_review_score, 2)} / 5.0`}
                  sub={`${fmtNumber(ok.total_reviews)} reviews · ${fmtNumber(ok.avg_response_hours, 1)}h avg reply`}
                  badge={`${fmtPct(ok.positive_review_pct)} positive`}
                  badgeTone="good"
                  accent="green"
                />
              </div>

              <div className="dashboard-grid">
                <WidgetCard
                  title="Monthly Revenue & Order Volume"
                  subtitle="Olist GMV (BRL) and order volume by calendar year-month"
                  models={['fact_orders', 'dim_date']}
                  sql={oq.monthly_trend}
                  span={2}
                >
                  <div className="chart-box-lg">
                    <Chart
                      type="bar"
                      data={olistTrendChart}
                      options={baseChartOptions({ dualAxis: true, showLegend: true, isDark })}
                    />
                  </div>
                </WidgetCard>

                <WidgetCard
                  title="Top 10 Product Categories"
                  subtitle="Click bar to cross-filter by category"
                  models={['fact_orders', 'dim_product']}
                  sql={oq.top_categories}
                >
                  <div className="chart-box">
                    <Bar
                      data={olistCategoryChart}
                      options={baseChartOptions({
                        horizontal: true,
                        isDark,
                        onBarClick: (val) => updateFilter('category', val),
                      })}
                    />
                  </div>
                </WidgetCard>

                <WidgetCard
                  title="Revenue by Brazilian Region"
                  subtitle="Click bar to cross-filter by region"
                  models={['fact_orders', 'dim_customer']}
                  sql={oq.by_region}
                >
                  <div className="chart-box">
                    <Bar
                      data={olistRegionChart}
                      options={baseChartOptions({
                        isDark,
                        onBarClick: (val) => updateFilter('region', val),
                      })}
                    />
                  </div>
                </WidgetCard>

                <WidgetCard
                  title="Top 10 States by Revenue"
                  subtitle="Customer state breakdown"
                  models={['fact_orders', 'dim_customer']}
                  sql={oq.by_state}
                >
                  <div className="chart-box">
                    <Bar data={olistStateChart} options={baseChartOptions({ horizontal: true, isDark })} />
                  </div>
                </WidgetCard>

                <WidgetCard
                  title="Primary Payment Method Share"
                  subtitle="GMV split by payment instrument"
                  models={['fact_orders']}
                  sql={oq.payment_mix}
                >
                  <div className="chart-box">
                    <Doughnut data={olistPaymentChart} options={doughnutOptions({ isDark })} />
                  </div>
                </WidgetCard>

                <WidgetCard
                  title="Orders by Day of Week"
                  subtitle="Weekday (blue) vs weekend (amber) demand"
                  models={['fact_orders', 'dim_date']}
                  sql={oq.weekday_pattern}
                >
                  <div className="chart-box">
                    <Bar data={olistWeekdayChart} options={baseChartOptions({ isDark })} />
                  </div>
                </WidgetCard>

                <WidgetCard
                  title="Review Score Distribution (1–5)"
                  subtitle="Order review ratings across verified deliveries"
                  models={['fact_reviews', 'dim_customer']}
                  sql={oq.review_distribution}
                >
                  <div className="chart-box">
                    <Bar data={olistReviewDistChart} options={baseChartOptions({ isDark })} />
                  </div>
                </WidgetCard>

                <WidgetCard
                  title="Top 10 Marketplace Sellers"
                  subtitle="Seller performance & fulfillment SLA"
                  models={['fact_orders', 'dim_seller']}
                  sql={oq.top_sellers}
                >
                  <div className="sample-table-wrapper">
                    <table className="sample-table">
                      <thead>
                        <tr>
                          <th>Seller</th>
                          <th>Location</th>
                          <th>Region</th>
                          <th>Orders</th>
                          <th>Revenue</th>
                          <th>Avg Delivery</th>
                        </tr>
                      </thead>
                      <tbody>
                        {(olistData?.top_sellers || []).map((s) => (
                          <tr key={s.seller_id}>
                            <td title={s.seller_id} style={{ fontFamily: 'var(--font-mono)' }}>
                              {String(s.seller_id).slice(0, 10)}…
                            </td>
                            <td>
                              {s.seller_city}, {s.seller_state}
                            </td>
                            <td>{s.seller_region}</td>
                            <td>{fmtNumber(s.orders)}</td>
                            <td style={{ color: 'var(--text-primary)', fontWeight: 600 }}>
                              {fmtCurrency(s.revenue, 'BRL')}
                            </td>
                            <td>{fmtNumber(s.avg_delivery_days, 1)}d</td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                </WidgetCard>

                <WidgetCard
                  title="Product Size & Weight Band Matrix"
                  subtitle="Dimensional bands with average freight cost"
                  models={['fact_orders', 'dim_product']}
                  sql={oq.product_bands}
                >
                  <div className="sample-table-wrapper">
                    <table className="sample-table">
                      <thead>
                        <tr>
                          <th>Size Band</th>
                          <th>Weight Band</th>
                          <th>Items Sold</th>
                          <th>Avg Freight</th>
                          <th>Revenue</th>
                        </tr>
                      </thead>
                      <tbody>
                        {(olistData?.product_bands || []).map((b, i) => (
                          <tr key={`${b.size_category}-${b.weight_category}-${i}`}>
                            <td>{b.size_category}</td>
                            <td>{b.weight_category}</td>
                            <td>{fmtNumber(b.items_sold)}</td>
                            <td>{fmtCurrency(b.avg_freight, 'BRL')}</td>
                            <td style={{ color: 'var(--text-primary)', fontWeight: 600 }}>
                              {fmtCurrency(b.revenue, 'BRL')}
                            </td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                </WidgetCard>

                <WidgetCard
                  title="Category Review Sentiment Leaderboard"
                  subtitle="Customer satisfaction scores by product category"
                  models={['fact_reviews', 'fact_orders', 'dim_product']}
                  sql={oq.category_reviews}
                  span={2}
                >
                  <div className="sample-table-wrapper">
                    <table className="sample-table">
                      <thead>
                        <tr>
                          <th>Product Category</th>
                          <th>Reviews</th>
                          <th>Avg Score</th>
                          <th>Positive Rate</th>
                        </tr>
                      </thead>
                      <tbody>
                        {(olistData?.category_reviews || []).map((c) => (
                          <tr key={c.category}>
                            <td style={{ color: 'var(--text-primary)', fontWeight: 500 }}>{c.category}</td>
                            <td>{fmtNumber(c.total_reviews)}</td>
                            <td>{fmtNumber(c.avg_score, 2)} / 5</td>
                            <td>
                              <span
                                className={`dq-badge ${Number(c.positive_rate_pct) >= 75 ? 'good' : 'warn'}`}
                              >
                                {fmtPct(c.positive_rate_pct, 1)}
                              </span>
                            </td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                </WidgetCard>
              </div>
            </div>
          )}

          {/* ==================== TAB 3: CLICKSTREAM & FUNNEL ==================== */}
          {activeTab === 'clickstream' && (
            <div className="dashboard-section">
              <div className="dashboard-kpi-grid">
                <KpiCard
                  label="Storefront Revenue (USD)"
                  value={fmtCurrency(ck.total_revenue_usd, 'USD', true)}
                  sub={`Subtotal ${fmtCurrency(ck.subtotal_usd, 'USD', true)} · Avg disc ${fmtPct(ck.avg_discount_pct)}`}
                  accent="green"
                />
                <KpiCard
                  label="Web Sessions"
                  value={fmtNumber(ck.total_sessions)}
                  sub={`${fmtNumber(ck.total_events)} clickstream events tracked`}
                  accent="cyan"
                />
                <KpiCard
                  label="Clickstream Orders"
                  value={fmtNumber(ck.total_orders)}
                  sub={`AOV ${fmtCurrency(ck.avg_order_value_usd, 'USD')}`}
                  badge={`${fmtPct(ck.session_to_order_pct)} session conv`}
                  badgeTone="info"
                  accent="violet"
                />
                <KpiCard
                  label="Visitors & Buyers"
                  value={fmtNumber(ck.active_visitors)}
                  sub={`${fmtNumber(ck.paying_customers)} paying customers`}
                  badge={`${fmtPct(ck.marketing_opt_in_pct, 0)} opt-in`}
                  badgeTone="good"
                  accent="cyan"
                />
                <KpiCard
                  label="Product Reviews"
                  value={`${fmtNumber(ck.avg_rating, 2)} / 5.0`}
                  sub={`${fmtNumber(ck.total_reviews)} verified product reviews`}
                  badge={`${fmtPct(ck.positive_sentiment_pct, 0)} positive`}
                  badgeTone="good"
                  accent="amber"
                />
              </div>

              <div className="dashboard-grid">
                <WidgetCard
                  title="Session-to-Purchase Conversion Funnel"
                  subtitle="Event funnel progression across storefront sessions"
                  models={['fact_clickstream_events', 'fact_sessions']}
                  sql={cq.funnel}
                >
                  <FunnelStages stages={clickData?.funnel || []} />
                </WidgetCard>

                <WidgetCard
                  title="Monthly Storefront Revenue & Sessions"
                  subtitle="Revenue (USD) vs session traffic over time"
                  models={['fact_click_orders', 'fact_sessions', 'dim_date']}
                  sql={cq.revenue_trend}
                >
                  <div className="chart-box">
                    <Chart
                      type="bar"
                      data={clickTrendChart}
                      options={baseChartOptions({ dualAxis: true, showLegend: true, isDark })}
                    />
                  </div>
                </WidgetCard>

                <WidgetCard
                  title="Traffic Source Attribution"
                  subtitle="Click bar to filter by acquisition channel"
                  models={['fact_click_orders', 'fact_sessions', 'dim_traffic_source']}
                  sql={cq.by_traffic_source}
                >
                  <div className="chart-box">
                    <Bar
                      data={clickTrafficChart}
                      options={baseChartOptions({
                        horizontal: true,
                        isDark,
                        onBarClick: (val) => updateFilter('traffic_source', val),
                      })}
                    />
                  </div>
                </WidgetCard>

                <WidgetCard
                  title="Revenue Share by Device"
                  subtitle="Cross-device storefront revenue distribution"
                  models={['fact_click_orders', 'fact_sessions', 'dim_device']}
                  sql={cq.by_device}
                >
                  <div className="chart-box">
                    <Doughnut data={clickDeviceChart} options={doughnutOptions({ isDark })} />
                  </div>
                </WidgetCard>

                <WidgetCard
                  title="Top Countries by Revenue"
                  subtitle="Click bar to filter by customer geography"
                  models={['fact_click_orders', 'dim_click_customer']}
                  sql={cq.by_country}
                >
                  <div className="chart-box">
                    <Bar
                      data={clickCountryChart}
                      options={baseChartOptions({
                        horizontal: true,
                        isDark,
                        onBarClick: (val) => updateFilter('country', val),
                      })}
                    />
                  </div>
                </WidgetCard>

                <WidgetCard
                  title="Revenue by Customer Age Segment"
                  subtitle="Demographic cohorts by age group"
                  models={['fact_click_orders', 'dim_click_customer']}
                  sql={cq.customer_segments}
                >
                  <div className="chart-box">
                    <Bar data={clickAgeChart} options={baseChartOptions({ isDark })} />
                  </div>
                </WidgetCard>

                <WidgetCard
                  title="Review Sentiment Breakdown"
                  subtitle="NLP sentiment classification of product reviews"
                  models={['fact_click_reviews', 'dim_date']}
                  sql={cq.sentiment_breakdown}
                >
                  <div className="chart-box">
                    <Doughnut data={clickSentimentChart} options={doughnutOptions({ isDark })} />
                  </div>
                </WidgetCard>

                <WidgetCard
                  title="Channel & Device Conversion Matrix"
                  subtitle="Sessions, orders, and conversion rates by source"
                  models={['fact_sessions', 'fact_click_orders', 'dim_traffic_source']}
                  sql={cq.by_traffic_source}
                >
                  <div className="sample-table-wrapper">
                    <table className="sample-table">
                      <thead>
                        <tr>
                          <th>Traffic Source</th>
                          <th>Sessions</th>
                          <th>Orders</th>
                          <th>Conv. Rate</th>
                          <th>Revenue (USD)</th>
                        </tr>
                      </thead>
                      <tbody>
                        {(clickData?.by_traffic_source || []).map((row) => (
                          <tr
                            key={row.traffic_source}
                            style={{ cursor: 'pointer' }}
                            onClick={() => updateFilter('traffic_source', row.traffic_source)}
                          >
                            <td style={{ color: 'var(--text-primary)', fontWeight: 500 }}>
                              {row.traffic_source}
                            </td>
                            <td>{fmtNumber(row.sessions)}</td>
                            <td>{fmtNumber(row.orders)}</td>
                            <td>
                              <span className="dq-badge good">
                                {fmtPct(row.conversion_pct, 2)}
                              </span>
                            </td>
                            <td style={{ color: 'var(--text-primary)', fontWeight: 600 }}>
                              {fmtCurrency(row.revenue_usd, 'USD')}
                            </td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                </WidgetCard>

                <WidgetCard
                  title="Clickstream Product Performance & Unit Economics"
                  subtitle="Catalog pricing, gross margin, funnel engagement, and ratings"
                  models={['dim_click_product', 'fact_clickstream_events', 'fact_click_reviews']}
                  sql={cq.top_products}
                  span={2}
                >
                  <div className="sample-table-wrapper">
                    <table className="sample-table">
                      <thead>
                        <tr>
                          <th>Product</th>
                          <th>Category</th>
                          <th>Price</th>
                          <th>Unit Margin</th>
                          <th>Margin %</th>
                          <th>Views</th>
                          <th>Cart Adds</th>
                          <th>Units Sold</th>
                          <th>Rating</th>
                        </tr>
                      </thead>
                      <tbody>
                        {(clickData?.top_products || []).map((p) => (
                          <tr key={p.product_name}>
                            <td style={{ color: 'var(--text-primary)', fontWeight: 500 }}>
                              {p.product_name}
                            </td>
                            <td>{p.product_category}</td>
                            <td>{fmtCurrency(p.price_usd, 'USD')}</td>
                            <td style={{ color: 'var(--accent-green)', fontWeight: 600 }}>
                              {fmtCurrency(p.margin_usd, 'USD')}
                            </td>
                            <td>{fmtPct(p.margin_pct, 1)}</td>
                            <td>{fmtNumber(p.page_views)}</td>
                            <td>{fmtNumber(p.cart_adds)}</td>
                            <td>{fmtNumber(p.units_purchased)}</td>
                            <td>
                              {p.review_count > 0
                                ? `${fmtNumber(p.avg_rating, 2)} / 5 (${p.review_count})`
                                : '—'}
                            </td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                </WidgetCard>
              </div>
            </div>
          )}
        </>
      )}
    </div>
  )
}
