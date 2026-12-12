import { NavLink, useLocation } from 'react-router-dom'
import { useEffect, useState } from 'react'
import { catalogAPI } from '../api'
import { usePortal } from '../context/PortalContext'
import {
  BrandLogoIcon,
  CatalogIcon,
  DashboardIcon,
  LineageIcon,
  SparklesIcon,
  SqlIcon,
} from './Icons'

export default function Sidebar() {
  const [stats, setStats] = useState(null)
  const location = useLocation()
  const { sidebarOpen, setSidebarOpen } = usePortal()

  useEffect(() => {
    catalogAPI.stats().then(setStats).catch(() => {})
  }, [])

  return (
    <>
      <div
        className={`sidebar-backdrop${sidebarOpen ? ' open' : ''}`}
        onClick={() => setSidebarOpen(false)}
        aria-hidden="true"
      />
      <aside className={`sidebar${sidebarOpen ? ' open' : ''}`}>
        <div className="sidebar-brand">
          <div className="sidebar-brand-mark">
            <BrandLogoIcon size={17} />
          </div>
          <div className="sidebar-brand-text">
            <span className="sidebar-brand-title">Lakehouse</span>
            <span className="sidebar-brand-sub">Enterprise Data Platform</span>
          </div>
        </div>

        <nav className="sidebar-nav" aria-label="Main navigation">
          <div className="sidebar-section">
            <div className="sidebar-section-label">Insights</div>
            <NavLink
              to="/dashboard"
              className={({ isActive }) => `sidebar-link${isActive ? ' active' : ''}`}
            >
              <DashboardIcon />
              <span>Executive Overview</span>
            </NavLink>
            <NavLink
              to="/chat"
              className={({ isActive }) => `sidebar-link${isActive ? ' active' : ''}`}
            >
              <SparklesIcon />
              <span>AI Analyst</span>
            </NavLink>
          </div>

          <div className="sidebar-section">
            <div className="sidebar-section-label">Data Workspace</div>
            <NavLink
              to="/catalog"
              className={({ isActive }) =>
                `sidebar-link${isActive || location.pathname.startsWith('/catalog') ? ' active' : ''}`
              }
            >
              <CatalogIcon />
              <span>Data Catalog</span>
            </NavLink>
            <NavLink
              to="/lineage"
              className={({ isActive }) => `sidebar-link${isActive ? ' active' : ''}`}
            >
              <LineageIcon />
              <span>Data Lineage</span>
            </NavLink>
            <NavLink
              to="/sql"
              className={({ isActive }) => `sidebar-link${isActive ? ' active' : ''}`}
            >
              <SqlIcon />
              <span>SQL Workbench</span>
            </NavLink>
          </div>
        </nav>

        <div className="sidebar-footer">
          <div className="sidebar-status-row">
            <span className="status-dot-wrap">
              <span className="status-dot" />
              <span>Catalog Inventory</span>
            </span>
            <span className="tabular-nums">{stats?.total_tables ?? '—'}</span>
          </div>
          {stats?.layers && (
            <div className="sidebar-stats">
              {Object.entries(stats.layers).map(([layer, count]) => (
                <div className="sidebar-stat" key={layer}>
                  <span className="sidebar-stat-label">
                    <span className={`layer-mini-dot ${layer}`} />
                    {layer}
                  </span>
                  <span className="sidebar-stat-value">{count}</span>
                </div>
              ))}
            </div>
          )}
        </div>
      </aside>
    </>
  )
}
