import { useEffect } from 'react'
import { useLocation, useNavigate } from 'react-router-dom'
import { usePortal } from '../context/PortalContext'
import {
  BriefcaseIcon,
  MenuIcon,
  MoonIcon,
  SearchIcon,
  SunIcon,
  TerminalIcon,
} from './Icons'

function resolveBreadcrumbs(pathname) {
  if (pathname.startsWith('/dashboard')) {
    return ['Insights', 'Executive Overview']
  }
  if (pathname.startsWith('/chat')) {
    return ['Insights', 'AI Analyst']
  }
  if (pathname.startsWith('/catalog/')) {
    const parts = pathname.replace('/catalog/', '').split('/').filter(Boolean)
    if (parts.length >= 2) {
      return ['Data Workspace', 'Data Catalog', `${parts[0]}.${parts[1]}`]
    }
    return ['Data Workspace', 'Data Catalog']
  }
  if (pathname.startsWith('/catalog')) {
    return ['Data Workspace', 'Data Catalog']
  }
  if (pathname.startsWith('/lineage')) {
    return ['Data Workspace', 'Data Lineage']
  }
  if (pathname.startsWith('/sql')) {
    return ['Data Workspace', 'SQL Workbench']
  }
  return ['Lakehouse', 'Overview']
}

export default function Topbar() {
  const { isDark, toggleTheme, viewMode, setViewMode, setSidebarOpen } = usePortal()
  const location = useLocation()
  const navigate = useNavigate()
  const breadcrumbs = resolveBreadcrumbs(location.pathname)

  useEffect(() => {
    const handleKeyDown = (e) => {
      if (e.key !== '/' || e.metaKey || e.ctrlKey || e.altKey) return
      const tag = document.activeElement?.tagName
      if (tag === 'INPUT' || tag === 'TEXTAREA' || tag === 'SELECT' || document.activeElement?.isContentEditable) {
        return
      }
      e.preventDefault()
      navigate('/catalog')
    }
    window.addEventListener('keydown', handleKeyDown)
    return () => window.removeEventListener('keydown', handleKeyDown)
  }, [navigate])

  return (
    <header className="app-topbar">
      <div className="topbar-left">
        <button
          type="button"
          className="mobile-menu-btn"
          onClick={() => setSidebarOpen(true)}
          aria-label="Open navigation menu"
        >
          <MenuIcon />
        </button>
        <nav className="topbar-breadcrumbs" aria-label="Breadcrumb">
          {breadcrumbs.map((crumb, idx) => {
            const isLast = idx === breadcrumbs.length - 1
            return (
              <span key={`${crumb}-${idx}`} style={{ display: 'inline-flex', alignItems: 'center', gap: 8 }}>
                {idx > 0 && <span className="breadcrumb-sep">/</span>}
                <span className={isLast ? 'breadcrumb-current' : 'breadcrumb-root'}>{crumb}</span>
              </span>
            )
          })}
        </nav>
      </div>

      <div className="topbar-right">
        <div className="segmented-control" role="group" aria-label="Portal audience view">
          <button
            type="button"
            className={`segmented-btn${viewMode === 'executive' ? ' active' : ''}`}
            onClick={() => setViewMode('executive')}
            title="Executive view: clean KPIs and business reporting"
          >
            <BriefcaseIcon />
            <span>Executive</span>
          </button>
          <button
            type="button"
            className={`segmented-btn${viewMode === 'analyst' ? ' active' : ''}`}
            onClick={() => setViewMode('analyst')}
            title="Analyst view: show dbt model tags, SQL drill-downs, and query latency"
          >
            <TerminalIcon />
            <span>Analyst</span>
          </button>
        </div>

        <button
          type="button"
          className="topbar-search-btn"
          onClick={() => navigate('/catalog')}
          title="Search data catalog (/)"
        >
          <SearchIcon size={14} />
          <span className="topbar-search-label">Search catalog</span>
          <kbd>/</kbd>
        </button>

        <button
          type="button"
          className="icon-btn"
          onClick={toggleTheme}
          aria-label={isDark ? 'Switch to light mode' : 'Switch to dark mode'}
          title={isDark ? 'Switch to light mode' : 'Switch to dark mode'}
        >
          {isDark ? <SunIcon /> : <MoonIcon />}
        </button>
      </div>
    </header>
  )
}
