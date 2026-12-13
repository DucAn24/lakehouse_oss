import { useEffect, useRef, useState } from 'react'
import { useLocation, useNavigate } from 'react-router-dom'
import { usePortal } from '../context/PortalContext'
import { useAuth } from '../context/AuthContext'
import {
  BriefcaseIcon,
  ChevronDownIcon,
  CloseIcon,
  KeyIcon,
  LogOutIcon,
  MenuIcon,
  MoonIcon,
  SearchIcon,
  SunIcon,
  TerminalIcon,
  UsersIcon,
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
  if (pathname.startsWith('/admin/users')) {
    return ['Administration', 'Users & Access']
  }
  return ['Lakehouse', 'Overview']
}

function getInitials(user) {
  const source = (user?.full_name || user?.username || 'U').trim()
  const parts = source.split(/\s+/).filter(Boolean)
  if (parts.length >= 2) {
    return (parts[0][0] + parts[1][0]).toUpperCase()
  }
  return source.slice(0, 2).toUpperCase()
}

export default function Topbar() {
  const { isDark, toggleTheme, viewMode, setViewMode, setSidebarOpen } = usePortal()
  const {
    user,
    authEnabled,
    logout,
    changePassword,
    canManageUsers,
    allowedLayers,
  } = useAuth()
  const location = useLocation()
  const navigate = useNavigate()
  const breadcrumbs = resolveBreadcrumbs(location.pathname)

  const [menuOpen, setMenuOpen] = useState(false)
  const [pwOpen, setPwOpen] = useState(false)
  const [pwForm, setPwForm] = useState({ current: '', next: '', confirm: '' })
  const [pwError, setPwError] = useState('')
  const [pwSuccess, setPwSuccess] = useState('')
  const [pwSaving, setPwSaving] = useState(false)
  const menuRef = useRef(null)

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

  useEffect(() => {
    setMenuOpen(false)
  }, [location.pathname, location.search])

  useEffect(() => {
    if (!menuOpen) return
    const handleOutside = (e) => {
      if (menuRef.current && !menuRef.current.contains(e.target)) {
        setMenuOpen(false)
      }
    }
    document.addEventListener('mousedown', handleOutside)
    return () => document.removeEventListener('mousedown', handleOutside)
  }, [menuOpen])

  const openPasswordModal = () => {
    setMenuOpen(false)
    setPwForm({ current: '', next: '', confirm: '' })
    setPwError('')
    setPwSuccess('')
    setPwOpen(true)
  }

  const handlePasswordSubmit = async (e) => {
    e.preventDefault()
    setPwError('')
    setPwSuccess('')
    if (pwForm.next.length < 8) {
      setPwError('New password must be at least 8 characters.')
      return
    }
    if (pwForm.next !== pwForm.confirm) {
      setPwError('New password and confirmation do not match.')
      return
    }
    setPwSaving(true)
    try {
      await changePassword(pwForm.current, pwForm.next)
      setPwSuccess('Password updated successfully.')
      setPwForm({ current: '', next: '', confirm: '' })
    } catch (err) {
      setPwError(err.message || 'Unable to change password.')
    } finally {
      setPwSaving(false)
    }
  }

  const handleSignOut = () => {
    setMenuOpen(false)
    logout()
    navigate('/login', { replace: true })
  }

  return (
    <>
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

          {user && (
            <div className="user-menu-wrap" ref={menuRef}>
              <button
                type="button"
                className="user-menu-btn"
                onClick={() => setMenuOpen((prev) => !prev)}
                aria-expanded={menuOpen}
                aria-haspopup="menu"
              >
                <span className="user-avatar">{getInitials(user)}</span>
                <span className="user-menu-name">{user.full_name || user.username}</span>
                <span className={`role-badge ${user.role}`}>{user.role}</span>
                <ChevronDownIcon size={13} />
              </button>

              {menuOpen && (
                <div className="user-dropdown surface-card" role="menu">
                  <div className="user-dropdown-header">
                    <div className="user-dropdown-title">{user.full_name || user.username}</div>
                    <div className="user-dropdown-sub">@{user.username}</div>
                    <div className="user-dropdown-scope">
                      Layers: {allowedLayers.join(', ')}
                    </div>
                  </div>

                  {canManageUsers && (
                    <button
                      type="button"
                      className="user-dropdown-item"
                      role="menuitem"
                      onClick={() => {
                        setMenuOpen(false)
                        navigate('/admin/users')
                      }}
                    >
                      <UsersIcon size={14} />
                      <span>Users &amp; Access</span>
                    </button>
                  )}

                  {authEnabled && (
                    <button
                      type="button"
                      className="user-dropdown-item"
                      role="menuitem"
                      onClick={openPasswordModal}
                    >
                      <KeyIcon size={14} />
                      <span>Change Password…</span>
                    </button>
                  )}

                  {authEnabled && (
                    <button
                      type="button"
                      className="user-dropdown-item danger"
                      role="menuitem"
                      onClick={handleSignOut}
                    >
                      <LogOutIcon size={14} />
                      <span>Sign Out</span>
                    </button>
                  )}
                </div>
              )}
            </div>
          )}
        </div>
      </header>

      {pwOpen && (
        <div className="modal-backdrop" role="dialog" aria-modal="true">
          <div className="modal-card surface-card animate-fade-in" style={{ maxWidth: 420 }}>
            <div className="modal-header">
              <h3>Change Password</h3>
              <button type="button" className="icon-btn" onClick={() => setPwOpen(false)} aria-label="Close">
                <CloseIcon size={15} />
              </button>
            </div>

            {pwError && (
              <div className="form-error" role="alert" style={{ marginBottom: 14 }}>
                {pwError}
              </div>
            )}
            {pwSuccess && (
              <div className="form-success" role="status" style={{ marginBottom: 14 }}>
                {pwSuccess}
              </div>
            )}

            <form className="modal-form" onSubmit={handlePasswordSubmit}>
              <div className="form-group">
                <label htmlFor="pw-current">Current Password</label>
                <input
                  id="pw-current"
                  type="password"
                  className="form-input"
                  value={pwForm.current}
                  onChange={(e) => setPwForm((p) => ({ ...p, current: e.target.value }))}
                  required
                  autoComplete="current-password"
                />
              </div>

              <div className="form-group">
                <label htmlFor="pw-next">New Password (min 8 chars)</label>
                <input
                  id="pw-next"
                  type="password"
                  className="form-input"
                  value={pwForm.next}
                  onChange={(e) => setPwForm((p) => ({ ...p, next: e.target.value }))}
                  required
                  minLength={8}
                  maxLength={128}
                  autoComplete="new-password"
                />
              </div>

              <div className="form-group">
                <label htmlFor="pw-confirm">Confirm New Password</label>
                <input
                  id="pw-confirm"
                  type="password"
                  className="form-input"
                  value={pwForm.confirm}
                  onChange={(e) => setPwForm((p) => ({ ...p, confirm: e.target.value }))}
                  required
                  minLength={8}
                  maxLength={128}
                  autoComplete="new-password"
                />
              </div>

              <div className="modal-actions">
                <button type="button" className="btn" onClick={() => setPwOpen(false)} disabled={pwSaving}>
                  Close
                </button>
                <button type="submit" className="btn btn-primary" disabled={pwSaving}>
                  {pwSaving ? 'Updating…' : 'Update Password'}
                </button>
              </div>
            </form>
          </div>
        </div>
      )}
    </>
  )
}
