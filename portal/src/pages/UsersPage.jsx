import { useCallback, useEffect, useMemo, useState } from 'react'
import { authAPI } from '../api'
import { useAuth } from '../context/AuthContext'
import {
  CloseIcon,
  EditIcon,
  PlusIcon,
  SearchIcon,
  ShieldIcon,
  TrashIcon,
} from '../components/Icons'

const ROLE_OPTIONS = [
  {
    value: 'admin',
    label: 'Admin',
    summary: 'All layers (Bronze/Silver/Gold), SQL Workbench, Cache Refresh, User Management',
  },
  {
    value: 'analyst',
    label: 'Analyst',
    summary: 'All layers (Bronze/Silver/Gold), SQL Workbench, Dashboard, AI Analyst, Cache Refresh',
  },
  {
    value: 'viewer',
    label: 'Viewer',
    summary: 'Gold layer Catalog & Lineage only, Dashboard, Gold-scoped AI Analyst (no SQL Workbench)',
  },
]

const EMPTY_FORM = {
  username: '',
  full_name: '',
  email: '',
  role: 'viewer',
  password: '',
  is_active: true,
}

function fmtDate(ts) {
  if (!ts) return 'Never'
  return String(ts).replace('T', ' ').slice(0, 19)
}

export default function UsersPage() {
  const { user: currentUser, refreshUser } = useAuth()
  const [users, setUsers] = useState([])
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState('')
  const [search, setSearch] = useState('')
  const [roleFilter, setRoleFilter] = useState('all')

  const [modalMode, setModalMode] = useState(null) // 'create' | 'edit' | null
  const [editingUser, setEditingUser] = useState(null)
  const [form, setForm] = useState(EMPTY_FORM)
  const [formError, setFormError] = useState('')
  const [saving, setSaving] = useState(false)

  const [deleteTarget, setDeleteTarget] = useState(null)
  const [deleting, setDeleting] = useState(false)

  const loadUsers = useCallback(async () => {
    setLoading(true)
    setError('')
    try {
      const res = await authAPI.listUsers()
      setUsers(res?.users || [])
    } catch (err) {
      setError(err.message || 'Failed to load portal users.')
    } finally {
      setLoading(false)
    }
  }, [])

  useEffect(() => {
    loadUsers()
  }, [loadUsers])

  const stats = useMemo(() => {
    const total = users.length
    const active = users.filter((u) => u.is_active).length
    const admins = users.filter((u) => u.role === 'admin').length
    const others = total - admins
    return { total, active, admins, others }
  }, [users])

  const filteredUsers = useMemo(() => {
    const q = search.trim().toLowerCase()
    return users.filter((u) => {
      if (roleFilter !== 'all' && u.role !== roleFilter) return false
      if (!q) return true
      return (
        u.username.toLowerCase().includes(q) ||
        (u.full_name || '').toLowerCase().includes(q) ||
        (u.email || '').toLowerCase().includes(q)
      )
    })
  }, [users, search, roleFilter])

  const openCreateModal = () => {
    setModalMode('create')
    setEditingUser(null)
    setForm(EMPTY_FORM)
    setFormError('')
  }

  const openEditModal = (u) => {
    setModalMode('edit')
    setEditingUser(u)
    setForm({
      username: u.username,
      full_name: u.full_name || '',
      email: u.email || '',
      role: u.role,
      password: '',
      is_active: Boolean(u.is_active),
    })
    setFormError('')
  }

  const closeModal = () => {
    setModalMode(null)
    setEditingUser(null)
    setFormError('')
  }

  const handleSave = async (e) => {
    e.preventDefault()
    setFormError('')
    setSaving(true)
    try {
      if (modalMode === 'create') {
        await authAPI.createUser({
          username: form.username.trim(),
          full_name: form.full_name.trim(),
          email: form.email.trim(),
          role: form.role,
          password: form.password,
          is_active: form.is_active,
        })
      } else if (modalMode === 'edit' && editingUser) {
        const payload = {
          full_name: form.full_name.trim(),
          email: form.email.trim(),
          role: form.role,
          is_active: form.is_active,
        }
        if (form.password) {
          payload.password = form.password
        }
        await authAPI.updateUser(editingUser.id, payload)
        if (currentUser?.id === editingUser.id) {
          await refreshUser().catch(() => {})
        }
      }
      closeModal()
      await loadUsers()
    } catch (err) {
      setFormError(err.message || 'Unable to save user.')
    } finally {
      setSaving(false)
    }
  }

  const handleToggleActive = async (u) => {
    setError('')
    try {
      await authAPI.updateUser(u.id, { is_active: !u.is_active })
      await loadUsers()
    } catch (err) {
      setError(err.message || 'Failed to update user status.')
    }
  }

  const handleConfirmDelete = async () => {
    if (!deleteTarget) return
    setDeleting(true)
    setError('')
    try {
      await authAPI.deleteUser(deleteTarget.id)
      setDeleteTarget(null)
      await loadUsers()
    } catch (err) {
      setError(err.message || 'Failed to delete user.')
    } finally {
      setDeleting(false)
    }
  }

  return (
    <div className="animate-fade-in">
      <div className="users-page-header">
        <div className="page-header" style={{ marginBottom: 0 }}>
          <h1>Users &amp; Access</h1>
          <p>Manage portal accounts, role permissions, and session access across the lakehouse.</p>
        </div>
        <button type="button" className="btn btn-primary" onClick={openCreateModal}>
          <PlusIcon size={14} />
          <span>Add User</span>
        </button>
      </div>

      {/* KPI cards */}
      <div className="stats-bar">
        <div className="stat-card surface-card">
          <div className="stat-card-label">Total Accounts</div>
          <div className="stat-card-value">{stats.total}</div>
          <div className="stat-card-sub">Provisioned portal users</div>
        </div>
        <div className="stat-card surface-card">
          <div className="stat-card-label">Active Users</div>
          <div className="stat-card-value">{stats.active}</div>
          <div className="stat-card-sub">Enabled for sign-in</div>
        </div>
        <div className="stat-card surface-card">
          <div className="stat-card-label">Administrators</div>
          <div className="stat-card-value">{stats.admins}</div>
          <div className="stat-card-sub">Full platform control</div>
        </div>
        <div className="stat-card surface-card">
          <div className="stat-card-label">Analysts &amp; Viewers</div>
          <div className="stat-card-value">{stats.others}</div>
          <div className="stat-card-sub">Scoped data consumers</div>
        </div>
      </div>

      {/* Role permissions reference strip */}
      <div className="role-matrix surface-card">
        {ROLE_OPTIONS.map((r) => (
          <div key={r.value} className="role-matrix-item">
            <div className="role-matrix-head">
              <span className={`role-badge ${r.value}`}>{r.label}</span>
            </div>
            <p>{r.summary}</p>
          </div>
        ))}
      </div>

      {error && (
        <div className="form-error" role="alert" style={{ marginBottom: 16 }}>
          {error}
        </div>
      )}

      {/* Search + Role filter */}
      <div className="catalog-toolbar">
        <div className="search-bar">
          <SearchIcon size={15} />
          <input
            type="text"
            placeholder="Filter by username, name, or email…"
            value={search}
            onChange={(e) => setSearch(e.target.value)}
          />
        </div>

        <div className="layer-tabs">
          {['all', 'admin', 'analyst', 'viewer'].map((r) => (
            <button
              key={r}
              type="button"
              className={`layer-tab${roleFilter === r ? ' active' : ''}`}
              onClick={() => setRoleFilter(r)}
            >
              {r}
            </button>
          ))}
        </div>
      </div>

      {/* Users table */}
      {loading ? (
        <div className="loading-container">
          <div className="spinner" />
          <span>Loading users…</span>
        </div>
      ) : filteredUsers.length === 0 ? (
        <div className="empty-state">
          <h3>No matching users</h3>
          <p>Try clearing your search or role filter.</p>
        </div>
      ) : (
        <div className="users-table-wrap surface-card">
          <table className="sample-table users-table">
            <thead>
              <tr>
                <th>User</th>
                <th>Role</th>
                <th>Status</th>
                <th>Last Sign In</th>
                <th>Created</th>
                <th style={{ textAlign: 'right' }}>Actions</th>
              </tr>
            </thead>
            <tbody>
              {filteredUsers.map((u) => {
                const isSelf = currentUser?.id === u.id
                return (
                  <tr key={u.id}>
                    <td>
                      <div className="user-cell-primary">
                        <span className="user-cell-name">{u.full_name || u.username}</span>
                        {isSelf && <span className="you-badge">You</span>}
                      </div>
                      <div className="user-cell-sub">
                        @{u.username}
                        {u.email ? ` · ${u.email}` : ''}
                      </div>
                    </td>
                    <td>
                      <span className={`role-badge ${u.role}`}>{u.role}</span>
                    </td>
                    <td>
                      <span className={`status-pill ${u.is_active ? 'active' : 'disabled'}`}>
                        {u.is_active ? 'Active' : 'Disabled'}
                      </span>
                    </td>
                    <td className="tabular-nums">{fmtDate(u.last_login_at)}</td>
                    <td className="tabular-nums">{fmtDate(u.created_at)}</td>
                    <td>
                      <div className="user-row-actions">
                        <button
                          type="button"
                          className="copy-btn"
                          onClick={() => openEditModal(u)}
                          title="Edit user details or role"
                        >
                          <EditIcon size={13} />
                          <span>Edit</span>
                        </button>
                        <button
                          type="button"
                          className="copy-btn"
                          disabled={isSelf}
                          onClick={() => handleToggleActive(u)}
                          title={isSelf ? 'You cannot disable your own account' : u.is_active ? 'Disable account' : 'Enable account'}
                        >
                          <ShieldIcon size={13} />
                          <span>{u.is_active ? 'Disable' : 'Enable'}</span>
                        </button>
                        <button
                          type="button"
                          className="copy-btn danger-action"
                          disabled={isSelf}
                          onClick={() => setDeleteTarget(u)}
                          title={isSelf ? 'You cannot delete your own account' : 'Delete user'}
                        >
                          <TrashIcon size={13} />
                        </button>
                      </div>
                    </td>
                  </tr>
                )
              })}
            </tbody>
          </table>
        </div>
      )}

      {/* Create / Edit Modal */}
      {modalMode && (
        <div className="modal-backdrop" role="dialog" aria-modal="true">
          <div className="modal-card surface-card animate-fade-in">
            <div className="modal-header">
              <h3>{modalMode === 'create' ? 'Create Portal User' : `Edit @${editingUser?.username}`}</h3>
              <button type="button" className="icon-btn" onClick={closeModal} aria-label="Close modal">
                <CloseIcon size={15} />
              </button>
            </div>

            {formError && (
              <div className="form-error" role="alert" style={{ marginBottom: 14 }}>
                {formError}
              </div>
            )}

            <form className="modal-form" onSubmit={handleSave}>
              {modalMode === 'create' && (
                <div className="form-group">
                  <label htmlFor="user-username">Username</label>
                  <input
                    id="user-username"
                    type="text"
                    className="form-input"
                    value={form.username}
                    onChange={(e) => setForm((p) => ({ ...p, username: e.target.value }))}
                    placeholder="e.g. jane.doe"
                    required
                    minLength={3}
                    maxLength={64}
                  />
                </div>
              )}

              <div className="form-group">
                <label htmlFor="user-fullname">Full Name</label>
                <input
                  id="user-fullname"
                  type="text"
                  className="form-input"
                  value={form.full_name}
                  onChange={(e) => setForm((p) => ({ ...p, full_name: e.target.value }))}
                  placeholder="e.g. Jane Doe"
                  maxLength={128}
                />
              </div>

              <div className="form-group">
                <label htmlFor="user-email">Email</label>
                <input
                  id="user-email"
                  type="email"
                  className="form-input"
                  value={form.email}
                  onChange={(e) => setForm((p) => ({ ...p, email: e.target.value }))}
                  placeholder="jane.doe@company.com"
                  maxLength={255}
                />
              </div>

              <div className="form-group">
                <label htmlFor="user-role">Role</label>
                <select
                  id="user-role"
                  className="form-input"
                  value={form.role}
                  onChange={(e) => setForm((p) => ({ ...p, role: e.target.value }))}
                  disabled={modalMode === 'edit' && currentUser?.id === editingUser?.id}
                >
                  {ROLE_OPTIONS.map((r) => (
                    <option key={r.value} value={r.value}>
                      {r.label}
                    </option>
                  ))}
                </select>
              </div>

              <div className="form-group">
                <label htmlFor="user-password">
                  {modalMode === 'create' ? 'Password (min 8 chars)' : 'Reset Password (leave blank to keep current)'}
                </label>
                <input
                  id="user-password"
                  type="password"
                  className="form-input"
                  value={form.password}
                  onChange={(e) => setForm((p) => ({ ...p, password: e.target.value }))}
                  placeholder={modalMode === 'create' ? 'Minimum 8 characters' : 'Optional new password'}
                  required={modalMode === 'create'}
                  minLength={modalMode === 'create' || form.password ? 8 : undefined}
                  maxLength={128}
                />
              </div>

              <label className="form-checkbox">
                <input
                  type="checkbox"
                  checked={form.is_active}
                  disabled={modalMode === 'edit' && currentUser?.id === editingUser?.id}
                  onChange={(e) => setForm((p) => ({ ...p, is_active: e.target.checked }))}
                />
                <span>Account active (user can sign in)</span>
              </label>

              <div className="modal-actions">
                <button type="button" className="btn" onClick={closeModal} disabled={saving}>
                  Cancel
                </button>
                <button type="submit" className="btn btn-primary" disabled={saving}>
                  {saving ? 'Saving…' : modalMode === 'create' ? 'Create User' : 'Save Changes'}
                </button>
              </div>
            </form>
          </div>
        </div>
      )}

      {/* Delete confirmation modal */}
      {deleteTarget && (
        <div className="modal-backdrop" role="dialog" aria-modal="true">
          <div className="modal-card surface-card animate-fade-in" style={{ maxWidth: 420 }}>
            <div className="modal-header">
              <h3>Delete User</h3>
              <button type="button" className="icon-btn" onClick={() => setDeleteTarget(null)} aria-label="Close">
                <CloseIcon size={15} />
              </button>
            </div>
            <p style={{ color: 'var(--text-secondary)', fontSize: '0.88rem', marginBottom: 18 }}>
              Are you sure you want to permanently delete <strong>@{deleteTarget.username}</strong>? This action cannot be undone.
            </p>
            <div className="modal-actions">
              <button type="button" className="btn" onClick={() => setDeleteTarget(null)} disabled={deleting}>
                Cancel
              </button>
              <button type="button" className="btn btn-danger" onClick={handleConfirmDelete} disabled={deleting}>
                {deleting ? 'Deleting…' : 'Delete User'}
              </button>
            </div>
          </div>
        </div>
      )}
    </div>
  )
}
