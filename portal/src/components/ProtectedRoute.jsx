import { Navigate, useLocation, useNavigate } from 'react-router-dom'
import { useAuth } from '../context/AuthContext'
import { ArrowLeftIcon, LockIcon } from './Icons'

export function RequireAuth({ children }) {
  const { isAuthenticated, loading } = useAuth()
  const location = useLocation()

  if (loading) {
    return (
      <div className="auth-loading-screen">
        <div className="spinner" />
        <span>Verifying session…</span>
      </div>
    )
  }

  if (!isAuthenticated) {
    return <Navigate to="/login" state={{ from: location }} replace />
  }

  return children
}

export function AccessDenied({
  title = 'Access Restricted',
  message = 'You do not have permission to view this resource.',
  backTo = '/dashboard',
  backLabel = 'Back to Executive Overview',
}) {
  const { user } = useAuth()
  const navigate = useNavigate()

  return (
    <div className="access-denied-wrap animate-fade-in">
      <div className="access-denied-card surface-card">
        <div className="access-denied-icon">
          <LockIcon size={24} />
        </div>
        <h2>{title}</h2>
        <p className="access-denied-message">{message}</p>
        {user?.role && (
          <div className="access-denied-role">
            Signed in as <strong>{user.username}</strong>
            <span className={`role-badge ${user.role}`}>{user.role}</span>
          </div>
        )}
        <button
          type="button"
          className="btn btn-primary"
          onClick={() => navigate(backTo)}
        >
          <ArrowLeftIcon size={14} />
          <span>{backLabel}</span>
        </button>
      </div>
    </div>
  )
}

export function RequirePermission({ allowed, title, message, backTo, backLabel, children }) {
  if (!allowed) {
    return (
      <AccessDenied
        title={title}
        message={message}
        backTo={backTo}
        backLabel={backLabel}
      />
    )
  }
  return children
}
