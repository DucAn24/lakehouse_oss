import { createContext, useCallback, useContext, useEffect, useMemo, useState } from 'react'
import { authAPI, clearAuthToken, getAuthToken, setAuthToken } from '../api'

const AuthContext = createContext(null)

const DEFAULT_LAYERS_BY_ROLE = {
  admin: ['bronze', 'silver', 'gold'],
  analyst: ['bronze', 'silver', 'gold'],
  viewer: ['gold'],
}

export function AuthProvider({ children }) {
  const [user, setUser] = useState(null)
  const [authEnabled, setAuthEnabled] = useState(true)
  const [loading, setLoading] = useState(true)

  const bootstrap = useCallback(async () => {
    setLoading(true)
    try {
      const status = await authAPI.status()
      const enabled = Boolean(status?.auth_enabled)
      setAuthEnabled(enabled)

      if (!enabled) {
        const me = await authAPI.me()
        setUser(me?.user || { id: 0, username: 'dev', full_name: 'Developer Mode', role: 'admin' })
        return
      }

      const token = getAuthToken()
      if (!token) {
        setUser(null)
        return
      }

      try {
        const me = await authAPI.me()
        setUser(me?.user || null)
      } catch {
        clearAuthToken()
        setUser(null)
      }
    } catch {
      setUser(null)
    } finally {
      setLoading(false)
    }
  }, [])

  useEffect(() => {
    bootstrap()
  }, [bootstrap])

  useEffect(() => {
    const handleUnauthorized = () => {
      clearAuthToken()
      setUser(null)
    }
    window.addEventListener('lakehouse:unauthorized', handleUnauthorized)
    return () => window.removeEventListener('lakehouse:unauthorized', handleUnauthorized)
  }, [])

  const login = useCallback(async (username, password) => {
    const res = await authAPI.login(username, password)
    if (res?.access_token) {
      setAuthToken(res.access_token)
    }
    setAuthEnabled(true)
    setUser(res?.user || null)
    return res?.user || null
  }, [])

  const logout = useCallback(() => {
    clearAuthToken()
    setUser(null)
  }, [])

  const changePassword = useCallback(async (currentPassword, newPassword) => {
    const res = await authAPI.changePassword(currentPassword, newPassword)
    if (res?.access_token) {
      setAuthToken(res.access_token)
    }
    if (res?.user) {
      setUser(res.user)
    }
    return res
  }, [])

  const refreshUser = useCallback(async () => {
    if (!authEnabled || getAuthToken()) {
      const me = await authAPI.me()
      setUser(me?.user || null)
    }
  }, [authEnabled])

  const role = user?.role || 'viewer'
  const permissions = user?.permissions

  const allowedLayers = useMemo(() => {
    if (Array.isArray(permissions?.allowed_layers)) {
      return permissions.allowed_layers
    }
    return DEFAULT_LAYERS_BY_ROLE[role] || ['gold']
  }, [permissions, role])

  const canExecuteSql = permissions?.can_execute_sql ?? (role === 'admin' || role === 'analyst')
  const canManageUsers = permissions?.can_manage_users ?? (role === 'admin')
  const canInvalidateCache = permissions?.can_invalidate_cache ?? (role === 'admin' || role === 'analyst')
  const isAuthenticated = !authEnabled || Boolean(user)

  const canAccessLayer = useCallback(
    (layer) => allowedLayers.includes(String(layer || '').toLowerCase()),
    [allowedLayers],
  )

  return (
    <AuthContext.Provider
      value={{
        user,
        authEnabled,
        loading,
        isAuthenticated,
        login,
        logout,
        changePassword,
        refreshUser,
        canExecuteSql,
        canManageUsers,
        canInvalidateCache,
        allowedLayers,
        canAccessLayer,
      }}
    >
      {children}
    </AuthContext.Provider>
  )
}

export function useAuth() {
  const ctx = useContext(AuthContext)
  if (!ctx) {
    throw new Error('useAuth must be used within AuthProvider')
  }
  return ctx
}
