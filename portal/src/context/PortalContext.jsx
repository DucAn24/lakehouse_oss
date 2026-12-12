import { createContext, useContext, useEffect, useState } from 'react'
import { useLocation } from 'react-router-dom'

const THEME_STORAGE_KEY = 'lakehouse.theme'
const VIEW_MODE_STORAGE_KEY = 'lakehouse.viewMode'

const PortalContext = createContext(null)

function readStoredValue(key, validValues, fallback) {
  try {
    const val = localStorage.getItem(key)
    return validValues.includes(val) ? val : fallback
  } catch {
    return fallback
  }
}

export function PortalProvider({ children }) {
  const [theme, setTheme] = useState(() => readStoredValue(THEME_STORAGE_KEY, ['light', 'dark'], 'light'))
  const [viewMode, setViewMode] = useState(() => readStoredValue(VIEW_MODE_STORAGE_KEY, ['executive', 'analyst'], 'executive'))
  const [sidebarOpen, setSidebarOpen] = useState(false)
  const location = useLocation()

  useEffect(() => {
    document.documentElement.setAttribute('data-theme', theme)
    document.documentElement.style.colorScheme = theme
    try {
      localStorage.setItem(THEME_STORAGE_KEY, theme)
    } catch {
      // Ignore storage quota errors
    }
  }, [theme])

  useEffect(() => {
    try {
      localStorage.setItem(VIEW_MODE_STORAGE_KEY, viewMode)
    } catch {
      // Ignore storage quota errors
    }
  }, [viewMode])

  useEffect(() => {
    setSidebarOpen(false)
  }, [location.pathname, location.search])

  const isDark = theme === 'dark'
  const isExecutive = viewMode === 'executive'
  const toggleTheme = () => setTheme((prev) => (prev === 'dark' ? 'light' : 'dark'))

  return (
    <PortalContext.Provider
      value={{
        theme,
        setTheme,
        toggleTheme,
        isDark,
        viewMode,
        setViewMode,
        isExecutive,
        sidebarOpen,
        setSidebarOpen,
      }}
    >
      {children}
    </PortalContext.Provider>
  )
}

export function usePortal() {
  const ctx = useContext(PortalContext)
  if (!ctx) {
    throw new Error('usePortal must be used within PortalProvider')
  }
  return ctx
}
