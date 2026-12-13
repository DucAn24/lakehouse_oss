import { Routes, Route, Navigate } from 'react-router-dom'
import { PortalProvider } from './context/PortalContext'
import { AuthProvider, useAuth } from './context/AuthContext'
import { RequireAuth, RequirePermission } from './components/ProtectedRoute'
import Sidebar from './components/Sidebar'
import Topbar from './components/Topbar'
import LoginPage from './pages/LoginPage'
import DashboardPage from './pages/DashboardPage'
import CatalogPage from './pages/CatalogPage'
import TablePage from './pages/TablePage'
import LineagePage from './pages/LineagePage'
import ChatPage from './pages/ChatPage'
import SqlEditorPage from './pages/SqlEditorPage'
import UsersPage from './pages/UsersPage'
import './App.css'

function PortalShell() {
  const { canExecuteSql, canManageUsers } = useAuth()

  return (
    <div className="app-layout">
      <Sidebar />
      <div className="app-shell">
        <Topbar />
        <main className="app-main">
          <Routes>
            <Route path="/" element={<Navigate to="/dashboard" replace />} />
            <Route path="/dashboard" element={<DashboardPage />} />
            <Route path="/catalog" element={<CatalogPage />} />
            <Route path="/catalog/:layer/:table" element={<TablePage />} />
            <Route path="/lineage" element={<LineagePage />} />
            <Route path="/chat" element={<ChatPage />} />
            <Route
              path="/sql"
              element={(
                <RequirePermission
                  allowed={canExecuteSql}
                  title="SQL Workbench Restricted"
                  message="Your Viewer role has read-only access to Gold analytics and catalog models. Contact an administrator for Analyst access to run ad-hoc Trino SQL."
                >
                  <SqlEditorPage />
                </RequirePermission>
              )}
            />
            <Route
              path="/admin/users"
              element={(
                <RequirePermission
                  allowed={canManageUsers}
                  title="Administrator Access Required"
                  message="Only platform administrators can manage portal user accounts and role assignments."
                >
                  <UsersPage />
                </RequirePermission>
              )}
            />
            <Route path="*" element={<Navigate to="/dashboard" replace />} />
          </Routes>
        </main>
      </div>
    </div>
  )
}

function AppRoutes() {
  return (
    <Routes>
      <Route path="/login" element={<LoginPage />} />
      <Route
        path="/*"
        element={(
          <RequireAuth>
            <PortalShell />
          </RequireAuth>
        )}
      />
    </Routes>
  )
}

export default function App() {
  return (
    <PortalProvider>
      <AuthProvider>
        <AppRoutes />
      </AuthProvider>
    </PortalProvider>
  )
}
