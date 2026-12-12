import { Routes, Route, Navigate } from 'react-router-dom'
import { PortalProvider } from './context/PortalContext'
import Sidebar from './components/Sidebar'
import Topbar from './components/Topbar'
import DashboardPage from './pages/DashboardPage'
import CatalogPage from './pages/CatalogPage'
import TablePage from './pages/TablePage'
import LineagePage from './pages/LineagePage'
import ChatPage from './pages/ChatPage'
import SqlEditorPage from './pages/SqlEditorPage'
import './App.css'

export default function App() {
  return (
    <PortalProvider>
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
              <Route path="/sql" element={<SqlEditorPage />} />
            </Routes>
          </main>
        </div>
      </div>
    </PortalProvider>
  )
}
