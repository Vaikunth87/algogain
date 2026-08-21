import { useEffect } from 'react'
import { Routes, Route, Navigate } from 'react-router-dom'
import { Spin } from 'antd'
import { useAuthStore } from './store/authStore'
import AppLayout from './components/layout/AppLayout'
import Login from './pages/Login'
import Register from './pages/Register'
import MagicLink from './pages/MagicLink'
import Dashboard from './pages/Dashboard'
import ExchangeAccounts from './pages/ExchangeAccounts'
import StrategyBuilder from './pages/StrategyBuilder'
import StrategyDetail from './pages/StrategyDetail'
import Backtests from './pages/Backtests'
import MarketData from './pages/MarketData'
import Orders from './pages/Orders'
import Validation from './pages/Validation'
import PaperTrading from './pages/PaperTrading'

function ProtectedRoute({ children }: { children: React.ReactNode }) {
  const { isAuthenticated, isLoading } = useAuthStore()

  if (isLoading) {
    return <div style={{ display: 'flex', justifyContent: 'center', marginTop: 200 }}><Spin size="large" /></div>
  }

  if (!isAuthenticated) {
    return <Navigate to="/login" replace />
  }

  return <>{children}</>
}

function AdminRoute({ children }: { children: React.ReactNode }) {
  const { user } = useAuthStore()
  // While the profile is still loading, user is null — don't bounce yet.
  if (user && !user.is_admin) {
    return <Navigate to="/" replace />
  }
  return <>{children}</>
}

export default function App() {
  const { isAuthenticated, fetchUser } = useAuthStore()

  useEffect(() => {
    if (isAuthenticated) {
      fetchUser()
    }
  }, [])

  return (
    <Routes>
      <Route path="/login" element={<Login />} />
      <Route path="/register" element={<Register />} />
      <Route path="/auth/magic" element={<MagicLink />} />
      <Route
        path="/"
        element={
          <ProtectedRoute>
            <AppLayout />
          </ProtectedRoute>
        }
      >
        <Route index element={<Dashboard />} />
        <Route path="accounts" element={<ExchangeAccounts />} />
        <Route path="strategies" element={<StrategyBuilder />} />
        <Route path="strategies/:id" element={<StrategyDetail />} />
        <Route path="backtests" element={<Backtests />} />
        <Route path="paper" element={<PaperTrading />} />
        <Route path="market" element={<MarketData />} />
        <Route path="orders" element={<Orders />} />
        <Route path="validation" element={<AdminRoute><Validation /></AdminRoute>} />
      </Route>
    </Routes>
  )
}
