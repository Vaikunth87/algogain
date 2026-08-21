import { useEffect, useRef, useState } from 'react'
import { useNavigate, useSearchParams, Link } from 'react-router-dom'
import { Card, Spin, Typography } from 'antd'
import api from '../services/api'
import { useAuthStore } from '../store/authStore'

const { Text } = Typography

// Lands here from the emailed sign-in link (/auth/magic?token=...).
export default function MagicLink() {
  const [error, setError] = useState<string | null>(null)
  const [params] = useSearchParams()
  const navigate = useNavigate()
  const { fetchUser } = useAuthStore()
  const ran = useRef(false)

  useEffect(() => {
    if (ran.current) return // StrictMode double-mount would burn the one-time token twice
    ran.current = true
    const token = params.get('token')
    if (!token) {
      setError('Missing sign-in token')
      return
    }
    api.post('/auth/magic/verify', { token })
      .then(async ({ data }) => {
        localStorage.setItem('access_token', data.access_token)
        localStorage.setItem('refresh_token', data.refresh_token)
        await fetchUser()
        navigate('/')
      })
      .catch((err) => setError(err.response?.data?.detail || 'Sign-in failed'))
  }, [params, navigate, fetchUser])

  return (
    <div style={{ display: 'flex', justifyContent: 'center', alignItems: 'center', minHeight: '100vh', background: '#141414' }}>
      <Card style={{ width: 400, textAlign: 'center' }}>
        {error ? (
          <>
            <Text type="danger">{error}</Text>
            <br />
            <Link to="/login">Back to sign in</Link>
          </>
        ) : (
          <>
            <Spin size="large" />
            <br />
            <Text type="secondary">Signing you in…</Text>
          </>
        )}
      </Card>
    </div>
  )
}
