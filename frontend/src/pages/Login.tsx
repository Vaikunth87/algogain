import { useEffect, useRef, useState } from 'react'
import { useNavigate } from 'react-router-dom'
import { Form, Input, Button, Card, Typography, message, Space, Divider } from 'antd'
import { MailOutlined } from '@ant-design/icons'
import { useAuthStore } from '../store/authStore'
import api from '../services/api'

const { Title, Text } = Typography

interface Providers {
  google: boolean
  facebook: boolean
  apple: boolean
  google_client_id: string | null
}

export default function Login() {
  const [sending, setSending] = useState(false)
  const [linkSent, setLinkSent] = useState(false)
  const [providers, setProviders] = useState<Providers | null>(null)
  const gsiRef = useRef<HTMLDivElement>(null)
  const navigate = useNavigate()
  const { oauthLogin } = useAuthStore()

  useEffect(() => {
    api.get('/auth/oauth/providers').then(({ data }) => {
      setProviders(data)
      if (data.google && data.google_client_id) {
        const s = document.createElement('script')
        s.src = 'https://accounts.google.com/gsi/client'
        s.async = true
        s.onload = () => {
          const g = (window as any).google
          if (!g || !gsiRef.current) return
          g.accounts.id.initialize({
            client_id: data.google_client_id,
            callback: async (resp: { credential: string }) => {
              try {
                await oauthLogin('google', { credential: resp.credential })
                message.success('Signed in with Google')
                navigate('/')
              } catch (err: any) {
                message.error(err.response?.data?.detail || 'Google sign-in failed')
              }
            },
          })
          g.accounts.id.renderButton(gsiRef.current, {
            theme: 'filled_black', size: 'large', width: 336, text: 'continue_with',
          })
        }
        document.body.appendChild(s)
      }
    }).catch(() => setProviders({ google: false, facebook: false, apple: false, google_client_id: null }))
  }, [oauthLogin, navigate])

  const sendLink = async (values: { email: string }) => {
    setSending(true)
    try {
      const { data } = await api.post('/auth/magic-link', { email: values.email })
      setLinkSent(true)
      message.success(data.detail || 'Check your inbox for the sign-in link')
    } catch (err: any) {
      message.error(err.response?.data?.detail || 'Could not send the link')
    } finally {
      setSending(false)
    }
  }

  return (
    <div style={{ display: 'flex', justifyContent: 'center', alignItems: 'center', minHeight: '100vh', background: '#141414' }}>
      <Card style={{ width: 400 }}>
        <Space direction="vertical" size="large" style={{ width: '100%' }}>
          <div style={{ textAlign: 'center' }}>
            <Title level={2}>Algogain</Title>
            <Text type="secondary">Algorithmic Crypto Trading Platform</Text>
          </div>

          {providers?.google && (
            <div style={{ display: 'flex', justifyContent: 'center' }}>
              <div ref={gsiRef} />
            </div>
          )}

          <Divider plain><Text type="secondary" style={{ fontSize: 12 }}>or</Text></Divider>

          {linkSent ? (
            <div style={{ textAlign: 'center' }}>
              <Text>📬 Check your inbox — if that email has an account, a sign-in link is on its way. It expires in 15 minutes.</Text>
            </div>
          ) : (
            <Form layout="vertical" onFinish={sendLink}>
              <Form.Item name="email" rules={[{ required: true, type: 'email', message: 'Enter a valid email' }]}>
                <Input prefix={<MailOutlined />} placeholder="Email" size="large" />
              </Form.Item>
              <Form.Item style={{ marginBottom: 0 }}>
                <Button type="primary" htmlType="submit" loading={sending} block size="large">
                  Sign in with Email Link
                </Button>
              </Form.Item>
            </Form>
          )}
        </Space>
      </Card>
    </div>
  )
}
