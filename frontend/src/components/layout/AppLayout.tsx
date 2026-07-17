import { useState } from 'react'
import { Outlet, useNavigate, useLocation } from 'react-router-dom'
import { Layout, Menu, Button, Typography } from 'antd'
import {
  DashboardOutlined,
  BankOutlined,
  RobotOutlined,
  ExperimentOutlined,
  FundProjectionScreenOutlined,
  LineChartOutlined,
  OrderedListOutlined,
  SafetyCertificateOutlined,
  LogoutOutlined,
} from '@ant-design/icons'
import { useAuthStore } from '../../store/authStore'

const { Header, Sider, Content } = Layout
const { Title } = Typography

const baseMenuItems = [
  { key: '/', icon: <DashboardOutlined />, label: 'Dashboard' },
  { key: '/accounts', icon: <BankOutlined />, label: 'Exchanges' },
  { key: '/strategies', icon: <RobotOutlined />, label: 'Strategies' },
  { key: '/backtests', icon: <ExperimentOutlined />, label: 'Backtests' },
  { key: '/paper', icon: <FundProjectionScreenOutlined />, label: 'Paper Trading' },
  { key: '/market', icon: <LineChartOutlined />, label: 'Market Data' },
  { key: '/orders', icon: <OrderedListOutlined />, label: 'Order Log' },
]

const adminMenuItem = {
  key: '/validation',
  icon: <SafetyCertificateOutlined />,
  label: 'Validation',
}

export default function AppLayout() {
  const [collapsed, setCollapsed] = useState(false)
  const navigate = useNavigate()
  const location = useLocation()
  const { user, logout } = useAuthStore()
  const menuItems = user?.is_admin ? [...baseMenuItems, adminMenuItem] : baseMenuItems

  return (
    <Layout style={{ minHeight: '100vh' }}>
      <Sider collapsible collapsed={collapsed} onCollapse={setCollapsed} style={{ background: '#fff', borderRight: '1px solid #f0f0f0' }} trigger={<div style={{ background: '#fff', borderTop: '1px solid #f0f0f0', color: '#000' }}>{collapsed ? '>' : '<'}</div>}>
        <div style={{ padding: '16px', textAlign: 'center' }}>
          <Title level={4} style={{ color: '#1677ff', margin: 0 }}>
            {collapsed ? 'AG' : 'Algogain'}
          </Title>
        </div>
        <Menu
          theme="light"
          selectedKeys={[location.pathname]}
          items={menuItems}
          onClick={({ key }) => navigate(key)}
          style={{ borderRight: 0 }}
        />
      </Sider>
      <Layout>
        <Header
          style={{
            padding: '0 24px',
            display: 'flex',
            justifyContent: 'flex-end',
            alignItems: 'center',
            gap: 16,
            background: '#fff',
            borderBottom: '1px solid #f0f0f0',
          }}
        >
          <span style={{ color: '#000' }}>{user?.display_name || user?.email}</span>
          <Button
            type="text"
            icon={<LogoutOutlined />}
            onClick={() => {
              logout()
              navigate('/login')
            }}
            style={{ color: '#000' }}
          >
            Logout
          </Button>
        </Header>
        <Content style={{ margin: 24 }}>
          <Outlet />
        </Content>
      </Layout>
    </Layout>
  )
}
