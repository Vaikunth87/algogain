import { useQuery } from '@tanstack/react-query'
import { useNavigate } from 'react-router-dom'
import {
  Card,
  Col,
  Row,
  Statistic,
  Table,
  Tag,
  Typography,
  Empty,
  Button,
  Space,
  List,
  Alert,
} from 'antd'
import {
  RobotOutlined,
  BankOutlined,
  ExperimentOutlined,
  PlayCircleOutlined,
  WarningOutlined,
} from '@ant-design/icons'
import api from '../services/api'

const { Title, Text } = Typography

export default function Dashboard() {
  const navigate = useNavigate()

  const { data: accounts } = useQuery({
    queryKey: ['accounts'],
    queryFn: () => api.get('/accounts').then((r) => r.data),
  })

  const { data: strategies } = useQuery({
    queryKey: ['strategies'],
    queryFn: () => api.get('/strategies').then((r) => r.data),
    refetchInterval: 10000,
  })

  const { data: backtests } = useQuery({
    queryKey: ['backtests'],
    queryFn: () => api.get('/backtests').then((r) => r.data),
  })

  const runningStrategies = strategies?.filter((s: any) => s.status === 'running' || s.status === 'starting') || []
  const errorStrategies = strategies?.filter((s: any) => s.status === 'error') || []
  const liveStrategies = strategies?.filter((s: any) => !s.is_paper && s.status === 'running') || []
  const completedBacktests = backtests?.filter((b: any) => b.status === 'completed') || []

  const strategyColumns = [
    {
      title: 'Name',
      dataIndex: 'name',
      key: 'name',
      render: (name: string, record: any) => (
        <a onClick={() => navigate(`/strategies/${record.id}`)}>{name}</a>
      ),
    },
    { title: 'Type', dataIndex: 'strategy_type', key: 'strategy_type' },
    { title: 'Pair', dataIndex: 'trading_pair', key: 'trading_pair' },
    {
      title: 'Status',
      dataIndex: 'status',
      key: 'status',
      render: (status: string) => {
        const colors: Record<string, string> = {
          running: 'green', stopped: 'default', error: 'red', starting: 'blue',
        }
        return <Tag color={colors[status] || 'default'}>{status}</Tag>
      },
    },
    {
      title: 'Mode',
      dataIndex: 'is_paper',
      key: 'is_paper',
      render: (isPaper: boolean) => (
        <Tag color={isPaper ? 'orange' : 'green'}>{isPaper ? 'Paper' : 'Live'}</Tag>
      ),
    },
  ]

  return (
    <div>
      <Title level={3}>Dashboard</Title>

      {/* Live trading warning */}
      {liveStrategies.length > 0 && (
        <Alert
          message={`${liveStrategies.length} strategy(ies) running with LIVE trading`}
          type="warning"
          showIcon
          icon={<WarningOutlined />}
          style={{ marginBottom: 16 }}
        />
      )}

      {/* Error alert */}
      {errorStrategies.length > 0 && (
        <Alert
          message={`${errorStrategies.length} strategy(ies) in error state`}
          type="error"
          showIcon
          style={{ marginBottom: 16 }}
          action={
            <Button size="small" onClick={() => navigate('/strategies')}>
              View
            </Button>
          }
        />
      )}

      {/* Summary Stats */}
      <Row gutter={[16, 16]} style={{ marginBottom: 24 }}>
        <Col xs={12} sm={6}>
          <Card>
            <Statistic
              title="Connected Exchanges"
              value={accounts?.length || 0}
              prefix={<BankOutlined />}
            />
          </Card>
        </Col>
        <Col xs={12} sm={6}>
          <Card>
            <Statistic
              title="Active Strategies"
              value={runningStrategies.length}
              valueStyle={{ color: runningStrategies.length > 0 ? '#52c41a' : undefined }}
              prefix={<PlayCircleOutlined />}
            />
          </Card>
        </Col>
        <Col xs={12} sm={6}>
          <Card>
            <Statistic
              title="Total Strategies"
              value={strategies?.length || 0}
              prefix={<RobotOutlined />}
            />
          </Card>
        </Col>
        <Col xs={12} sm={6}>
          <Card>
            <Statistic
              title="Backtests Run"
              value={completedBacktests.length}
              prefix={<ExperimentOutlined />}
            />
          </Card>
        </Col>
      </Row>

      <Row gutter={[16, 16]}>
        {/* Strategies Table */}
        <Col xs={24} lg={16}>
          <Card
            title="Strategies"
            extra={
              <Button type="primary" size="small" onClick={() => navigate('/strategies')}>
                Manage
              </Button>
            }
          >
            {strategies?.length ? (
              <Table
                dataSource={strategies}
                columns={strategyColumns}
                rowKey="id"
                pagination={false}
                size="small"
              />
            ) : (
              <Empty description="No strategies yet">
                <Button type="primary" onClick={() => navigate('/strategies')}>
                  Create Strategy
                </Button>
              </Empty>
            )}
          </Card>
        </Col>

        {/* Quick Actions & Recent Backtests */}
        <Col xs={24} lg={8}>
          <Card title="Quick Actions" style={{ marginBottom: 16 }}>
            <Space direction="vertical" style={{ width: '100%' }}>
              <Button block onClick={() => navigate('/strategies')}>
                New Strategy
              </Button>
              <Button block onClick={() => navigate('/backtests')}>
                Run Backtest
              </Button>
              <Button block onClick={() => navigate('/exchanges')}>
                Connect Exchange
              </Button>
              <Button block onClick={() => navigate('/market-data')}>
                View Market Data
              </Button>
            </Space>
          </Card>

          <Card title="Recent Backtests">
            {completedBacktests.length > 0 ? (
              <List
                size="small"
                dataSource={completedBacktests.slice(0, 5)}
                renderItem={(bt: any) => {
                  const ret = bt.results?.total_return_pct
                  return (
                    <List.Item
                      style={{ cursor: 'pointer' }}
                      onClick={() => navigate('/backtests')}
                    >
                      <List.Item.Meta
                        title={
                          <Space>
                            <Tag color={bt.status === 'completed' ? 'green' : 'red'}>
                              {bt.status}
                            </Tag>
                            {ret !== undefined && (
                              <Text style={{ color: ret >= 0 ? '#52c41a' : '#ff4d4f' }}>
                                {ret >= 0 ? '+' : ''}{ret}%
                              </Text>
                            )}
                          </Space>
                        }
                        description={new Date(bt.created_at).toLocaleString()}
                      />
                    </List.Item>
                  )
                }}
              />
            ) : (
              <Empty description="No backtests yet" image={Empty.PRESENTED_IMAGE_SIMPLE} />
            )}
          </Card>
        </Col>
      </Row>
    </div>
  )
}
