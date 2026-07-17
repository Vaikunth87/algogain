import { useQuery } from '@tanstack/react-query'
import { Card, Table, Tag, Typography, Row, Col, Statistic, Empty, Spin } from 'antd'
import { ExperimentOutlined } from '@ant-design/icons'
import api from '../services/api'

const { Title, Text, Paragraph } = Typography

interface PaperStrategy {
  strategy_id: string
  name: string
  strategy_type: string
  trading_pair: string
  status: string
  paper_mode: string
  position: number
  avg_entry: number | null
  mark_price: number | null
  realized_pnl: number
  unrealized_pnl: number
  total_pnl: number
  trade_count: number
  last_trade_at: string
}
interface PaperSummary {
  strategies: PaperStrategy[]
  totals: {
    realized_pnl: number
    unrealized_pnl: number
    total_pnl: number
    open_positions: number
    trade_count: number
  }
}

const pnl = (v: number) => (
  <Text style={v === 0 ? undefined : { color: v > 0 ? '#52c41a' : '#ff4d4f' }}>
    {v > 0 ? '+' : ''}${v.toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 })}
  </Text>
)

export default function PaperTrading() {
  const { data, isLoading } = useQuery<PaperSummary>({
    queryKey: ['paper-summary'],
    queryFn: () => api.get('/paper/summary').then((r) => r.data),
    refetchInterval: 10000,
  })

  const columns = [
    {
      title: 'Strategy', dataIndex: 'name', key: 'name',
      render: (name: string, r: PaperStrategy) => (
        <span>
          {name} <Tag color="geekblue" style={{ marginLeft: 4 }}>{r.strategy_type}</Tag>
        </span>
      ),
    },
    { title: 'Pair', dataIndex: 'trading_pair', key: 'trading_pair' },
    {
      title: 'Mode', dataIndex: 'paper_mode', key: 'paper_mode',
      render: (m: string) => <Tag color={m === 'simulated' ? 'blue' : 'orange'}>{m}</Tag>,
    },
    {
      title: 'Status', dataIndex: 'status', key: 'status',
      render: (s: string) => <Tag color={s === 'running' ? 'green' : 'default'}>{s}</Tag>,
    },
    {
      title: 'Position', dataIndex: 'position', key: 'position', align: 'right' as const,
      render: (p: number, r: PaperStrategy) =>
        p === 0 ? <Text type="secondary">flat</Text> : (
          <Text style={{ color: p > 0 ? '#52c41a' : '#ff4d4f' }}>
            {p > 0 ? 'LONG ' : 'SHORT '}{Math.abs(p)}
          </Text>
        ),
    },
    {
      title: 'Avg Entry', dataIndex: 'avg_entry', key: 'avg_entry', align: 'right' as const,
      render: (v: number | null) => (v == null ? '-' : `$${v.toLocaleString()}`),
    },
    {
      title: 'Mark', dataIndex: 'mark_price', key: 'mark_price', align: 'right' as const,
      render: (v: number | null) => (v == null ? '-' : `$${v.toLocaleString()}`),
    },
    { title: 'Realized', dataIndex: 'realized_pnl', key: 'realized_pnl', align: 'right' as const, render: pnl },
    { title: 'Unrealized', dataIndex: 'unrealized_pnl', key: 'unrealized_pnl', align: 'right' as const, render: pnl },
    {
      title: 'Total PnL', dataIndex: 'total_pnl', key: 'total_pnl', align: 'right' as const,
      render: (v: number) => <strong>{pnl(v)}</strong>,
    },
    { title: 'Trades', dataIndex: 'trade_count', key: 'trade_count', align: 'right' as const },
  ]

  if (isLoading) return <Card style={{ textAlign: 'center' }}><Spin size="large" /></Card>
  const t = data?.totals

  return (
    <div>
      <div style={{ display: 'flex', alignItems: 'center', gap: 10, marginBottom: 4 }}>
        <ExperimentOutlined style={{ fontSize: 22, color: '#1677ff' }} />
        <Title level={3} style={{ margin: 0 }}>Paper Trading</Title>
      </div>
      <Paragraph type="secondary" style={{ marginBottom: 20 }}>
        Live positions and PnL for strategies running in paper mode. Simulated fills are marked
        against the latest Delta market price; refreshes every 10s.
      </Paragraph>

      <Row gutter={[16, 16]} style={{ marginBottom: 20 }}>
        <Col xs={12} sm={6}>
          <Card>
            <Statistic
              title="Total PnL" value={t?.total_pnl ?? 0} precision={2} prefix="$"
              valueStyle={{ color: (t?.total_pnl ?? 0) >= 0 ? '#52c41a' : '#ff4d4f' }}
            />
          </Card>
        </Col>
        <Col xs={12} sm={6}>
          <Card><Statistic title="Realized" value={t?.realized_pnl ?? 0} precision={2} prefix="$" /></Card>
        </Col>
        <Col xs={12} sm={6}>
          <Card><Statistic title="Unrealized" value={t?.unrealized_pnl ?? 0} precision={2} prefix="$" /></Card>
        </Col>
        <Col xs={12} sm={6}>
          <Card><Statistic title="Open positions" value={t?.open_positions ?? 0} /></Card>
        </Col>
      </Row>

      <Card>
        {data?.strategies.length ? (
          <Table
            dataSource={data.strategies}
            columns={columns}
            rowKey="strategy_id"
            pagination={false}
            size="small"
          />
        ) : (
          <Empty description="No paper trades yet. Start a strategy in paper mode to see positions here." />
        )}
      </Card>
    </div>
  )
}
