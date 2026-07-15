import { useQuery } from '@tanstack/react-query'
import { Card, Table, Tag, Typography, Row, Col, Statistic, Alert, Spin, Empty } from 'antd'
import { ExperimentOutlined } from '@ant-design/icons'
import api from '../services/api'

const { Title, Text, Paragraph } = Typography

interface TfResult {
  timeframe: string
  tv_trades: number
  matched: number
  match_pct: number
  avg_price_delta: number
}
interface StrategyValidation {
  strategy: string
  strategy_type: string
  tv_strategy: string
  window: string
  settings: string
  results: TfResult[]
}
interface ValidationResponse {
  strategies: StrategyValidation[]
  notes: string[]
  totals: { matched: number; tv_trades: number; match_pct: number }
}

function matchColor(pct: number) {
  if (pct >= 99.5) return '#52c41a'
  if (pct >= 98) return '#73d13d'
  if (pct >= 95) return '#faad14'
  return '#ff4d4f'
}

const tfColumns = [
  { title: 'Timeframe', dataIndex: 'timeframe', key: 'timeframe',
    render: (t: string) => <Tag>{t}</Tag> },
  { title: 'TV Trades', dataIndex: 'tv_trades', key: 'tv_trades',
    align: 'right' as const },
  { title: 'Matched', dataIndex: 'matched', key: 'matched', align: 'right' as const },
  {
    title: 'Match', dataIndex: 'match_pct', key: 'match_pct', align: 'right' as const,
    render: (pct: number) => (
      <Text strong style={{ color: matchColor(pct) }}>{pct.toFixed(1)}%</Text>
    ),
  },
  {
    title: 'Avg Price Δ', dataIndex: 'avg_price_delta', key: 'avg_price_delta',
    align: 'right' as const,
    render: (d: number) => <Text type={d === 0 ? 'success' : undefined}>${d.toFixed(2)}</Text>,
  },
]

export default function Validation() {
  const { data, isLoading, error } = useQuery<ValidationResponse>({
    queryKey: ['admin-validation'],
    queryFn: () => api.get('/admin/validation').then((r) => r.data),
  })

  if (isLoading) return <Card style={{ textAlign: 'center' }}><Spin size="large" /></Card>
  if (error || !data) return <Empty description="Validation data unavailable" />

  return (
    <div>
      <div style={{ display: 'flex', alignItems: 'center', gap: 10, marginBottom: 4 }}>
        <ExperimentOutlined style={{ fontSize: 22, color: '#1677ff' }} />
        <Title level={3} style={{ margin: 0 }}>TradingView Validation</Title>
        <Tag color="blue">Admin · internal testing</Tag>
      </div>
      <Paragraph type="secondary" style={{ marginBottom: 20 }}>
        How closely each in-app strategy reproduces its TradingView reference export.
        Prices are Delta Exchange BTCUSD, proven identical to TradingView's DELTAIN:BTCUSD.P feed.
      </Paragraph>

      <Row gutter={[16, 16]} style={{ marginBottom: 20 }}>
        <Col xs={12} sm={6}>
          <Card><Statistic title="Strategies validated" value={data.strategies.length} /></Card>
        </Col>
        <Col xs={12} sm={6}>
          <Card><Statistic title="TV trades compared" value={data.totals.tv_trades} /></Card>
        </Col>
        <Col xs={12} sm={6}>
          <Card>
            <Statistic
              title="Overall match"
              value={data.totals.match_pct}
              suffix="%"
              precision={1}
              valueStyle={{ color: matchColor(data.totals.match_pct) }}
            />
          </Card>
        </Col>
        <Col xs={12} sm={6}>
          <Card><Statistic title="Matched trades" value={data.totals.matched} /></Card>
        </Col>
      </Row>

      {data.strategies.map((s) => {
        const matched = s.results.reduce((a, r) => a + r.matched, 0)
        const tv = s.results.reduce((a, r) => a + r.tv_trades, 0)
        const pct = tv ? (100 * matched / tv) : 0
        return (
          <Card
            key={s.strategy}
            style={{ marginBottom: 16 }}
            title={
              <div style={{ display: 'flex', alignItems: 'center', gap: 10 }}>
                <span>{s.strategy}</span>
                <Tag color="geekblue">{s.strategy_type}</Tag>
                <Text type="secondary" style={{ fontWeight: 400, fontSize: 13 }}>
                  vs {s.tv_strategy}
                </Text>
              </div>
            }
            extra={<Text strong style={{ color: matchColor(pct) }}>{pct.toFixed(1)}% match</Text>}
          >
            <div style={{ marginBottom: 12 }}>
              <Text type="secondary">{s.window} · {s.settings}</Text>
            </div>
            <Table
              dataSource={s.results}
              columns={tfColumns}
              rowKey="timeframe"
              pagination={false}
              size="small"
            />
          </Card>
        )
      })}

      <Card title="Notes" size="small">
        {data.notes.map((n, i) => (
          <Alert key={i} type="info" showIcon style={{ marginBottom: i < data.notes.length - 1 ? 8 : 0 }} message={n} />
        ))}
      </Card>
    </div>
  )
}
