import { useState } from 'react'
import { useNavigate } from 'react-router-dom'
import { useQuery, useMutation, useQueryClient } from '@tanstack/react-query'
import {
  Card,
  Button,
  Table,
  Modal,
  Form,
  Input,
  Select,
  Switch,
  Tag,
  Typography,
  message,
  Steps,
  InputNumber,
  Space,
  Alert,
} from 'antd'
import { PlusOutlined, PlayCircleOutlined, PauseCircleOutlined } from '@ant-design/icons'
import api from '../services/api'

const { Title, Text } = Typography

export default function StrategyBuilder() {
  const [modalOpen, setModalOpen] = useState(false)
  const [step, setStep] = useState(0)
  const [form] = Form.useForm()
  const strategyType = Form.useWatch('strategy_type', form)
  const isPaper = Form.useWatch('is_paper', form)
  const selectedAccountId = Form.useWatch('account_id', form)
  const navigate = useNavigate()
  const queryClient = useQueryClient()

  const { data: strategies, isLoading } = useQuery({
    queryKey: ['strategies'],
    queryFn: () => api.get('/strategies').then((r) => r.data),
  })

  const { data: accounts } = useQuery({
    queryKey: ['accounts'],
    queryFn: () => api.get('/accounts').then((r) => r.data),
  })

  const { data: templates } = useQuery({
    queryKey: ['strategy-templates'],
    queryFn: () => api.get('/strategies/templates').then((r) => r.data),
  })

  const createMutation = useMutation({
    mutationFn: (values: any) => api.post('/strategies', values),
    onSuccess: () => {
      message.success('Strategy created')
      queryClient.invalidateQueries({ queryKey: ['strategies'] })
      setModalOpen(false)
      form.resetFields()
      setStep(0)
    },
    onError: (err: any) => message.error(err.response?.data?.detail || 'Failed to create strategy'),
  })

  const startMutation = useMutation({
    mutationFn: (id: string) => api.post(`/strategies/${id}/start`),
    onSuccess: () => {
      message.success('Strategy started')
      queryClient.invalidateQueries({ queryKey: ['strategies'] })
    },
  })

  const stopMutation = useMutation({
    mutationFn: (id: string) => api.post(`/strategies/${id}/stop`),
    onSuccess: () => {
      message.success('Strategy stopped')
      queryClient.invalidateQueries({ queryKey: ['strategies'] })
    },
  })

  const columns = [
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
    {
      title: 'Actions',
      key: 'actions',
      render: (_: any, record: any) => (
        <Space>
          {record.status === 'running' || record.status === 'starting' ? (
            <Button size="small" icon={<PauseCircleOutlined />} onClick={() => stopMutation.mutate(record.id)}>
              Stop
            </Button>
          ) : (
            <Button size="small" type="primary" icon={<PlayCircleOutlined />} onClick={() => startMutation.mutate(record.id)}>
              Start
            </Button>
          )}
        </Space>
      ),
    },
  ]

  const handleCreate = () => {
    const values = form.getFieldsValue(true)
    createMutation.mutate({
      name: values.name,
      strategy_type: values.strategy_type,
      account_id: values.account_id,
      trading_pair: values.trading_pair,
      config: values.config || {},
      is_paper: values.is_paper ?? true,
    })
  }

  return (
    <div>
      <div style={{ display: 'flex', justifyContent: 'space-between', marginBottom: 16 }}>
        <Title level={3}>Strategies</Title>
        <Button type="primary" icon={<PlusOutlined />} onClick={() => setModalOpen(true)}>
          New Strategy
        </Button>
      </div>

      <Card>
        <Table
          dataSource={strategies}
          columns={columns}
          rowKey="id"
          loading={isLoading}
          pagination={false}
        />
      </Card>

      <Modal
        title="Create Strategy"
        open={modalOpen}
        onCancel={() => { setModalOpen(false); setStep(0) }}
        width={600}
        footer={
          <Space>
            {step > 0 && <Button onClick={() => setStep(step - 1)}>Back</Button>}
            {step < 2 ? (
              <Button type="primary" onClick={() => setStep(step + 1)}>Next</Button>
            ) : (
              <Button type="primary" onClick={handleCreate} loading={createMutation.isPending}>Create</Button>
            )}
          </Space>
        }
      >
        <Steps current={step} size="small" style={{ marginBottom: 24 }} items={[
          { title: 'Type' },
          { title: 'Exchange' },
          { title: 'Configure' },
        ]} />

        <Form form={form} layout="vertical">
          {step === 0 && (
            <>
              <Form.Item name="strategy_type" label="Strategy Type" rules={[{ required: true }]}>
                <Select placeholder="Select strategy type">
                  {templates && Object.entries(templates).map(([key, tmpl]: [string, any]) => (
                    <Select.Option key={key} value={key}>{tmpl.name}</Select.Option>
                  ))}
                </Select>
              </Form.Item>
              <Form.Item name="name" label="Strategy Name" rules={[{ required: true }]}>
                <Input placeholder="e.g., BTC Grid Bot" />
              </Form.Item>
            </>
          )}

          {step === 1 && (
            <>
              <Form.Item name="account_id" label="Exchange Account (optional for paper/backtest strategies)">
                <Select placeholder="Select exchange account (leave blank for backtest only)" allowClear>
                  {accounts?.map((acc: any) => (
                    <Select.Option key={acc.id} value={acc.id}>
                      {acc.exchange} - {acc.label || acc.id.slice(0, 8)}
                    </Select.Option>
                  ))}
                </Select>
              </Form.Item>
              <Form.Item name="trading_pair" label="Trading Pair" rules={[{ required: true }]}>
                <Select placeholder="Select trading pair">
                  {(() => {
                    const selectedAccount = accounts?.find((a: any) => a.id === selectedAccountId)
                    const exchange = selectedAccount?.exchange || 'delta_exchange'
                    const pairs = exchange === 'coindcx'
                      ? ['BTCUSDT', 'ETHUSDT', 'SOLUSDT', 'XRPUSDT', 'DOGEUSDT', 'ADAUSDT', 'MATICUSDT']
                      : ['BTCUSD', 'ETHUSD', 'SOLUSD', 'XRPUSD', 'DOGEUSD']
                    return pairs.map((p) => (
                      <Select.Option key={p} value={p}>{p}</Select.Option>
                    ))
                  })()}
                </Select>
              </Form.Item>
            </>
          )}

          {step === 2 && (
            <>
              <Form.Item name="is_paper" label="Paper Trading" valuePropName="checked" initialValue={true}>
                <Switch checkedChildren="Paper" unCheckedChildren="Live" />
              </Form.Item>
              {isPaper !== false && (
                <Form.Item
                  name={['config', 'paper_mode']}
                  label="Paper execution"
                  initialValue="simulated"
                  tooltip="Simulated: fills synthesized instantly at market price. Testnet: orders routed to Delta's testnet exchange."
                >
                  <Select>
                    <Select.Option value="simulated">Simulated fills (recommended)</Select.Option>
                    <Select.Option value="testnet">Delta testnet orders</Select.Option>
                  </Select>
                </Form.Item>
              )}
              {isPaper === false && (
                <Alert
                  message="Live Trading"
                  description="This strategy will trade with REAL funds on the exchange. Make sure you've tested your configuration with Paper Trading first."
                  type="error"
                  showIcon
                  style={{ marginBottom: 16 }}
                />
              )}

              {/* DCA config */}
              {strategyType === 'dca' && (
                <>
                  <Form.Item name={['config', 'order_amount']} label="Order Amount" initialValue={0.001}>
                    <InputNumber min={0.0001} step={0.001} style={{ width: '100%' }} />
                  </Form.Item>
                  <Form.Item name={['config', 'interval_seconds']} label="Interval (seconds)" initialValue={3600}>
                    <InputNumber min={60} step={60} style={{ width: '100%' }} />
                  </Form.Item>
                  <Form.Item name={['config', 'side']} label="Side" initialValue="buy">
                    <Select>
                      <Select.Option value="buy">Buy</Select.Option>
                      <Select.Option value="sell">Sell</Select.Option>
                    </Select>
                  </Form.Item>
                  <Form.Item name={['config', 'use_limit_order']} label="Use Limit Orders" valuePropName="checked" initialValue={false}>
                    <Switch />
                  </Form.Item>
                </>
              )}

              {/* Grid config */}
              {strategyType === 'grid' && (
                <>
                  <Form.Item name={['config', 'upper_price']} label="Upper Price (0 = auto)" initialValue={0}>
                    <InputNumber min={0} step={100} style={{ width: '100%' }} />
                  </Form.Item>
                  <Form.Item name={['config', 'lower_price']} label="Lower Price (0 = auto)" initialValue={0}>
                    <InputNumber min={0} step={100} style={{ width: '100%' }} />
                  </Form.Item>
                  <Form.Item name={['config', 'grid_levels']} label="Grid Levels" initialValue={10}>
                    <InputNumber min={3} max={50} style={{ width: '100%' }} />
                  </Form.Item>
                  <Form.Item name={['config', 'order_amount']} label="Order Amount per Level" initialValue={0.01}>
                    <InputNumber min={0.0001} step={0.01} style={{ width: '100%' }} />
                  </Form.Item>
                </>
              )}

              {/* Market Making config */}
              {strategyType === 'market_making' && (
                <>
                  <Form.Item name={['config', 'bid_spread']} label="Bid Spread (%)" initialValue={0.01}>
                    <InputNumber min={0.001} max={0.5} step={0.005} style={{ width: '100%' }} />
                  </Form.Item>
                  <Form.Item name={['config', 'ask_spread']} label="Ask Spread (%)" initialValue={0.01}>
                    <InputNumber min={0.001} max={0.5} step={0.005} style={{ width: '100%' }} />
                  </Form.Item>
                  <Form.Item name={['config', 'order_amount']} label="Order Amount" initialValue={0.01}>
                    <InputNumber min={0.0001} step={0.01} style={{ width: '100%' }} />
                  </Form.Item>
                  <Form.Item name={['config', 'order_refresh_time']} label="Refresh Interval (seconds)" initialValue={30}>
                    <InputNumber min={5} max={300} style={{ width: '100%' }} />
                  </Form.Item>
                </>
              )}

              {/* Supertrend config */}
              {strategyType === 'supertrend' && (
                <>
                  <Form.Item name={['config', 'period']} label="ATR Period" initialValue={10}>
                    <InputNumber min={3} max={50} style={{ width: '100%' }} />
                  </Form.Item>
                  <Form.Item name={['config', 'multiplier']} label="Multiplier" initialValue={3.0}>
                    <InputNumber min={0.5} max={10} step={0.5} style={{ width: '100%' }} />
                  </Form.Item>
                  <Form.Item
                    name={['config', 'order_value']}
                    label="Position Size (USD) — set same as Initial Capital to match TradingView"
                    initialValue={150000}
                  >
                    <InputNumber min={100} step={1000} style={{ width: '100%' }} formatter={(v) => `$ ${v}`.replace(/\B(?=(\d{3})+(?!\d))/g, ',')} />
                  </Form.Item>
                </>
              )}

              {/* Bollinger Bands config */}
              {strategyType === 'bollinger' && (
                <>
                  <Form.Item name={['config', 'period']} label="BB Length (SMA period)" initialValue={20}>
                    <InputNumber min={2} max={200} style={{ width: '100%' }} />
                  </Form.Item>
                  <Form.Item name={['config', 'multiplier']} label="Std Dev Multiplier" initialValue={2.0}>
                    <InputNumber min={0.5} max={10} step={0.5} style={{ width: '100%' }} />
                  </Form.Item>
                  <Form.Item
                    name={['config', 'order_amount']}
                    label="Position Size (BTC) — TradingView's export uses 1"
                    initialValue={1}
                  >
                    <InputNumber min={0.001} step={0.1} style={{ width: '100%' }} />
                  </Form.Item>
                </>
              )}

              {/* BTC 30m Trend-v2 config */}
              {strategyType === 'trend_v2' && (
                <>
                  <Form.Item name={['config', 'rsi_period']} label="RSI Period" initialValue={21}>
                    <InputNumber min={2} max={100} style={{ width: '100%' }} />
                  </Form.Item>
                  <Form.Item name={['config', 'rsi_ob']} label="RSI Overbought" initialValue={70}>
                    <InputNumber min={50} max={99} style={{ width: '100%' }} />
                  </Form.Item>
                  <Form.Item name={['config', 'bb_len']} label="BB Length" initialValue={10}>
                    <InputNumber min={2} max={100} style={{ width: '100%' }} />
                  </Form.Item>
                  <Form.Item name={['config', 'bb_mult']} label="BB Multiplier" initialValue={2.0}>
                    <InputNumber min={0.5} max={10} step={0.5} style={{ width: '100%' }} />
                  </Form.Item>
                  <Form.Item name={['config', 'atr_len']} label="ATR Length" initialValue={10}>
                    <InputNumber min={2} max={100} style={{ width: '100%' }} />
                  </Form.Item>
                  <Form.Item name={['config', 'risk_mult']} label="ATR Stop ×" initialValue={3.0}>
                    <InputNumber min={0.5} max={20} step={0.5} style={{ width: '100%' }} />
                  </Form.Item>
                  <Form.Item name={['config', 'reward_mult']} label="ATR Target ×" initialValue={4.0}>
                    <InputNumber min={0.5} max={20} step={0.5} style={{ width: '100%' }} />
                  </Form.Item>
                  <Form.Item name={['config', 'order_amount']} label="Position Size (BTC)" initialValue={0.005}>
                    <InputNumber min={0.001} step={0.001} style={{ width: '100%' }} />
                  </Form.Item>
                </>
              )}

              {/* RSI config */}
              {strategyType === 'rsi' && (
                <>
                  <Form.Item name={['config', 'period']} label="RSI Length" initialValue={14}>
                    <InputNumber min={2} max={100} style={{ width: '100%' }} />
                  </Form.Item>
                  <Form.Item name={['config', 'oversold']} label="Oversold" initialValue={30}>
                    <InputNumber min={1} max={49} style={{ width: '100%' }} />
                  </Form.Item>
                  <Form.Item name={['config', 'overbought']} label="Overbought" initialValue={70}>
                    <InputNumber min={51} max={99} style={{ width: '100%' }} />
                  </Form.Item>
                  <Form.Item
                    name={['config', 'order_amount']}
                    label="Position Size (BTC) — TradingView's export uses 1"
                    initialValue={1}
                  >
                    <InputNumber min={0.001} step={0.1} style={{ width: '100%' }} />
                  </Form.Item>
                </>
              )}

              {/* Custom Script */}
              {strategyType === 'custom_script' && (
                <Text type="secondary">
                  Custom scripts can be uploaded after creating the strategy from the detail page.
                </Text>
              )}
            </>
          )}
        </Form>
      </Modal>
    </div>
  )
}
