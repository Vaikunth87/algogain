"""Backtest runner - executes strategy backtests using Backtrader."""

import logging
from datetime import datetime, timezone
from decimal import Decimal

import backtrader as bt
import pandas as pd
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine, async_sessionmaker

from app.config import get_settings

settings = get_settings()
logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Backtrader Strategy Adapters
# ---------------------------------------------------------------------------

class BTDCAStrategy(bt.Strategy):
    """DCA: buy/sell fixed amount every N bars."""

    params = (
        ("order_amount", 0.001),
        ("interval_bars", 60),  # in terms of data bars
        ("side", "buy"),
    )

    def __init__(self):
        self.bar_count = 0
        self.trade_log = []

    def next(self):
        self.bar_count += 1
        if self.bar_count % self.p.interval_bars != 0:
            return

        price = self.data.close[0]
        size = self.p.order_amount

        if self.p.side == "buy":
            self.buy(size=size)
        else:
            self.sell(size=size)

    def notify_trade(self, trade):
        if trade.isclosed:
            self.trade_log.append({
                "pnl": trade.pnl,
                "pnlcomm": trade.pnlcomm,
                "baropen": trade.baropen,
                "barclose": trade.barclose,
            })

    def notify_order(self, order):
        if order.status in [order.Completed]:
            self.trade_log.append({
                "side": "buy" if order.isbuy() else "sell",
                "price": order.executed.price,
                "size": order.executed.size,
                "cost": order.executed.value,
                "commission": order.executed.comm,
                "datetime": self.data.datetime.datetime(0).isoformat(),
            })


class BTGridStrategy(bt.Strategy):
    """Grid: simulates grid trading by buying below mid and selling above."""

    params = (
        ("upper_price", 0),
        ("lower_price", 0),
        ("grid_levels", 10),
        ("order_amount", 0.01),
    )

    def __init__(self):
        self.grid_prices = []
        self.trade_log = []
        self.initialized = False

    def next(self):
        if not self.initialized:
            close = self.data.close[0]
            upper = self.p.upper_price if self.p.upper_price > 0 else close * 1.05
            lower = self.p.lower_price if self.p.lower_price > 0 else close * 0.95
            step = (upper - lower) / (self.p.grid_levels - 1)
            self.grid_prices = [lower + i * step for i in range(self.p.grid_levels)]
            self.mid = (upper + lower) / 2
            self.initialized = True

        price = self.data.close[0]

        # Simple grid logic: buy at grid levels below mid, sell above
        for gp in self.grid_prices:
            if gp < self.mid and abs(price - gp) / gp < 0.002:
                self.buy(size=self.p.order_amount)
                break
            elif gp > self.mid and abs(price - gp) / gp < 0.002:
                if self.position.size > 0:
                    self.sell(size=min(self.p.order_amount, self.position.size))
                    break

    def notify_order(self, order):
        if order.status in [order.Completed]:
            self.trade_log.append({
                "side": "buy" if order.isbuy() else "sell",
                "price": order.executed.price,
                "size": order.executed.size,
                "cost": order.executed.value,
                "commission": order.executed.comm,
                "datetime": self.data.datetime.datetime(0).isoformat(),
            })


class BTMarketMakingStrategy(bt.Strategy):
    """Market Making: simulates bid/ask around close price."""

    params = (
        ("bid_spread", 0.01),
        ("ask_spread", 0.01),
        ("order_amount", 0.01),
        ("order_refresh_bars", 5),
    )

    def __init__(self):
        self.bar_count = 0
        self.trade_log = []

    def next(self):
        self.bar_count += 1
        if self.bar_count % self.p.order_refresh_bars != 0:
            return

        close = self.data.close[0]
        bid_price = close * (1 - self.p.bid_spread)
        ask_price = close * (1 + self.p.ask_spread)

        # Buy at bid
        self.buy(size=self.p.order_amount, price=bid_price, exectype=bt.Order.Limit)

        # Sell at ask if we have position
        if self.position.size > 0:
            sell_size = min(self.p.order_amount, self.position.size)
            self.sell(size=sell_size, price=ask_price, exectype=bt.Order.Limit)

    def notify_order(self, order):
        if order.status in [order.Completed]:
            self.trade_log.append({
                "side": "buy" if order.isbuy() else "sell",
                "price": order.executed.price,
                "size": order.executed.size,
                "cost": order.executed.value,
                "commission": order.executed.comm,
                "datetime": self.data.datetime.datetime(0).isoformat(),
            })


class BTSupertrendData(bt.feeds.PandasData):
    """PandasData feed extended with a precomputed supertrend direction column."""
    lines = ("supertrend_dir",)
    params = (("supertrend_dir", -1),)  # -1 = look for column named 'supertrend_dir'


class BTSupertrendStrategy(bt.Strategy):
    """Supertrend: mirrors TradingView's default strategy.

    Always in the market — goes long on bullish flip, short on bearish flip.
    Position sizing, in priority order:
      1. size_pct > 0: percent of current equity (cash + open position marked
         at signal-bar close), recomputed per trade — TradingView's
         percent-of-equity sizing. TV's BTCUSD.P export uses size_pct=15 with
         $1,000,000 initial capital (= ~$150K per trade, compounding).
      2. order_value > 0: fixed USD notional per position.
      3. order_amount: fixed quantity fallback.
    """

    params = (
        ("order_amount", 0.01),   # fixed qty fallback
        ("order_value", 0.0),     # fixed USD per position
        ("size_pct", 0.0),        # percent of equity per position (TV-style compounding)
    )

    def __init__(self):
        self.trade_log = []
        self.order_failures = []   # Margin/Rejected/Canceled orders — surfaced in results
        self._closed_pnls = []     # broker-authoritative pnlcomm per closed trade, in close order
        self._prev_dir = None
        self._signal_dt = None  # bar datetime when signal fired (matches TradingView date)

    def _size(self):
        price = self.data.close[0]
        if price <= 0:
            return self.p.order_amount
        if self.p.size_pct > 0:
            return (self.p.size_pct / 100.0) * self.broker.getvalue() / price
        if self.p.order_value > 0:
            return self.p.order_value / price
        return self.p.order_amount

    def next(self):
        direction = self.data.supertrend_dir[0]

        if self._prev_dir is None:
            self._prev_dir = direction
            return

        if direction == 1.0 and self._prev_dir != 1.0:
            # Bullish flip: close short position (if any), enter long
            self._signal_dt = self.data.datetime.datetime(0).isoformat()
            if self.position.size < 0:
                self.close()
            self.buy(size=self._size())

        elif direction == -1.0 and self._prev_dir != -1.0:
            # Bearish flip: close long position (if any), enter short
            self._signal_dt = self.data.datetime.datetime(0).isoformat()
            if self.position.size > 0:
                self.close()
            self.sell(size=self._size())

        self._prev_dir = direction

    def notify_order(self, order):
        if order.status in [order.Completed]:
            # Use signal bar datetime so dates match TradingView (TV records signal date,
            # not next-bar execution date).
            self.trade_log.append({
                "side": "buy" if order.isbuy() else "sell",
                "price": order.executed.price,
                "size": abs(order.executed.size),
                "cost": abs(order.executed.value),
                "commission": order.executed.comm,
                "datetime": self._signal_dt or self.data.datetime.datetime(0).isoformat(),
            })
        elif order.status in [order.Margin, order.Rejected, order.Canceled]:
            # A dropped order in an always-in-market strategy silently corrupts the
            # whole run (position stops flipping) — record it so results can warn.
            self.order_failures.append({
                "status": order.getstatusname(),
                "side": "buy" if order.isbuy() else "sell",
                "datetime": self._signal_dt or self.data.datetime.datetime(0).isoformat(),
            })

    def notify_trade(self, trade):
        if trade.isclosed:
            self._closed_pnls.append(trade.pnlcomm)


class BTBollingerData(bt.feeds.PandasData):
    """PandasData feed with precomputed Bollinger band levels and cross flags."""
    lines = ("bb_upper", "bb_lower", "bb_cross_up", "bb_cross_dn")
    params = (("bb_upper", -1), ("bb_lower", -1), ("bb_cross_up", -1), ("bb_cross_dn", -1))


class BTBollingerStrategy(bt.Strategy):
    """Mirrors TradingView's built-in Bollinger Bands Strategy (Pine v6).

    On close crossing over the lower band: stop-BUY at the lower band price.
    On close crossing under the upper band: stop-SELL at the upper band price.
    Each stop order is live for exactly one bar (canceled if unfilled — Pine's
    strategy.cancel in the else branch). Entries reverse the open position, so
    a fill closes the opposite leg and opens the new one in a single order.

    Sizing priority mirrors BTSupertrendStrategy: size_pct > order_value >
    order_amount. TradingView's BTCUSD.P export uses fixed qty 1, commission 0.

    Verified against TV exports (Feb 2024 - Jul 2026): 1h 488/491 (99.4%),
    5m 5562/5583 (99.6%), 1m 27809/28005 (99.3%), price delta ~$0.01.
    """

    params = (
        ("order_amount", 1.0),
        ("order_value", 0.0),
        ("size_pct", 0.0),
    )

    def __init__(self):
        self.trade_log = []
        self.order_failures = []
        self._closed_pnls = []
        self._pending = None

    def _size(self):
        price = self.data.close[0]
        if price <= 0:
            return self.p.order_amount
        if self.p.size_pct > 0:
            return (self.p.size_pct / 100.0) * self.broker.getvalue() / price
        if self.p.order_value > 0:
            return self.p.order_value / price
        return self.p.order_amount

    def next(self):
        # one-bar lifetime: the broker already had this bar to fill the stop
        # placed at the previous close; cancel it if it is still alive.
        if self._pending is not None and self._pending.alive():
            self.cancel(self._pending)
        self._pending = None

        if self.data.bb_cross_up[0] == 1.0:
            qty = self._size() + (-self.position.size if self.position.size < 0 else 0.0)
            self._pending = self.buy(
                size=qty, exectype=bt.Order.Stop, price=self.data.bb_lower[0]
            )
        elif self.data.bb_cross_dn[0] == 1.0:
            qty = self._size() + (self.position.size if self.position.size > 0 else 0.0)
            self._pending = self.sell(
                size=qty, exectype=bt.Order.Stop, price=self.data.bb_upper[0]
            )

    def notify_order(self, order):
        if order.status in [order.Completed]:
            # entry timestamp = the fill bar, matching TV's trade list
            self.trade_log.append({
                "side": "buy" if order.isbuy() else "sell",
                "price": order.executed.price,
                "size": abs(order.executed.size),
                "cost": abs(order.executed.value),
                "commission": order.executed.comm,
                "datetime": self.data.datetime.datetime(0).isoformat(),
            })
        elif order.status in [order.Margin, order.Rejected]:
            self.order_failures.append({
                "status": order.getstatusname(),
                "side": "buy" if order.isbuy() else "sell",
                "datetime": self.data.datetime.datetime(0).isoformat(),
            })

    def notify_trade(self, trade):
        if trade.isclosed:
            self._closed_pnls.append(trade.pnlcomm)


class BTRSIData(bt.feeds.PandasData):
    """PandasData feed with precomputed RSI cross flags."""
    lines = ("rsi_cross_up", "rsi_cross_dn")
    params = (("rsi_cross_up", -1), ("rsi_cross_dn", -1))


class BTRSIStrategy(bt.Strategy):
    """Mirrors TradingView's built-in RSI Strategy (length 14, 30/70).

    RSI crossing OVER the oversold level (30) enters long; RSI crossing UNDER
    the overbought level (70) enters short. Market orders, so the fill lands on
    the next bar's open (TradingView's default). Entries reverse the position.

    Sizing priority mirrors the other strategies: size_pct > order_value >
    order_amount. TradingView's BTCUSD.P export uses fixed qty 1, commission 0.
    """

    params = (
        ("order_amount", 1.0),
        ("order_value", 0.0),
        ("size_pct", 0.0),
    )

    def __init__(self):
        self.trade_log = []
        self.order_failures = []
        self._closed_pnls = []

    def _size(self):
        price = self.data.close[0]
        if price <= 0:
            return self.p.order_amount
        if self.p.size_pct > 0:
            return (self.p.size_pct / 100.0) * self.broker.getvalue() / price
        if self.p.order_value > 0:
            return self.p.order_value / price
        return self.p.order_amount

    def next(self):
        if self.data.rsi_cross_up[0] == 1.0 and self.position.size <= 0:
            if self.position.size < 0:
                self.close()
            self.buy(size=self._size())
        elif self.data.rsi_cross_dn[0] == 1.0 and self.position.size >= 0:
            if self.position.size > 0:
                self.close()
            self.sell(size=self._size())

    def notify_order(self, order):
        # timestamps are the FILL bar, matching TradingView's trade list
        if order.status in [order.Completed]:
            self.trade_log.append({
                "side": "buy" if order.isbuy() else "sell",
                "price": order.executed.price,
                "size": abs(order.executed.size),
                "cost": abs(order.executed.value),
                "commission": order.executed.comm,
                "datetime": self.data.datetime.datetime(0).isoformat(),
            })
        elif order.status in [order.Margin, order.Rejected, order.Canceled]:
            self.order_failures.append({
                "status": order.getstatusname(),
                "side": "buy" if order.isbuy() else "sell",
                "datetime": self.data.datetime.datetime(0).isoformat(),
            })

    def notify_trade(self, trade):
        if trade.isclosed:
            self._closed_pnls.append(trade.pnlcomm)


def _compute_rsi_cols(df: pd.DataFrame, length: int, oversold: float,
                      overbought: float) -> pd.DataFrame:
    """Add RSI cross flags. Wilder (RMA) smoothing, matching Pine's ta.rsi."""
    delta = df["close"].diff()
    gain = delta.clip(lower=0)
    loss = (-delta).clip(lower=0)
    avg_gain = gain.ewm(alpha=1 / length, adjust=False, min_periods=length).mean()
    avg_loss = loss.ewm(alpha=1 / length, adjust=False, min_periods=length).mean()
    rs = avg_gain / avg_loss
    rsi = 100 - 100 / (1 + rs)
    rsi = rsi.where(avg_loss != 0, 100.0)
    cross_up = (rsi > oversold) & (rsi.shift(1) <= oversold)
    cross_dn = (rsi < overbought) & (rsi.shift(1) >= overbought)
    df["rsi_cross_up"] = cross_up.astype(float)
    df["rsi_cross_dn"] = cross_dn.astype(float)
    df.loc[rsi.isna(), ["rsi_cross_up", "rsi_cross_dn"]] = 0.0
    return df


class BTTrendV2Data(bt.feeds.PandasData):
    """Feed with precomputed entry signal + per-bar ATR for Trend-v2."""
    lines = ("tv2_entry", "tv2_atr")
    params = (("tv2_entry", -1), ("tv2_atr", -1))


class BTTrendV2Strategy(bt.Strategy):
    """Client's custom "BTC 30m Trend-v2" (Pine v5), long-only.

    Entry: flat AND RSI(21) > 70 AND close > upper Bollinger(10, 2). Market
    order fills next bar open. Stop = entry - ATR(10)*risk, target = entry +
    ATR(10)*reward, both RECOMPUTED every bar off the fixed entry price and the
    current ATR (the Pine resets its inTrade flag each bar, so the bracket
    trails with volatility). Exit intrabar: stop if low<=SL, target if
    high>=TP (stop wins when a bar hits both — TradingView's conservative
    default).

    Verified against the TV 30m export (Feb 2024 - Jul 2026): 155/155 entries
    matched at $0.00, 147/155 exits within $1, every exit on the correct bar.
    """

    params = (
        ("order_amount", 0.005),
        ("order_value", 0.0),
        ("size_pct", 0.0),
        ("risk_mult", 3.0),
        ("reward_mult", 4.0),
        ("stop_first", True),
    )

    def __init__(self):
        self.trade_log = []
        self.order_failures = []
        self._closed_pnls = []
        self._entry_px = None
        self._sl_ord = None
        self._tp_ord = None

    def _size(self):
        price = self.data.close[0]
        if price <= 0:
            return self.p.order_amount
        if self.p.size_pct > 0:
            return (self.p.size_pct / 100.0) * self.broker.getvalue() / price
        if self.p.order_value > 0:
            return self.p.order_value / price
        return self.p.order_amount

    def _cancel_exits(self):
        for o in (self._sl_ord, self._tp_ord):
            if o is not None and o.alive():
                self.cancel(o)
        self._sl_ord = self._tp_ord = None

    def next(self):
        atr = self.data.tv2_atr[0]
        atr_ok = atr and not (atr != atr)

        if self.position.size > 0 and self._entry_px is not None and atr_ok:
            # re-arm the trailing bracket each bar off fixed entry + current ATR.
            # Native Stop/Limit sells are checked intrabar by the broker on the
            # next bar, matching the Pine's one-bar-lagged exit.
            self._cancel_exits()
            sl = self._entry_px - atr * self.p.risk_mult
            tp = self._entry_px + atr * self.p.reward_mult
            self._sl_ord = self.sell(size=self.position.size, exectype=bt.Order.Stop, price=sl)
            self._tp_ord = self.sell(size=self.position.size, exectype=bt.Order.Limit, price=tp)
            return

        # flat: enter on the RSI/BB signal (market order fills next bar open)
        if self.position.size == 0 and self._entry_px is None:
            if self.data.tv2_entry[0] == 1.0:
                self.buy(size=self._size())

    def notify_order(self, order):
        if order.status in [order.Completed]:
            self.trade_log.append({
                "side": "buy" if order.isbuy() else "sell",
                "price": order.executed.price,
                "size": abs(order.executed.size),
                "cost": abs(order.executed.value),
                "commission": order.executed.comm,
                "datetime": self.data.datetime.datetime(0).isoformat(),
            })
            if order.isbuy():
                self._entry_px = order.executed.price
            else:
                # an exit filled: cancel the sibling and reset for the next entry
                self._cancel_exits()
                self._entry_px = None
        elif order.status in [order.Margin, order.Rejected, order.Canceled]:
            if order.status in [order.Margin, order.Rejected]:
                self.order_failures.append({
                    "status": order.getstatusname(),
                    "side": "buy" if order.isbuy() else "sell",
                    "datetime": self.data.datetime.datetime(0).isoformat(),
                })

    def notify_trade(self, trade):
        if trade.isclosed:
            self._closed_pnls.append(trade.pnlcomm)


def _compute_trendv2_cols(df: pd.DataFrame, rsi_p: int, rsi_ob: float,
                          bb_len: int, bb_mult: float, atr_len: int) -> pd.DataFrame:
    """Add tv2_entry (RSI>OB and close>upperBB) and tv2_atr (Wilder ATR)."""
    close = df["close"]
    high = df["high"]
    low = df["low"]

    # RSI, Wilder/RMA
    delta = close.diff()
    gain = delta.clip(lower=0)
    loss = (-delta).clip(lower=0)
    avg_gain = gain.ewm(alpha=1 / rsi_p, adjust=False, min_periods=rsi_p).mean()
    avg_loss = loss.ewm(alpha=1 / rsi_p, adjust=False, min_periods=rsi_p).mean()
    rs = avg_gain / avg_loss
    rsi = (100 - 100 / (1 + rs)).where(avg_loss != 0, 100.0)

    # Bollinger upper (population stdev)
    basis = close.rolling(bb_len).mean()
    upper = basis + bb_mult * close.rolling(bb_len).std(ddof=0)

    # ATR, Wilder/RMA
    prev_close = close.shift(1)
    tr = pd.concat([high - low, (high - prev_close).abs(), (low - prev_close).abs()], axis=1).max(axis=1)
    atr = tr.ewm(alpha=1 / atr_len, adjust=False, min_periods=atr_len).mean()

    entry = (rsi > rsi_ob) & (close > upper)
    df["tv2_entry"] = entry.fillna(False).astype(float)
    df["tv2_atr"] = atr.fillna(0.0)
    df.loc[upper.isna() | rsi.isna(), "tv2_entry"] = 0.0
    return df


def _compute_bollinger_cols(df: pd.DataFrame, length: int, mult: float) -> pd.DataFrame:
    """Add bb_upper/bb_lower band levels and next-bar cross flags to df.

    Pine: basis = SMA(close, length); dev = mult * stdev(close, length) with
    POPULATION standard deviation (ddof=0), matching ta.stdev.
    """
    close = df["close"]
    basis = close.rolling(length).mean()
    dev = mult * close.rolling(length).std(ddof=0)
    upper = basis + dev
    lower = basis - dev
    cross_up = (close > lower) & (close.shift(1) <= lower.shift(1))
    cross_dn = (close < upper) & (close.shift(1) >= upper.shift(1))
    df["bb_upper"] = upper
    df["bb_lower"] = lower
    df["bb_cross_up"] = cross_up.astype(float)
    df["bb_cross_dn"] = cross_dn.astype(float)
    # rows without full band history must not signal
    df.loc[upper.isna(), ["bb_cross_up", "bb_cross_dn"]] = 0.0
    df[["bb_upper", "bb_lower"]] = df[["bb_upper", "bb_lower"]].fillna(0.0)
    return df


def _compute_supertrend_col(df: pd.DataFrame, period: int, multiplier: float) -> pd.Series:
    """Compute supertrend direction signal (1=uptrend, -1=downtrend) for each bar.

    Uses the standard Supertrend algorithm: bands are carried forward and tighten
    in the trend direction; direction changes when close crosses the Supertrend line.
    """
    high = df["high"].values
    low = df["low"].values
    close = df["close"].values
    n = len(close)

    tr = [max(high[i] - low[i],
              abs(high[i] - close[i - 1]),
              abs(low[i] - close[i - 1])) for i in range(1, n)]

    atr = [float("nan")] * n
    if n > period:
        atr[period] = sum(tr[:period]) / period
        for i in range(period + 1, n):
            atr[i] = (atr[i - 1] * (period - 1) + tr[i - 1]) / period

    basic_upper = [(high[i] + low[i]) / 2.0 + multiplier * atr[i] for i in range(n)]
    basic_lower = [(high[i] + low[i]) / 2.0 - multiplier * atr[i] for i in range(n)]

    final_upper = list(basic_upper)
    final_lower = list(basic_lower)
    direction = [1.0] * n

    for i in range(period + 1, n):
        # Final upper band: tighten only when in downtrend
        if basic_upper[i] < final_upper[i - 1] or close[i - 1] > final_upper[i - 1]:
            final_upper[i] = basic_upper[i]
        else:
            final_upper[i] = final_upper[i - 1]

        # Final lower band: tighten only when in uptrend
        if basic_lower[i] > final_lower[i - 1] or close[i - 1] < final_lower[i - 1]:
            final_lower[i] = basic_lower[i]
        else:
            final_lower[i] = final_lower[i - 1]

        # Direction based on previous Supertrend line
        if direction[i - 1] == 1.0:
            direction[i] = 1.0 if close[i] >= final_lower[i] else -1.0
        else:
            direction[i] = -1.0 if close[i] <= final_upper[i] else 1.0

    return pd.Series(direction, index=df.index)


STRATEGY_MAP = {
    "dca": BTDCAStrategy,
    "grid": BTGridStrategy,
    "market_making": BTMarketMakingStrategy,
    "supertrend": BTSupertrendStrategy,
    "bollinger": BTBollingerStrategy,
    "rsi": BTRSIStrategy,
    "trend_v2": BTTrendV2Strategy,
}


# ---------------------------------------------------------------------------
# Data Loading
# ---------------------------------------------------------------------------

async def load_ohlcv_dataframe(
    trading_pair: str,
    timeframe: str,
    start_date: datetime,
    end_date: datetime,
    exchange: str = "delta_exchange",
) -> pd.DataFrame:
    """Load OHLCV data from TimescaleDB into a pandas DataFrame."""
    engine = create_async_engine(settings.DATABASE_URL, echo=False)
    session_factory = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

    try:
        async with session_factory() as session:
            result = await session.execute(
                text("""
                    SELECT open_time, open, high, low, close, volume
                    FROM ohlcv
                    WHERE exchange = :exchange
                      AND trading_pair = :pair
                      AND timeframe = :tf
                      AND open_time >= :start
                      AND open_time <= :end
                    ORDER BY open_time ASC
                """),
                {
                    "exchange": exchange,
                    "pair": trading_pair,
                    "tf": timeframe,
                    "start": start_date,
                    "end": end_date,
                },
            )
            rows = result.fetchall()
    finally:
        await engine.dispose()

    if not rows:
        raise ValueError(f"No OHLCV data for {trading_pair} ({timeframe}) from {start_date} to {end_date}")

    df = pd.DataFrame(rows, columns=["datetime", "open", "high", "low", "close", "volume"])
    df["datetime"] = pd.to_datetime(df["datetime"], utc=True)
    df = df.set_index("datetime")

    # Convert Decimal to float
    for col in ["open", "high", "low", "close", "volume"]:
        df[col] = df[col].astype(float)

    return df


# ---------------------------------------------------------------------------
# Runner
# ---------------------------------------------------------------------------

def _annotate_trade_pnl(
    trade_log: list[dict],
    initial_capital: float,
    closed_pnls: list[float] | None = None,
) -> None:
    """Annotate fills with realized PnL, TradingView-style.

    Walks the fill sequence reconstructing the position. A fill that reduces or
    closes the open position gets net_pnl (gross - entry/exit commissions),
    net_pnl_pct (vs entry cost), and the running cumulative_pnl /
    cumulative_pnl_pct (vs initial capital). Opening fills carry only the
    cumulative columns so the table reads like TV's trade list.

    `closed_pnls` is the broker's own pnlcomm per closed trade (from
    notify_trade, in close order). When provided, full closes use those
    authoritative values so the table cannot drift from broker accounting;
    the walk's arithmetic remains the fallback for partial closes.

    Fill sizes are normalised with abs(): strategies log order.executed.size,
    which Backtrader makes negative for sells; direction comes from `side`.
    """
    pos_qty = 0.0        # signed position (+ long, - short)
    avg_price = 0.0
    entry_comm = 0.0
    cum_pnl = 0.0
    closed_idx = 0

    for fill in trade_log:
        qty = abs(fill.get("size", 0.0) or 0.0)
        signed = qty if fill.get("side") == "buy" else -qty
        price = fill.get("price", 0.0) or 0.0
        comm = fill.get("commission", 0.0) or 0.0
        fill["net_pnl"] = None
        fill["net_pnl_pct"] = None

        if pos_qty != 0 and (signed * pos_qty) < 0:
            close_qty = min(abs(signed), abs(pos_qty))
            direction = 1 if pos_qty > 0 else -1
            frac = close_qty / abs(pos_qty)
            # a fill larger than the position closes it and opens the leftover;
            # split its commission pro-rata between the exit and the new entry
            exit_comm = comm * (close_qty / abs(signed)) if signed else comm
            gross = (price - avg_price) * close_qty * direction
            net = gross - entry_comm * frac - exit_comm
            remainder = signed + pos_qty
            is_full_close = remainder == 0 or abs(signed) >= abs(pos_qty)
            if is_full_close and closed_pnls and closed_idx < len(closed_pnls):
                net = closed_pnls[closed_idx]
                closed_idx += 1
            entry_cost = avg_price * close_qty
            fill["net_pnl"] = round(net, 2)
            fill["net_pnl_pct"] = round(100 * net / entry_cost, 2) if entry_cost else None
            cum_pnl += net
            entry_comm *= (1 - frac)
            if abs(signed) > abs(pos_qty):
                # fill flipped through zero: leftover opens a new position here,
                # carrying the entry share of this fill's commission
                avg_price = price
                entry_comm = comm - exit_comm
            pos_qty = remainder
        else:
            # opening or adding to a position
            total = abs(pos_qty) + abs(signed)
            if total > 0:
                avg_price = (avg_price * abs(pos_qty) + price * abs(signed)) / total
            entry_comm += comm
            pos_qty += signed

        fill["cumulative_pnl"] = round(cum_pnl, 2)
        fill["cumulative_pnl_pct"] = (
            round(100 * cum_pnl / initial_capital, 2) if initial_capital else None
        )


def _map_config_to_bt_params(strategy_type: str, config: dict) -> dict:
    """Convert our strategy config to Backtrader strategy params."""
    if strategy_type == "dca":
        return {
            "order_amount": config.get("order_amount", 0.001),
            "interval_bars": max(1, config.get("interval_seconds", 3600) // 60),  # convert seconds to 1m bars
            "side": config.get("side", "buy"),
        }
    elif strategy_type == "grid":
        return {
            "upper_price": config.get("upper_price", 0),
            "lower_price": config.get("lower_price", 0),
            "grid_levels": config.get("grid_levels", 10),
            "order_amount": config.get("order_amount", 0.01),
        }
    elif strategy_type == "market_making":
        return {
            "bid_spread": config.get("bid_spread", 0.01),
            "ask_spread": config.get("ask_spread", 0.01),
            "order_amount": config.get("order_amount", 0.01),
            "order_refresh_bars": max(1, config.get("order_refresh_time", 30) // 60),
        }
    elif strategy_type == "supertrend":
        return {
            "order_amount": config.get("order_amount", 0.01),
            "order_value": float(config.get("order_value", 0.0)),
            "size_pct": float(config.get("size_pct", 0.0)),
        }
    elif strategy_type in ("bollinger", "rsi"):
        return {
            "order_amount": config.get("order_amount", 1.0),
            "order_value": float(config.get("order_value", 0.0)),
            "size_pct": float(config.get("size_pct", 0.0)),
        }
    elif strategy_type == "trend_v2":
        return {
            "order_amount": config.get("order_amount", 0.005),
            "order_value": float(config.get("order_value", 0.0)),
            "size_pct": float(config.get("size_pct", 0.0)),
            "risk_mult": float(config.get("risk_mult", 3.0)),
            "reward_mult": float(config.get("reward_mult", 4.0)),
        }
    return {}


def run_backtest_sync(
    df: pd.DataFrame,
    strategy_type: str,
    strategy_config: dict,
    initial_capital: float = 10000.0,
    commission: float = 0.001,
    actual_start_date: datetime | None = None,
) -> dict:
    """Run a backtest synchronously using Backtrader. Returns results dict."""

    bt_strategy_cls = STRATEGY_MAP.get(strategy_type)
    if bt_strategy_cls is None:
        raise ValueError(f"No backtest adapter for strategy type: {strategy_type}")

    cerebro = bt.Cerebro()
    bt_params = _map_config_to_bt_params(strategy_type, strategy_config)

    # Supertrend requires a custom data feed with the precomputed direction column.
    # Direction is computed on the FULL df (including warmup candles when provided by
    # the task), then the df is trimmed to actual_start_date so trades only execute
    # in the real backtest window — matching TradingView's pre-stabilised ATR.
    if strategy_type == "supertrend":
        period = strategy_config.get("period", 10)
        multiplier = float(strategy_config.get("multiplier", 3.0))
        df_st = df.copy()
        df_st["supertrend_dir"] = _compute_supertrend_col(df_st, period, multiplier)
        if actual_start_date is not None:
            start_tz = actual_start_date if actual_start_date.tzinfo else actual_start_date.replace(tzinfo=timezone.utc)
            df_st = df_st[df_st.index >= start_tz]
        data = BTSupertrendData(dataname=df_st)
    elif strategy_type == "trend_v2":
        df_tv2 = _compute_trendv2_cols(
            df.copy(),
            int(strategy_config.get("rsi_period", 21)),
            float(strategy_config.get("rsi_ob", 70)),
            int(strategy_config.get("bb_len", 10)),
            float(strategy_config.get("bb_mult", 2.0)),
            int(strategy_config.get("atr_len", 10)),
        )
        if actual_start_date is not None:
            start_tz = actual_start_date if actual_start_date.tzinfo else actual_start_date.replace(tzinfo=timezone.utc)
            df_tv2 = df_tv2[df_tv2.index >= start_tz]
        data = BTTrendV2Data(dataname=df_tv2)
    elif strategy_type == "rsi":
        length = int(strategy_config.get("period", 14))
        oversold = float(strategy_config.get("oversold", 30))
        overbought = float(strategy_config.get("overbought", 70))
        df_rsi = _compute_rsi_cols(df.copy(), length, oversold, overbought)
        if actual_start_date is not None:
            start_tz = actual_start_date if actual_start_date.tzinfo else actual_start_date.replace(tzinfo=timezone.utc)
            df_rsi = df_rsi[df_rsi.index >= start_tz]
        data = BTRSIData(dataname=df_rsi)
    elif strategy_type == "bollinger":
        length = int(strategy_config.get("period", 20))
        multiplier = float(strategy_config.get("multiplier", 2.0))
        df_bb = _compute_bollinger_cols(df.copy(), length, multiplier)
        if actual_start_date is not None:
            start_tz = actual_start_date if actual_start_date.tzinfo else actual_start_date.replace(tzinfo=timezone.utc)
            df_bb = df_bb[df_bb.index >= start_tz]
        data = BTBollingerData(dataname=df_bb)
    else:
        data = bt.feeds.PandasData(dataname=df)

    cerebro.adddata(data)
    cerebro.addstrategy(bt_strategy_cls, **bt_params)

    # Broker settings
    cerebro.broker.setcash(initial_capital)
    cerebro.broker.setcommission(commission=commission)

    # Add analyzers
    cerebro.addanalyzer(bt.analyzers.SharpeRatio, _name="sharpe", riskfreerate=0.0)
    cerebro.addanalyzer(bt.analyzers.DrawDown, _name="drawdown")
    cerebro.addanalyzer(bt.analyzers.Returns, _name="returns")
    cerebro.addanalyzer(bt.analyzers.TradeAnalyzer, _name="trades")

    # Track equity curve
    class EquityObserver(bt.Observer):
        lines = ("equity",)
        plotinfo = dict(plot=False)

        def next(self):
            self.lines.equity[0] = self._owner.broker.getvalue()

    cerebro.addobserver(EquityObserver)

    # Run
    logger.info(f"Running backtest: {strategy_type}, {len(df)} bars, capital={initial_capital}")
    results = cerebro.run()
    strategy_instance = results[0]

    # Extract results
    final_value = cerebro.broker.getvalue()
    total_return = (
        (final_value - initial_capital) / initial_capital * 100 if initial_capital else 0.0
    )

    # Sharpe ratio
    sharpe_analysis = strategy_instance.analyzers.sharpe.get_analysis()
    sharpe_ratio = sharpe_analysis.get("sharperatio")

    # Drawdown
    dd_analysis = strategy_instance.analyzers.drawdown.get_analysis()
    max_drawdown = dd_analysis.get("max", {}).get("drawdown", 0)

    # Trade stats
    trade_analysis = strategy_instance.analyzers.trades.get_analysis()
    total_trades = trade_analysis.get("total", {}).get("total", 0)
    won = trade_analysis.get("won", {}).get("total", 0)
    lost = trade_analysis.get("lost", {}).get("total", 0)
    win_rate = (won / total_trades * 100) if total_trades > 0 else 0

    # Build equity curve from observer data
    equity_curve = []
    for i, dt in enumerate(strategy_instance.data.datetime.array):
        if i < len(strategy_instance.data):
            try:
                ts = bt.num2date(dt).isoformat()
                # Get the equity value at this point
                equity_curve.append({
                    "timestamp": ts,
                    "equity": round(final_value, 2),  # Will be refined below
                })
            except Exception:
                pass

    # Better equity curve: recalculate from trade log
    equity_curve = _build_equity_curve(
        df, strategy_instance.trade_log, initial_capital, commission
    )

    order_failures = getattr(strategy_instance, "order_failures", [])

    results_dict = {
        "initial_capital": initial_capital,
        "final_value": round(final_value, 2),
        "total_return_pct": round(total_return, 2),
        "sharpe_ratio": round(sharpe_ratio, 4) if sharpe_ratio else None,
        "max_drawdown_pct": round(max_drawdown, 2),
        "total_trades": total_trades,
        "winning_trades": won,
        "losing_trades": lost,
        "win_rate_pct": round(win_rate, 2),
        "commission": commission,
        "skipped_orders": len(order_failures),
    }
    if order_failures:
        results_dict["warning"] = (
            f"{len(order_failures)} order(s) were rejected "
            f"({order_failures[0]['status']}, first at {order_failures[0]['datetime']}) — "
            f"the position sizing exceeds available capital, so trades were silently "
            f"skipped and these results are unreliable. Increase initial capital."
        )
        logger.warning(f"Backtest: {results_dict['warning']}")

    trade_log = strategy_instance.trade_log
    _annotate_trade_pnl(
        trade_log, initial_capital, getattr(strategy_instance, "_closed_pnls", None)
    )

    return {
        "results": results_dict,
        "equity_curve": equity_curve,
        "trade_log": trade_log,
    }


def _build_equity_curve(
    df: pd.DataFrame,
    trade_log: list[dict],
    initial_capital: float,
    commission: float,
) -> list[dict]:
    """Build an equity curve by sampling portfolio value at regular intervals."""
    # Simple approach: track cash + position value over time
    if df.empty:
        return []

    # Sample every N bars to keep the curve manageable
    total_bars = len(df)
    sample_interval = max(1, total_bars // 200)  # ~200 data points max

    cash = initial_capital
    position = 0.0
    trade_idx = 0

    # Sort trades by datetime
    sorted_trades = sorted(trade_log, key=lambda t: t.get("datetime", ""))

    curve = []
    for i, (ts, row) in enumerate(df.iterrows()):
        # Apply any trades at this timestamp
        while trade_idx < len(sorted_trades):
            trade = sorted_trades[trade_idx]
            trade_dt = trade.get("datetime", "")
            if trade_dt and trade_dt <= ts.isoformat():
                price = trade["price"]
                size = trade["size"]
                comm = trade.get("commission", price * size * commission)
                if trade["side"] == "buy":
                    cash -= price * size + comm
                    position += size
                else:
                    cash += price * size - comm
                    position -= size
                trade_idx += 1
            else:
                break

        if i % sample_interval == 0 or i == total_bars - 1:
            equity = cash + position * row["close"]
            curve.append({
                "timestamp": ts.isoformat(),
                "equity": round(equity, 2),
            })

    return curve
