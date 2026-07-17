"""Paper trading dashboard API.

Aggregates the user's paper trades into per-strategy positions and PnL:
realized PnL (walking the fills), plus unrealized PnL against the latest
stored market price. Read-only — the engine records the fills.
"""
from uuid import UUID

from fastapi import APIRouter, Depends
from sqlalchemy import select, func
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_db
from app.core.dependencies import get_current_user
from app.models.ohlcv import OHLCV
from app.models.strategy import Strategy
from app.models.trade import Trade
from app.models.user import User

router = APIRouter()


async def _latest_price(db: AsyncSession, pair: str) -> float | None:
    """Most recent stored close for a pair (any timeframe), for marking positions."""
    row = await db.execute(
        select(OHLCV.close)
        .where(OHLCV.trading_pair == pair)
        .order_by(OHLCV.open_time.desc())
        .limit(1)
    )
    val = row.scalar_one_or_none()
    return float(val) if val is not None else None


def _walk_position(fills: list[dict]):
    """Return (position_qty, avg_entry, realized_pnl) from a fill sequence."""
    pos = 0.0
    avg = 0.0
    realized = 0.0
    for f in fills:
        qty = f["quantity"]
        signed = qty if f["side"] == "buy" else -qty
        price = f["price"]
        if pos != 0 and (signed * pos) < 0:  # reducing / closing
            close_qty = min(abs(signed), abs(pos))
            direction = 1 if pos > 0 else -1
            realized += (price - avg) * close_qty * direction
            remainder = signed + pos
            if abs(signed) > abs(pos):  # flipped through zero
                avg = price
            pos = remainder
        else:  # opening / adding
            total = abs(pos) + abs(signed)
            if total > 0:
                avg = (avg * abs(pos) + price * abs(signed)) / total
            pos += signed
    return pos, avg, realized


@router.get("/summary")
async def paper_summary(
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    """Per-strategy paper positions + PnL, and account totals."""
    strat_result = await db.execute(
        select(Strategy).where(Strategy.user_id == current_user.id)
    )
    strategies = strat_result.scalars().all()

    price_cache: dict[str, float | None] = {}
    out = []
    tot_realized = tot_unrealized = 0.0
    tot_trades = 0

    for s in strategies:
        trades_result = await db.execute(
            select(Trade)
            .where(Trade.strategy_id == s.id, Trade.is_paper == True)  # noqa: E712
            .order_by(Trade.executed_at.asc())
        )
        trades = trades_result.scalars().all()
        if not trades:
            continue

        fills = [{"side": t.side, "price": float(t.price), "quantity": float(t.quantity)}
                 for t in trades]
        pos, avg, realized = _walk_position(fills)

        if s.trading_pair not in price_cache:
            price_cache[s.trading_pair] = await _latest_price(db, s.trading_pair)
        mark = price_cache[s.trading_pair]
        unrealized = (mark - avg) * pos if (mark is not None and pos != 0) else 0.0

        last = trades[-1]
        out.append({
            "strategy_id": str(s.id),
            "name": s.name,
            "strategy_type": s.strategy_type,
            "trading_pair": s.trading_pair,
            "status": s.status,
            "paper_mode": (s.config or {}).get("paper_mode", "simulated"),
            "position": round(pos, 6),
            "avg_entry": round(avg, 2) if pos != 0 else None,
            "mark_price": round(mark, 2) if mark is not None else None,
            "realized_pnl": round(realized, 2),
            "unrealized_pnl": round(unrealized, 2),
            "total_pnl": round(realized + unrealized, 2),
            "trade_count": len(trades),
            "last_trade_at": last.executed_at.isoformat(),
        })
        tot_realized += realized
        tot_unrealized += unrealized
        tot_trades += len(trades)

    out.sort(key=lambda r: r["last_trade_at"], reverse=True)
    return {
        "strategies": out,
        "totals": {
            "realized_pnl": round(tot_realized, 2),
            "unrealized_pnl": round(tot_unrealized, 2),
            "total_pnl": round(tot_realized + tot_unrealized, 2),
            "open_positions": sum(1 for r in out if r["position"] != 0),
            "trade_count": tot_trades,
        },
    }


@router.get("/{strategy_id}/fills")
async def paper_fills(
    strategy_id: UUID,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    """Recent paper fills for one strategy (ownership-checked)."""
    owns = await db.execute(
        select(func.count()).where(Strategy.id == strategy_id, Strategy.user_id == current_user.id)
    )
    if not owns.scalar():
        return {"fills": []}
    rows = await db.execute(
        select(Trade)
        .where(Trade.strategy_id == strategy_id, Trade.is_paper == True)  # noqa: E712
        .order_by(Trade.executed_at.desc())
        .limit(100)
    )
    fills = [{
        "side": t.side, "price": float(t.price), "quantity": float(t.quantity),
        "order_id": t.order_id, "executed_at": t.executed_at.isoformat(),
    } for t in rows.scalars().all()]
    return {"fills": fills}
