from typing import Any
from uuid import UUID
from datetime import datetime

from pydantic import BaseModel, field_validator


class BacktestCreate(BaseModel):
    strategy_id: UUID
    config: dict  # date_range, initial_capital, commission, etc.

    @field_validator("config")
    @classmethod
    def _validate_config(cls, v: dict) -> dict:
        capital = v.get("initial_capital", 10000)
        if not isinstance(capital, (int, float)) or isinstance(capital, bool) or capital <= 0:
            raise ValueError("initial_capital must be a positive number")
        commission = v.get("commission", 0.001)
        if not isinstance(commission, (int, float)) or isinstance(commission, bool) or commission < 0:
            raise ValueError("commission must be zero or a positive number")
        return v


class BacktestSummary(BaseModel):
    """List-view shape: excludes trade_log and equity_curve, which can be
    multi-MB per backtest and are only needed in the detail view."""

    id: UUID
    strategy_id: UUID
    status: str
    config: dict
    results: dict | None
    started_at: datetime | None
    completed_at: datetime | None
    error_message: str | None
    created_at: datetime

    model_config = {"from_attributes": True}


class BacktestResponse(BacktestSummary):
    equity_curve: Any | None
    trade_log: Any | None
