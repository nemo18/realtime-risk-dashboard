from dataclasses import dataclass, field
from typing import Optional
from datetime import datetime
from enum import Enum


class OptionType(str, Enum):
    CALL = "call"
    PUT = "put"


class AssetType(str, Enum):
    EQUITY = "equity"
    OPTION = "option"


@dataclass
class MarketData:
    symbol: str
    price: float
    timestamp: datetime
    bid: Optional[float] = None
    ask: Optional[float] = None
    volume: Optional[int] = None
    implied_volatility: Optional[float] = None


@dataclass
class Position:
    symbol: str
    asset_type: AssetType
    quantity: float
    entry_price: float
    current_price: float = 0.0

    # Option-specific fields
    option_type: Optional[OptionType] = None
    strike: Optional[float] = None
    expiry: Optional[datetime] = None
    underlying: Optional[str] = None

    @property
    def market_value(self) -> float:
        return self.quantity * self.current_price

    @property
    def unrealized_pnl(self) -> float:
        return self.quantity * (self.current_price - self.entry_price)


@dataclass
class Greeks:
    symbol: str
    delta: float = 0.0
    gamma: float = 0.0
    theta: float = 0.0
    vega: float = 0.0
    rho: float = 0.0
    timestamp: datetime = field(default_factory=datetime.utcnow)


@dataclass
class VaRResult:
    portfolio_id: str
    var_95: float          # 95% confidence 1-day VaR
    var_99: float          # 99% confidence 1-day VaR
    cvar_95: float         # Conditional VaR (Expected Shortfall) at 95%
    cvar_99: float         # Conditional VaR (Expected Shortfall) at 99%
    method: str            # "historical", "parametric", or "monte_carlo"
    horizon_days: int = 1
    timestamp: datetime = field(default_factory=datetime.utcnow)


@dataclass
class RiskReport:
    portfolio_id: str
    total_market_value: float
    total_pnl: float
    var_result: VaRResult
    greeks: dict[str, Greeks]
    positions: list[Position]
    timestamp: datetime = field(default_factory=datetime.utcnow)
