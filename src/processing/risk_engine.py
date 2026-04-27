import numpy as np
import pandas as pd
from scipy.stats import norm
from scipy.optimize import brentq
from datetime import datetime, date
from typing import Optional
import structlog

from src.models.risk_models import (
    Greeks, VaRResult, Position, AssetType, OptionType
)

logger = structlog.get_logger(__name__)

TRADING_DAYS_PER_YEAR = 252
RISK_FREE_RATE = 0.05  # 5% — update from Fed funds rate in production


class VaREngine:
    """
    Computes Value-at-Risk and Conditional VaR (Expected Shortfall)
    using Historical Simulation, Parametric (variance-covariance),
    and Monte Carlo methods.
    """

    def historical_var(
        self,
        returns: pd.Series,
        portfolio_value: float,
        confidence: float = 0.95,
        horizon_days: int = 1,
    ) -> float:
        """
        Historical simulation VaR.
        Uses empirical return distribution — no normality assumption.
        """
        scaled_returns = returns * np.sqrt(horizon_days)
        var_pct = np.percentile(scaled_returns, (1 - confidence) * 100)
        return abs(var_pct * portfolio_value)

    def historical_cvar(
        self,
        returns: pd.Series,
        portfolio_value: float,
        confidence: float = 0.95,
        horizon_days: int = 1,
    ) -> float:
        """Conditional VaR (Expected Shortfall) — mean loss beyond VaR threshold."""
        scaled_returns = returns * np.sqrt(horizon_days)
        threshold = np.percentile(scaled_returns, (1 - confidence) * 100)
        tail_losses = scaled_returns[scaled_returns <= threshold]
        cvar_pct = tail_losses.mean()
        return abs(cvar_pct * portfolio_value)

    def parametric_var(
        self,
        returns: pd.Series,
        portfolio_value: float,
        confidence: float = 0.95,
        horizon_days: int = 1,
    ) -> float:
        """
        Parametric (variance-covariance) VaR.
        Assumes normally distributed returns.
        """
        mu = returns.mean()
        sigma = returns.std()
        z = norm.ppf(1 - confidence)
        daily_var = -(mu + z * sigma) * portfolio_value
        return daily_var * np.sqrt(horizon_days)

    def monte_carlo_var(
        self,
        returns: pd.Series,
        portfolio_value: float,
        confidence: float = 0.95,
        horizon_days: int = 1,
        n_simulations: int = 10_000,
    ) -> float:
        """
        Monte Carlo VaR via GBM simulation.
        More accurate for non-linear instruments (options).
        """
        mu = returns.mean()
        sigma = returns.std()
        np.random.seed(42)
        sim_returns = np.random.normal(
            mu * horizon_days,
            sigma * np.sqrt(horizon_days),
            n_simulations,
        )
        var_pct = np.percentile(sim_returns, (1 - confidence) * 100)
        return abs(var_pct * portfolio_value)

    def compute_full_var(
        self,
        portfolio_id: str,
        returns: pd.Series,
        portfolio_value: float,
        method: str = "historical",
        horizon_days: int = 1,
    ) -> VaRResult:
        """Compute VaR and CVaR at both 95% and 99% confidence levels."""
        fn = {
            "historical": self.historical_var,
            "parametric": self.parametric_var,
            "monte_carlo": self.monte_carlo_var,
        }.get(method, self.historical_var)

        var_95 = fn(returns, portfolio_value, confidence=0.95, horizon_days=horizon_days)
        var_99 = fn(returns, portfolio_value, confidence=0.99, horizon_days=horizon_days)
        cvar_95 = self.historical_cvar(returns, portfolio_value, 0.95, horizon_days)
        cvar_99 = self.historical_cvar(returns, portfolio_value, 0.99, horizon_days)

        logger.info(
            "VaR computed",
            portfolio_id=portfolio_id,
            method=method,
            var_95=round(var_95, 2),
            var_99=round(var_99, 2),
        )

        return VaRResult(
            portfolio_id=portfolio_id,
            var_95=var_95,
            var_99=var_99,
            cvar_95=cvar_95,
            cvar_99=cvar_99,
            method=method,
            horizon_days=horizon_days,
        )


class BlackScholesEngine:
    """
    Computes Black-Scholes option price and Greeks (Delta, Gamma, Theta, Vega, Rho).
    Also solves for implied volatility via Brent's method.
    """

    @staticmethod
    def _d1_d2(S: float, K: float, T: float, r: float, sigma: float):
        d1 = (np.log(S / K) + (r + 0.5 * sigma**2) * T) / (sigma * np.sqrt(T))
        d2 = d1 - sigma * np.sqrt(T)
        return d1, d2

    def price(
        self,
        S: float,      # spot price
        K: float,      # strike
        T: float,      # time to expiry in years
        r: float,      # risk-free rate
        sigma: float,  # volatility
        option_type: OptionType,
    ) -> float:
        if T <= 0:
            intrinsic = max(S - K, 0) if option_type == OptionType.CALL else max(K - S, 0)
            return intrinsic
        d1, d2 = self._d1_d2(S, K, T, r, sigma)
        if option_type == OptionType.CALL:
            return S * norm.cdf(d1) - K * np.exp(-r * T) * norm.cdf(d2)
        else:
            return K * np.exp(-r * T) * norm.cdf(-d2) - S * norm.cdf(-d1)

    def greeks(
        self,
        symbol: str,
        S: float,
        K: float,
        T: float,
        r: float,
        sigma: float,
        option_type: OptionType,
    ) -> Greeks:
        if T <= 0:
            return Greeks(symbol=symbol)

        d1, d2 = self._d1_d2(S, K, T, r, sigma)
        nd1 = norm.pdf(d1)

        if option_type == OptionType.CALL:
            delta = norm.cdf(d1)
            rho = K * T * np.exp(-r * T) * norm.cdf(d2) / 100
            theta = (
                -(S * nd1 * sigma) / (2 * np.sqrt(T))
                - r * K * np.exp(-r * T) * norm.cdf(d2)
            ) / TRADING_DAYS_PER_YEAR
        else:
            delta = norm.cdf(d1) - 1
            rho = -K * T * np.exp(-r * T) * norm.cdf(-d2) / 100
            theta = (
                -(S * nd1 * sigma) / (2 * np.sqrt(T))
                + r * K * np.exp(-r * T) * norm.cdf(-d2)
            ) / TRADING_DAYS_PER_YEAR

        gamma = nd1 / (S * sigma * np.sqrt(T))
        vega = S * nd1 * np.sqrt(T) / 100

        return Greeks(
            symbol=symbol,
            delta=round(delta, 6),
            gamma=round(gamma, 6),
            theta=round(theta, 6),
            vega=round(vega, 6),
            rho=round(rho, 6),
        )

    def implied_volatility(
        self,
        market_price: float,
        S: float,
        K: float,
        T: float,
        r: float,
        option_type: OptionType,
        tol: float = 1e-6,
    ) -> Optional[float]:
        """Solve for IV using Brent's root-finding method."""
        if T <= 0:
            return None
        try:
            iv = brentq(
                lambda sigma: self.price(S, K, T, r, sigma, option_type) - market_price,
                1e-6,
                10.0,
                xtol=tol,
            )
            return round(iv, 6)
        except ValueError:
            logger.warning("IV solve failed", S=S, K=K, T=T, market_price=market_price)
            return None


def time_to_expiry(expiry: date) -> float:
    """Return years to expiry from today."""
    today = date.today()
    delta = (expiry - today).days
    return max(delta / TRADING_DAYS_PER_YEAR, 0.0)
