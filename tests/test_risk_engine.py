import pytest
import numpy as np
import pandas as pd
from datetime import date, timedelta

from src.processing.risk_engine import VaREngine, BlackScholesEngine, time_to_expiry
from src.models.risk_models import OptionType


@pytest.fixture
def sample_returns():
    np.random.seed(42)
    return pd.Series(np.random.normal(0.001, 0.02, 252))


@pytest.fixture
def var_engine():
    return VaREngine()


@pytest.fixture
def bs_engine():
    return BlackScholesEngine()


class TestVaREngine:
    def test_historical_var_positive(self, var_engine, sample_returns):
        var = var_engine.historical_var(sample_returns, 100_000)
        assert var > 0

    def test_var_99_greater_than_95(self, var_engine, sample_returns):
        var_95 = var_engine.historical_var(sample_returns, 100_000, 0.95)
        var_99 = var_engine.historical_var(sample_returns, 100_000, 0.99)
        assert var_99 >= var_95

    def test_cvar_greater_than_var(self, var_engine, sample_returns):
        var = var_engine.historical_var(sample_returns, 100_000, 0.95)
        cvar = var_engine.historical_cvar(sample_returns, 100_000, 0.95)
        assert cvar >= var

    def test_parametric_var_positive(self, var_engine, sample_returns):
        var = var_engine.parametric_var(sample_returns, 100_000)
        assert var > 0

    def test_monte_carlo_var_positive(self, var_engine, sample_returns):
        var = var_engine.monte_carlo_var(sample_returns, 100_000, n_simulations=1000)
        assert var > 0

    def test_var_scales_with_portfolio_size(self, var_engine, sample_returns):
        var_small = var_engine.historical_var(sample_returns, 10_000)
        var_large = var_engine.historical_var(sample_returns, 100_000)
        assert abs(var_large / var_small - 10.0) < 0.01

    def test_full_var_result_fields(self, var_engine, sample_returns):
        result = var_engine.compute_full_var("test-portfolio", sample_returns, 100_000)
        assert result.var_95 > 0
        assert result.var_99 > 0
        assert result.cvar_95 > 0
        assert result.cvar_99 > 0
        assert result.method == "historical"


class TestBlackScholesEngine:
    def test_call_price_positive(self, bs_engine):
        price = bs_engine.price(100, 100, 1.0, 0.05, 0.2, OptionType.CALL)
        assert price > 0

    def test_put_price_positive(self, bs_engine):
        price = bs_engine.price(100, 100, 1.0, 0.05, 0.2, OptionType.PUT)
        assert price > 0

    def test_put_call_parity(self, bs_engine):
        S, K, T, r, sigma = 100, 100, 1.0, 0.05, 0.2
        call = bs_engine.price(S, K, T, r, sigma, OptionType.CALL)
        put = bs_engine.price(S, K, T, r, sigma, OptionType.PUT)
        # C - P = S - K * e^(-rT)
        lhs = call - put
        rhs = S - K * np.exp(-r * T)
        assert abs(lhs - rhs) < 1e-4

    def test_call_delta_between_0_and_1(self, bs_engine):
        g = bs_engine.greeks("TEST", 100, 100, 1.0, 0.05, 0.2, OptionType.CALL)
        assert 0 < g.delta < 1

    def test_put_delta_between_minus1_and_0(self, bs_engine):
        g = bs_engine.greeks("TEST", 100, 100, 1.0, 0.05, 0.2, OptionType.PUT)
        assert -1 < g.delta < 0

    def test_gamma_positive(self, bs_engine):
        g = bs_engine.greeks("TEST", 100, 100, 1.0, 0.05, 0.2, OptionType.CALL)
        assert g.gamma > 0

    def test_vega_positive(self, bs_engine):
        g = bs_engine.greeks("TEST", 100, 100, 1.0, 0.05, 0.2, OptionType.CALL)
        assert g.vega > 0

    def test_implied_volatility_roundtrip(self, bs_engine):
        S, K, T, r, sigma = 100, 100, 1.0, 0.05, 0.25
        price = bs_engine.price(S, K, T, r, sigma, OptionType.CALL)
        iv = bs_engine.implied_volatility(price, S, K, T, r, OptionType.CALL)
        assert iv is not None
        assert abs(iv - sigma) < 1e-4

    def test_expired_option_intrinsic_call(self, bs_engine):
        price = bs_engine.price(110, 100, 0.0, 0.05, 0.2, OptionType.CALL)
        assert price == 10.0

    def test_expired_option_intrinsic_put_otm(self, bs_engine):
        price = bs_engine.price(110, 100, 0.0, 0.05, 0.2, OptionType.PUT)
        assert price == 0.0


class TestTimeToExpiry:
    def test_future_expiry_positive(self):
        future = date.today() + timedelta(days=30)
        t = time_to_expiry(future)
        assert t > 0

    def test_past_expiry_zero(self):
        past = date.today() - timedelta(days=1)
        t = time_to_expiry(past)
        assert t == 0.0
