"""
FastAPI application exposing:
  REST  — GET /portfolio/{id}/risk, GET /portfolio/{id}/positions
  WS    — ws://host/ws/{portfolio_id}  (streams live risk updates)
"""

import asyncio
import json
import os
from datetime import datetime
from typing import AsyncGenerator

import boto3
import pandas as pd
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException
from fastapi.middleware.cors import CORSMiddleware
import uvicorn
import structlog

from src.models.risk_models import Position, AssetType
from src.processing.risk_engine import VaREngine, BlackScholesEngine
from src.ingestion.yfinance_ingester import YFinanceIngester

logger = structlog.get_logger(__name__)

app = FastAPI(
    title="Real-Time Risk Dashboard API",
    description="Streaming VaR, CVaR, and Greeks for multi-asset portfolios",
    version="1.0.0",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

dynamodb = boto3.resource("dynamodb", region_name=os.environ.get("AWS_REGION", "us-east-1"))
RISK_TABLE = os.environ.get("RISK_TABLE", "risk-metrics")
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

var_engine = VaREngine()
bs_engine = BlackScholesEngine()
ingester = YFinanceIngester(KAFKA_BOOTSTRAP)

# In-memory connection manager for WebSocket clients
class ConnectionManager:
    def __init__(self):
        self.connections: dict[str, list[WebSocket]] = {}

    async def connect(self, portfolio_id: str, ws: WebSocket):
        await ws.accept()
        self.connections.setdefault(portfolio_id, []).append(ws)
        logger.info("WS connected", portfolio_id=portfolio_id)

    def disconnect(self, portfolio_id: str, ws: WebSocket):
        if portfolio_id in self.connections:
            self.connections[portfolio_id].remove(ws)

    async def broadcast(self, portfolio_id: str, data: dict):
        for ws in self.connections.get(portfolio_id, []):
            try:
                await ws.send_json(data)
            except Exception:
                pass


manager = ConnectionManager()


# ─── REST Endpoints ───────────────────────────────────────────────────────────

@app.get("/health")
def health():
    return {"status": "ok", "timestamp": datetime.utcnow().isoformat()}


@app.get("/portfolio/{portfolio_id}/risk")
async def get_risk(portfolio_id: str, method: str = "historical"):
    """Compute and return latest risk metrics for a portfolio."""
    positions = _load_positions(portfolio_id)
    if not positions:
        raise HTTPException(404, f"No positions found for portfolio {portfolio_id}")

    returns, total_value = await _fetch_returns_and_value(positions)

    var_result = var_engine.compute_full_var(
        portfolio_id=portfolio_id,
        returns=returns,
        portfolio_value=total_value,
        method=method,
    )

    return {
        "portfolio_id": portfolio_id,
        "total_market_value": round(total_value, 2),
        "var_95": round(var_result.var_95, 2),
        "var_99": round(var_result.var_99, 2),
        "cvar_95": round(var_result.cvar_95, 2),
        "cvar_99": round(var_result.cvar_99, 2),
        "method": method,
        "timestamp": var_result.timestamp.isoformat(),
    }


@app.get("/portfolio/{portfolio_id}/positions")
async def get_positions(portfolio_id: str):
    """Return current positions with live prices and P&L."""
    positions = _load_positions(portfolio_id)
    if not positions:
        raise HTTPException(404, f"No positions found for portfolio {portfolio_id}")

    result = []
    for p in positions:
        snap = ingester.fetch_snapshot(p.symbol)
        if snap:
            p.current_price = snap.price
        result.append({
            "symbol": p.symbol,
            "asset_type": p.asset_type,
            "quantity": p.quantity,
            "entry_price": p.entry_price,
            "current_price": p.current_price,
            "market_value": round(p.market_value, 2),
            "unrealized_pnl": round(p.unrealized_pnl, 2),
        })

    return {"portfolio_id": portfolio_id, "positions": result}


@app.get("/portfolio/{portfolio_id}/greeks")
async def get_greeks(portfolio_id: str):
    """Return Greeks for all option positions in portfolio."""
    positions = _load_positions(portfolio_id)
    option_positions = [p for p in positions if p.asset_type == AssetType.OPTION]

    greeks_data = []
    for p in option_positions:
        if not all([p.strike, p.expiry, p.underlying, p.option_type]):
            continue
        snap = ingester.fetch_snapshot(p.underlying)
        S = snap.price if snap else p.current_price
        from src.processing.risk_engine import time_to_expiry, RISK_FREE_RATE
        T = time_to_expiry(p.expiry.date())
        iv = bs_engine.implied_volatility(p.current_price, S, p.strike, T, RISK_FREE_RATE, p.option_type)
        sigma = iv or 0.20

        g = bs_engine.greeks(p.symbol, S, p.strike, T, RISK_FREE_RATE, sigma, p.option_type)
        greeks_data.append({
            "symbol": p.symbol,
            "delta": g.delta,
            "gamma": g.gamma,
            "theta": g.theta,
            "vega": g.vega,
            "rho": g.rho,
            "implied_volatility": iv,
        })

    return {"portfolio_id": portfolio_id, "greeks": greeks_data}


# ─── WebSocket Endpoint ────────────────────────────────────────────────────────

@app.websocket("/ws/{portfolio_id}")
async def websocket_risk_stream(ws: WebSocket, portfolio_id: str):
    """
    WebSocket endpoint. Streams live risk updates every 15 seconds.
    Clients receive: { var_95, var_99, cvar_95, cvar_99, pnl, timestamp }
    """
    await manager.connect(portfolio_id, ws)
    try:
        while True:
            positions = _load_positions(portfolio_id)
            if positions:
                returns, total_value = await _fetch_returns_and_value(positions)
                var_result = var_engine.compute_full_var(
                    portfolio_id=portfolio_id,
                    returns=returns,
                    portfolio_value=total_value,
                )
                total_pnl = sum(p.unrealized_pnl for p in positions)
                payload = {
                    "portfolio_id": portfolio_id,
                    "total_market_value": round(total_value, 2),
                    "total_pnl": round(total_pnl, 2),
                    "var_95": round(var_result.var_95, 2),
                    "var_99": round(var_result.var_99, 2),
                    "cvar_95": round(var_result.cvar_95, 2),
                    "cvar_99": round(var_result.cvar_99, 2),
                    "timestamp": datetime.utcnow().isoformat(),
                }
                await ws.send_json(payload)
            await asyncio.sleep(15)
    except WebSocketDisconnect:
        manager.disconnect(portfolio_id, ws)
        logger.info("WS disconnected", portfolio_id=portfolio_id)


# ─── Helpers ──────────────────────────────────────────────────────────────────

def _load_positions(portfolio_id: str) -> list[Position]:
    """Load positions from DynamoDB. Falls back to demo data if table empty."""
    try:
        table = dynamodb.Table(RISK_TABLE)
        response = table.query(
            KeyConditionExpression="portfolio_id = :pid",
            ExpressionAttributeValues={":pid": portfolio_id},
        )
        items = response.get("Items", [])
        if items:
            return [Position(
                symbol=i["symbol"],
                asset_type=AssetType(i["asset_type"]),
                quantity=float(i["quantity"]),
                entry_price=float(i["entry_price"]),
                current_price=float(i.get("current_price", 0)),
            ) for i in items]
    except Exception as e:
        logger.warning("DynamoDB unavailable, using demo data", error=str(e))

    # Demo portfolio for local development
    return [
        Position("AAPL", AssetType.EQUITY, 100, 170.0),
        Position("MSFT", AssetType.EQUITY, 50, 380.0),
        Position("GOOGL", AssetType.EQUITY, 30, 160.0),
        Position("AMZN", AssetType.EQUITY, 40, 185.0),
        Position("NVDA", AssetType.EQUITY, 25, 800.0),
    ]


async def _fetch_returns_and_value(positions: list[Position]):
    """Fetch historical returns and compute live total portfolio value."""
    symbols = list({p.underlying or p.symbol for p in positions})
    all_returns = []
    for sym in symbols:
        hist = ingester.fetch_historical(sym, period="1y")
        if not hist.empty and "returns" in hist.columns:
            all_returns.extend(hist["returns"].dropna().tolist())
        snap = ingester.fetch_snapshot(sym)
        if snap:
            for p in positions:
                if p.symbol == sym:
                    p.current_price = snap.price

    total_value = sum(abs(p.market_value) for p in positions)
    return pd.Series(all_returns), total_value


if __name__ == "__main__":
    uvicorn.run("src.api.app:app", host="0.0.0.0", port=8000, reload=True)
