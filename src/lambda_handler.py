"""
AWS Lambda handler triggered by Amazon MSK (Managed Streaming for Kafka).
Event source mapping: MSK topic 'market-data' -> this Lambda.

Each invocation receives a batch of Kafka records.
Computes risk metrics and publishes results to SNS / writes to DynamoDB.
"""

import json
import os
import base64
from datetime import datetime
import boto3
from aws_lambda_powertools import Logger, Tracer, Metrics
from aws_lambda_powertools.metrics import MetricUnit

from src.models.risk_models import MarketData, Position, AssetType
from src.processing.risk_engine import VaREngine, BlackScholesEngine
from src.ingestion.yfinance_ingester import YFinanceIngester

logger = Logger(service="risk-processor")
tracer = Tracer(service="risk-processor")
metrics = Metrics(namespace="RiskDashboard")

dynamodb = boto3.resource("dynamodb")
sns = boto3.client("sns")

RISK_TABLE = os.environ.get("RISK_TABLE", "risk-metrics")
SNS_TOPIC_ARN = os.environ.get("SNS_TOPIC_ARN", "")
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "")

var_engine = VaREngine()
bs_engine = BlackScholesEngine()


def _parse_kafka_records(event: dict) -> list[MarketData]:
    """Parse MSK event source records into MarketData objects."""
    records = []
    for _, messages in event.get("records", {}).items():
        for msg in messages:
            raw = json.loads(base64.b64decode(msg["value"]).decode("utf-8"))
            records.append(MarketData(
                symbol=raw["symbol"],
                price=raw["price"],
                timestamp=datetime.fromisoformat(raw["timestamp"]),
                bid=raw.get("bid"),
                ask=raw.get("ask"),
                volume=raw.get("volume"),
            ))
    return records


def _load_portfolio(portfolio_id: str) -> list[Position]:
    """
    Load portfolio positions from DynamoDB.
    In production, this fetches live positions for the portfolio.
    """
    table = dynamodb.Table(RISK_TABLE)
    response = table.query(
        KeyConditionExpression="portfolio_id = :pid",
        ExpressionAttributeValues={":pid": portfolio_id},
    )
    positions = []
    for item in response.get("Items", []):
        positions.append(Position(
            symbol=item["symbol"],
            asset_type=AssetType(item["asset_type"]),
            quantity=float(item["quantity"]),
            entry_price=float(item["entry_price"]),
            current_price=float(item.get("current_price", 0)),
        ))
    return positions


def _store_risk_metrics(portfolio_id: str, var_result, greeks: dict):
    """Persist latest risk metrics to DynamoDB."""
    table = dynamodb.Table(RISK_TABLE)
    table.put_item(Item={
        "portfolio_id": portfolio_id,
        "sk": f"RISK#{datetime.utcnow().isoformat()}",
        "var_95": str(round(var_result.var_95, 4)),
        "var_99": str(round(var_result.var_99, 4)),
        "cvar_95": str(round(var_result.cvar_95, 4)),
        "cvar_99": str(round(var_result.cvar_99, 4)),
        "method": var_result.method,
        "greeks": {sym: {
            "delta": str(g.delta),
            "gamma": str(g.gamma),
            "theta": str(g.theta),
            "vega": str(g.vega),
        } for sym, g in greeks.items()},
        "ttl": int(datetime.utcnow().timestamp()) + 86400,  # 24h TTL
    })


def _publish_risk_alert(portfolio_id: str, var_99: float, threshold: float = 50_000):
    """Publish SNS alert if VaR breaches threshold."""
    if var_99 > threshold and SNS_TOPIC_ARN:
        sns.publish(
            TopicArn=SNS_TOPIC_ARN,
            Subject=f"VaR Alert: {portfolio_id}",
            Message=json.dumps({
                "portfolio_id": portfolio_id,
                "var_99": round(var_99, 2),
                "threshold": threshold,
                "timestamp": datetime.utcnow().isoformat(),
            }),
        )
        logger.warning("VaR threshold breached", portfolio_id=portfolio_id, var_99=var_99)


@tracer.capture_lambda_handler
@logger.inject_lambda_context(log_event=True)
@metrics.log_metrics(capture_cold_start_metric=True)
def handler(event: dict, context):
    """
    Lambda entry point.
    Triggered by MSK event source mapping on the 'market-data' topic.
    """
    records = _parse_kafka_records(event)
    if not records:
        return {"statusCode": 200, "body": "No records"}

    logger.info("Processing batch", count=len(records))
    metrics.add_metric(name="RecordsProcessed", unit=MetricUnit.Count, value=len(records))

    # Update prices for affected symbols
    portfolio_id = os.environ.get("PORTFOLIO_ID", "default")
    ingester = YFinanceIngester(KAFKA_BOOTSTRAP)

    updated_symbols = {r.symbol: r.price for r in records}
    positions = _load_portfolio(portfolio_id)

    # Update current prices from incoming events
    for pos in positions:
        if pos.symbol in updated_symbols:
            pos.current_price = updated_symbols[pos.symbol]

    if not positions:
        logger.warning("No positions found for portfolio", portfolio_id=portfolio_id)
        return {"statusCode": 200, "body": "No positions"}

    # Fetch historical returns for VaR computation
    symbols = list({p.underlying or p.symbol for p in positions})
    all_returns = []
    for sym in symbols:
        hist = ingester.fetch_historical(sym, period="1y")
        if not hist.empty and "returns" in hist.columns:
            all_returns.extend(hist["returns"].dropna().tolist())

    import pandas as pd
    combined_returns = pd.Series(all_returns)
    total_value = sum(abs(p.market_value) for p in positions)

    # Compute VaR
    var_result = var_engine.compute_full_var(
        portfolio_id=portfolio_id,
        returns=combined_returns,
        portfolio_value=total_value,
        method="historical",
    )

    # Compute Greeks for equity positions (simplified: delta = 1 for equities)
    greeks = {}
    for pos in positions:
        if pos.asset_type == AssetType.EQUITY:
            from src.models.risk_models import Greeks
            greeks[pos.symbol] = Greeks(symbol=pos.symbol, delta=1.0)

    _store_risk_metrics(portfolio_id, var_result, greeks)
    _publish_risk_alert(portfolio_id, var_result.var_99)

    metrics.add_metric(name="VaR99", unit=MetricUnit.None_, value=round(var_result.var_99, 2))

    return {
        "statusCode": 200,
        "body": json.dumps({
            "portfolio_id": portfolio_id,
            "var_95": round(var_result.var_95, 2),
            "var_99": round(var_result.var_99, 2),
            "cvar_95": round(var_result.cvar_95, 2),
            "cvar_99": round(var_result.cvar_99, 2),
            "positions_processed": len(positions),
        }),
    }
