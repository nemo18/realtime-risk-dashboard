import asyncio
import json
import logging
from datetime import datetime
from typing import Optional
import yfinance as yf
import pandas as pd
from kafka import KafkaProducer
from src.models.risk_models import MarketData
import structlog

logger = structlog.get_logger(__name__)


class YFinanceIngester:
    """
    Pulls real-time (15min delayed) and historical price data
    from Yahoo Finance and produces to Kafka topic.
    """

    def __init__(self, kafka_bootstrap_servers: str, topic: str = "market-data"):
        self.topic = topic
        self.producer = KafkaProducer(
            bootstrap_servers=kafka_bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8"),
            acks="all",
            retries=5,
            max_in_flight_requests_per_connection=1,
        )
        logger.info("YFinanceIngester initialized", topic=topic)

    def fetch_snapshot(self, symbol: str) -> Optional[MarketData]:
        """Fetch latest price snapshot for a symbol."""
        try:
            ticker = yf.Ticker(symbol)
            info = ticker.fast_info

            price = info.last_price
            if price is None:
                logger.warning("No price data", symbol=symbol)
                return None

            return MarketData(
                symbol=symbol,
                price=float(price),
                timestamp=datetime.utcnow(),
                bid=float(info.bid) if hasattr(info, "bid") and info.bid else None,
                ask=float(info.ask) if hasattr(info, "ask") and info.ask else None,
                volume=int(info.three_month_average_volume) if hasattr(info, "three_month_average_volume") else None,
            )
        except Exception as e:
            logger.error("Failed to fetch snapshot", symbol=symbol, error=str(e))
            return None

    def fetch_historical(self, symbol: str, period: str = "1y") -> pd.DataFrame:
        """
        Fetch historical OHLCV data for VaR computation.
        period: '1mo', '3mo', '6mo', '1y', '2y'
        """
        ticker = yf.Ticker(symbol)
        df = ticker.history(period=period)
        df["returns"] = df["Close"].pct_change().dropna()
        logger.info("Historical data fetched", symbol=symbol, rows=len(df))
        return df

    def produce_market_data(self, market_data: MarketData):
        """Serialize MarketData and produce to Kafka."""
        payload = {
            "symbol": market_data.symbol,
            "price": market_data.price,
            "timestamp": market_data.timestamp.isoformat(),
            "bid": market_data.bid,
            "ask": market_data.ask,
            "volume": market_data.volume,
        }
        future = self.producer.send(
            self.topic,
            key=market_data.symbol,
            value=payload,
        )
        future.add_errback(lambda e: logger.error("Kafka produce error", error=str(e)))

    async def stream_symbols(self, symbols: list[str], interval_seconds: int = 15):
        """
        Continuously poll Yahoo Finance and stream to Kafka.
        Yahoo Finance free tier is ~15min delayed for most symbols.
        """
        logger.info("Starting market data stream", symbols=symbols, interval=interval_seconds)
        while True:
            for symbol in symbols:
                data = self.fetch_snapshot(symbol)
                if data:
                    self.produce_market_data(data)
                    logger.debug("Produced market data", symbol=symbol, price=data.price)
            self.producer.flush()
            await asyncio.sleep(interval_seconds)

    def close(self):
        self.producer.flush()
        self.producer.close()
        logger.info("YFinanceIngester closed")
