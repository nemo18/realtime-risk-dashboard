import json
import asyncio
from typing import Callable, Awaitable
from kafka import KafkaConsumer
from datetime import datetime
import structlog

from src.models.risk_models import MarketData

logger = structlog.get_logger(__name__)


class MarketDataConsumer:
    """
    Kafka consumer for the market-data topic.
    Deserializes MarketData events and invokes a handler callback
    for downstream risk processing.
    """

    def __init__(
        self,
        bootstrap_servers: str,
        topic: str = "market-data",
        group_id: str = "risk-processor",
        auto_offset_reset: str = "latest",
    ):
        self.consumer = KafkaConsumer(
            topic,
            bootstrap_servers=bootstrap_servers,
            group_id=group_id,
            auto_offset_reset=auto_offset_reset,
            value_deserializer=lambda v: json.loads(v.decode("utf-8")),
            key_deserializer=lambda k: k.decode("utf-8") if k else None,
            enable_auto_commit=True,
            max_poll_interval_ms=300_000,
        )
        self.topic = topic
        logger.info("MarketDataConsumer initialized", topic=topic, group=group_id)

    def _deserialize(self, raw: dict) -> MarketData:
        return MarketData(
            symbol=raw["symbol"],
            price=raw["price"],
            timestamp=datetime.fromisoformat(raw["timestamp"]),
            bid=raw.get("bid"),
            ask=raw.get("ask"),
            volume=raw.get("volume"),
        )

    def consume(self, handler: Callable[[MarketData], Awaitable[None]]):
        """
        Blocking consume loop. Calls async handler for each message.
        Runs handler in a new event loop per message for Lambda compatibility.
        """
        logger.info("Consumer started, waiting for messages...")
        for message in self.consumer:
            try:
                market_data = self._deserialize(message.value)
                logger.debug(
                    "Message received",
                    symbol=market_data.symbol,
                    price=market_data.price,
                    offset=message.offset,
                )
                asyncio.get_event_loop().run_until_complete(handler(market_data))
            except Exception as e:
                logger.error(
                    "Failed to process message",
                    error=str(e),
                    offset=message.offset,
                )

    def close(self):
        self.consumer.close()
        logger.info("MarketDataConsumer closed")
