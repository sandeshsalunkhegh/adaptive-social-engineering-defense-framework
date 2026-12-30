# src/event_bus/producer.py
from typing import Any, Dict, Optional
import asyncio
from aiokafka import AIOKafkaProducer

from src.config.settings import settings
from src.utils.logger import get_logger
from src.event_bus.interface import EventProducer as IEventProducer # Alias for clarity
from src.event_bus.message_serializer import serialize_message
from src.utils.decorators import async_retry # Use our async retry decorator
from src.utils.exceptions import EventBusError

logger = get_logger(__name__)

class KafkaProducer(IEventProducer):
    """
    A Kafka producer implementation using aiokafka.
    """
    def __init__(self):
        self._producer: Optional[AIOKafkaProducer] = None
        self._connected: bool = False

    @async_retry(attempts=5, delay_seconds=2, backoff_factor=2, exceptions=(Exception, EventBusError,))
    async def connect(self):
        """Establishes connection to the Kafka producer."""
        if self._connected and self._producer:
            logger.info("Kafka Producer already connected.")
            return

        logger.info(f"Connecting to Kafka producer at {settings.KAFKA_BOOTSTRAP_SERVERS}...")
        try:
            self._producer = AIOKafkaProducer(
                bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
                client_id=settings.APP_NAME + "-producer"
            )
            await self._producer.start()
            self._connected = True
            logger.info("Kafka Producer connected successfully.")
        except Exception as e:
            self._connected = False
            logger.error(f"Failed to connect to Kafka producer: {e}", exc_info=True)
            raise EventBusError(f"Kafka producer connection failed: {e}")

    async def disconnect(self):
        """Closes connection to the Kafka producer."""
        if self._connected and self._producer:
            logger.info("Disconnecting Kafka producer...")
            try:
                await self._producer.stop()
                self._connected = False
                logger.info("Kafka Producer disconnected.")
            except Exception as e:
                logger.error(f"Error disconnecting Kafka producer: {e}", exc_info=True)
        else:
            logger.info("Kafka Producer not connected, no disconnect needed.")

    @async_retry(attempts=3, delay_seconds=1, exceptions=(EventBusError, asyncio.TimeoutError))
    async def publish(self, topic: str, message: Dict[str, Any], key: Optional[bytes] = None):
        """
        Publishes a message to a specified Kafka topic.
        The message will be serialized to JSON.
        """
        if not self._connected or not self._producer:
            logger.error(f"Kafka Producer not connected. Cannot publish message to topic: {topic}.")
            # Attempt to reconnect if not connected
            try:
                await self.connect()
                if not self._connected:
                    raise EventBusError("Kafka producer not connected after retry.")
            except EventBusError:
                raise # Re-raise if reconnection fails

        try:
            serialized_message = serialize_message(message)
            await self._producer.send_and_wait(topic, serialized_message, key=key)
            logger.debug(f"Published message to topic '{topic}': {message.get('event_type', 'N/A')}")
        except Exception as e:
            logger.error(f"Error publishing message to topic '{topic}': {e}", exc_info=True)
            raise EventBusError(f"Failed to publish message to topic {topic}: {e}")

# Global instance of KafkaProducer
event_producer = KafkaProducer()
# Compatibility alias used across modules/tests
kafka_producer = event_producer
