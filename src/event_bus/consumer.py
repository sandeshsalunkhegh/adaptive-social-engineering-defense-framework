# src/event_bus/consumer.py
import json
from typing import Any, Dict, Callable, Optional, List
import asyncio
from aiokafka import AIOKafkaConsumer

from src.config.settings import settings
from src.utils.logger import get_logger
from src.event_bus.interface import EventConsumer as IEventConsumer # Alias for clarity
from src.event_bus.message_serializer import deserialize_message
from src.utils.decorators import async_retry
from src.utils.exceptions import EventBusError

logger = get_logger(__name__)

class KafkaConsumer(IEventConsumer):
    """
    A Kafka consumer implementation using aiokafka.
    """
    def __init__(
        self,
        topic: Optional[str] = None,
        group_id: Optional[str] = None,
        callback_func: Optional[Callable[[Dict[str, Any]], Any]] = None,
    ):
        # Legacy constructor args retained for backward compatibility.
        self._consumer: Optional[AIOKafkaConsumer] = None
        self._connected: bool = False
        self._running: bool = False
        self._consumer_task: Optional[asyncio.Task] = None
        self._default_topics: List[str] = [topic] if topic else []
        self._group_id: Optional[str] = group_id
        self._callback_func: Optional[Callable[[Dict[str, Any]], Any]] = callback_func

    @async_retry(attempts=5, delay_seconds=2, backoff_factor=2, exceptions=(Exception, EventBusError,))
    async def connect(self):
        """Establishes connection to the Kafka consumer."""
        if self._connected and self._consumer:
            logger.info("Kafka Consumer already connected.")
            return

        logger.info(f"Connecting to Kafka consumer at {settings.KAFKA_BOOTSTRAP_SERVERS}...")
        try:
            self._consumer = AIOKafkaConsumer(
                bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
                group_id=self._group_id or settings.KAFKA_CONSUMER_GROUP_ID,
                auto_offset_reset=settings.KAFKA_AUTO_OFFSET_RESET,
                enable_auto_commit=settings.KAFKA_ENABLE_AUTO_COMMIT,
                auto_commit_interval_ms=settings.KAFKA_AUTO_COMMIT_INTERVAL_MS,
                client_id=settings.APP_NAME + "-consumer"
            )
            await self._consumer.start()
            self._connected = True
            logger.info("Kafka Consumer connected successfully.")
        except Exception as e:
            self._connected = False
            logger.error(f"Failed to connect to Kafka consumer: {e}", exc_info=True)
            raise EventBusError(f"Kafka consumer connection failed: {e}")

    async def disconnect(self):
        """Closes connection to the Kafka consumer."""
        if self._connected and self._consumer:
            logger.info("Disconnecting Kafka consumer...")
            try:
                await self.stop_consuming() # Ensure consumption is stopped first
                await self._consumer.stop()
                self._connected = False
                logger.info("Kafka Consumer disconnected.")
            except Exception as e:
                logger.error(f"Error disconnecting Kafka consumer: {e}", exc_info=True)
        else:
            logger.info("Kafka Consumer not connected, no disconnect needed.")

    async def consume(
        self,
        topics: Any = None,
        group_id: Optional[str] = None,
        handler: Optional[Callable[[Dict[str, Any]], Any]] = None,
    ):
        """
        Starts consuming messages from the specified topics and passes them to a handler.
        This method will run indefinitely in a background task.
        """
        # Support old two-arg usage: consume(topics, handler)
        if callable(group_id) and handler is None:
            handler = group_id
            group_id = None

        if topics is None:
            topics_list = list(self._default_topics)
        elif isinstance(topics, str):
            topics_list = [topics]
        else:
            topics_list = list(topics)

        if group_id:
            self._group_id = group_id
        if handler:
            self._callback_func = handler

        if not topics_list or self._callback_func is None:
            raise EventBusError("Kafka consumer requires topics and a handler callback.")

        if not self._connected or not self._consumer:
            logger.error("Kafka Consumer not connected. Cannot start consuming.")
            await self.connect() # Attempt to reconnect
            if not self._connected:
                raise EventBusError("Kafka consumer not connected after retry.")

        if self._running:
            logger.warning("Consumer is already running.")
            return

        self._running = True
        logger.info(
            f"Starting to consume messages from topics: {topics_list} "
            f"with group ID: {self._group_id or settings.KAFKA_CONSUMER_GROUP_ID}"
        )
        self._consumer.subscribe(topics=topics_list)

        # Create a background task to run the consumption loop
        self._consumer_task = asyncio.create_task(self._consumption_loop(self._callback_func))
        # Wait for the task to complete or be cancelled (do not await it here, let it run in background)

    async def _consumption_loop(self, handler: Callable[[Dict[str, Any]], None]):
        """Internal loop for message consumption."""
        try:
            async for msg in self._consumer:
                if not self._running:
                    logger.info("Consumption loop stopped by stop_consuming.")
                    break
                try:
                    message_value = deserialize_message(msg.value)
                    logger.debug(f"Received message from topic '{msg.topic}': "
                                 f"Offset={msg.offset}, Key={msg.key}, "
                                 f"Type={message_value.get('event_type', 'N/A')}")
                    
                    # Pass the full message data to the handler, or just the value
                    # The handler should be robust to handle potential errors
                    await handler(message_value) # Assuming handler is an async function
                except json.JSONDecodeError as e:
                    logger.error(f"Failed to decode JSON message from topic '{msg.topic}': {msg.value}. Error: {e}")
                except Exception as e:
                    logger.error(f"Error processing message from topic '{msg.topic}': {e}", exc_info=True)
                finally:
                    # If auto_commit is False, you'd manually commit here:
                    # await self._consumer.commit()
                    pass # aiokafka's auto_commit handles this if enabled
        except asyncio.CancelledError:
            logger.info("Kafka consumer consumption loop cancelled.")
        except Exception as e:
            logger.error(f"Kafka consumer consumption loop encountered an unexpected error: {e}", exc_info=True)
        finally:
            self._running = False # Mark as stopped
            logger.info("Kafka consumer consumption loop exited.")

    async def stop_consuming(self):
        """Stops the consumer gracefully."""
        if self._running and self._consumer_task:
            logger.info("Stopping Kafka consumer consumption loop...")
            self._running = False # Signal the loop to stop
            self._consumer_task.cancel() # Request cancellation of the task
            try:
                await self._consumer_task # Wait for the task to finish cancelling
                logger.info("Kafka consumer consumption loop stopped.")
            except asyncio.CancelledError:
                logger.info("Kafka consumer consumption task successfully cancelled.")
            except Exception as e:
                logger.error(f"Error waiting for consumer task to stop: {e}", exc_info=True)
        else:
            logger.info("Consumer is not running, no need to stop.")

    async def start_consuming(self):
        """Legacy entry point used by older module implementations."""
        await self.consume()
        if self._consumer_task:
            await self._consumer_task

    async def close(self):
        """Legacy alias for disconnect()."""
        await self.disconnect()

# Global instance of KafkaConsumer (for a single consumer process per service)
# If a service needs to consume from multiple topics with different handlers,
# it might instantiate multiple KafkaConsumer objects.
event_consumer = KafkaConsumer()
