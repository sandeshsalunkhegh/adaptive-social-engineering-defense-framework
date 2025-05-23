# src/event_bus/interface.py
from abc import ABC, abstractmethod
from typing import Any, Dict, List, Optional

class EventProducer(ABC):
    """Abstract base class for event producers."""

    @abstractmethod
    async def connect(self):
        """Establishes connection to the event bus."""
        pass

    @abstractmethod
    async def disconnect(self):
        """Closes connection to the event bus."""
        pass

    @abstractmethod
    async def publish(self, topic: str, message: Dict[str, Any], key: Optional[bytes] = None):
        """
        Publishes a message to a specified topic.
        Args:
            topic (str): The Kafka topic to publish to.
            message (Dict[str, Any]): The message payload (will be serialized to JSON).
            key (Optional[bytes]): An optional key for the message, used for partitioning.
                                   Should be bytes.
        """
        pass

class EventConsumer(ABC):
    """Abstract base class for event consumers."""

    @abstractmethod
    async def connect(self):
        """Establishes connection to the event bus."""
        pass

    @abstractmethod
    async def disconnect(self):
        """Closes connection to the event bus."""
        pass

    @abstractmethod
    async def consume(self, topic: str, group_id: str, handler):
        """
        Starts consuming messages from a topic and passes them to a handler.
        This method should block indefinitely until stop_consuming is called or an error occurs.
        Args:
            topic (str): The Kafka topic to consume from.
            group_id (str): The consumer group ID.
            handler (Callable): An async function to call for each consumed message.
                                It should accept (topic, key, value, headers, timestamp).
        """
        pass

    @abstractmethod
    async def stop_consuming(self):
        """Stops the consumer gracefully."""
        pass
