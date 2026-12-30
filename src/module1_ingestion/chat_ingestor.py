# src/module1_ingestion/chat_ingestor.py
from src.utils.logger import get_logger
from src.event_bus.producer import event_producer # Import the instance
from src.utils.constants import TOPIC_INGESTION
from src.utils.exceptions import EventBusError
from datetime import datetime
import hashlib

logger = get_logger(__name__)

class ChatIngestor:
    def __init__(self):
        # Initialize Chat API client (e.g., SlackClient, Teams SDK)
        logger.info("ChatIngestor initialized. (API client placeholder)")

    def _generate_communication_id(self, sender, recipient, message_text, timestamp):
        hash_input = f"{sender}-{recipient}-{message_text[:50]}-{timestamp}"
        return hashlib.sha256(hash_input.encode()).hexdigest()

    async def fetch_chat_messages(self, simulate_message_count: int = 1):
        """Simulates fetching chat messages and publishes them to the event bus asynchronously."""
        logger.info(f"Simulating fetching {simulate_message_count} chat message(s)...")
        for i in range(simulate_message_count):
            comm_id = self._generate_communication_id(
                f"deepfake_bot_{i}", "user@yourorg.com",
                f"Please click this link {i} for urgent update.",
                datetime.utcnow().isoformat()
            )
            chat_data = {
                "communication_id": comm_id,
                "comm_type": "chat",
                "sender": f"deepfake_bot_{i}",
                "sender_id": f"deepfake_bot_{i}",
                "recipient": "user@yourorg.com",
                "recipient_id": "user@yourorg.com",
                "timestamp": datetime.utcnow().isoformat(),
                "channel_id": "C1234567890",
                "message_text": f"Hey, it's me, your manager. I'm stuck in a meeting. Can you quickly approve this urgent invoice request? Click here: http://malicious-chat-link.com/approve/{i}",
                "text_content": f"Hey, it's me, your manager. I'm stuck in a meeting. Can you quickly approve this urgent invoice request? Click here: http://malicious-chat-link.com/approve/{i}"
            }

            try:
                await event_producer.publish(TOPIC_INGESTION, {
                    "event_type": "NEW_COMMUNICATION_RAW",
                    "data": chat_data
                }, key=comm_id) # Add a key for message ordering/partitioning
                logger.info(f"Published simulated chat message {comm_id} to '{TOPIC_INGESTION}' queue.")
            except EventBusError as e:
                logger.error(f"Failed to publish chat message {comm_id} to event bus: {e}")
            except Exception as e:
                logger.error(f"An unexpected error occurred while publishing chat message {comm_id}: {e}", exc_info=True)
