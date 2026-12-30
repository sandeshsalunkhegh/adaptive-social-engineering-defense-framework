# src/module1_ingestion/email_ingestor.py
from src.utils.logger import get_logger
from src.config.settings import settings # Not strictly needed for this file, but kept for context if it were to fetch real emails
from src.event_bus.producer import event_producer # FIX: Use correct instance
from src.utils.constants import TOPIC_INGESTION
from src.utils.exceptions import EventBusError
import hashlib # For creating a unique hash for communication_id
from datetime import datetime # For handling timestamps
import base64 # Only if handling real attachment encoding/decoding

logger = get_logger(__name__)

# Placeholder: You'd integrate with actual Gmail/Outlook API here
# For simplicity, we'll simulate fetching an email.

class EmailIngestor:
    def __init__(self):
        # Initialize API client (e.g., Google's discovery service for Gmail API)
        logger.info("EmailIngestor initialized. (API client placeholder)")

    def _generate_communication_id(self, sender, recipient, subject, timestamp):
        # Create a unique ID for the communication
        hash_input = f"{sender}-{recipient}-{subject}-{timestamp}"
        return hashlib.sha256(hash_input.encode()).hexdigest()

    async def fetch_emails(self, simulate_email_count: int = 1):
        """Simulates fetching emails and publishes them to the event bus asynchronously."""
        logger.info(f"Simulating fetching {simulate_email_count} email(s)...")
        for i in range(simulate_email_count):
            # In a real scenario, this would involve API calls to fetch actual emails
            # Example simulated email data
            comm_id = self._generate_communication_id(
                f"phisher{i}@example.com", "target@yourorg.com",
                f"Urgent Action Required - Payment Discrepancy #{i}",
                datetime.utcnow().isoformat()
            )
            email_data = {
                "communication_id": comm_id,
                "comm_type": "email",
                "sender": f"phisher{i}@example.com",
                "sender_id": f"phisher{i}@example.com",
                "recipient": "target@yourorg.com",
                "recipient_id": "target@yourorg.com",
                "timestamp": datetime.utcnow().isoformat(),
                "subject": f"Urgent Action Required - Payment Discrepancy #{i}",
                "body": f"Dear target,\n\nOur records indicate a significant discrepancy in your recent payment. Please review the attached document and click on the link immediately to resolve this. Your immediate action is crucial to avoid service interruption.\n\nBest regards,\nAccounts Department\n\nLink: http://malicious-link.com/confirm/{i}\n\nAttachment: invoice_{i}.pdf",
                "text_content": f"Dear target,\n\nOur records indicate a significant discrepancy in your recent payment. Please review the attached document and click on the link immediately to resolve this. Your immediate action is crucial to avoid service interruption.\n\nBest regards,\nAccounts Department\n\nLink: http://malicious-link.com/confirm/{i}\n\nAttachment: invoice_{i}.pdf",
                "attachments": [
                    {"filename": f"invoice_{i}.pdf", "content_type": "application/pdf", "size": "100KB", "data_base64": "JVBERi0xLjQKJ..."} # base64 placeholder
                ],
                "headers": {"From": f"phisher{i}@example.com", "To": "target@yourorg.com", "Subject": f"Urgent Action Required - Payment Discrepancy #{i}"}
            }

            try:
                # Publish raw data to the 'raw_communications' queue
                await event_producer.publish(TOPIC_INGESTION, {
                    "event_type": "NEW_COMMUNICATION_RAW",
                    "data": email_data
                }, key=comm_id) # Add a key for message ordering/partitioning
                logger.info(f"Published simulated email {comm_id} to '{TOPIC_INGESTION}' queue.")
            except EventBusError as e:
                logger.error(f"Failed to publish email {comm_id} to event bus: {e}")
            except Exception as e:
                logger.error(f"An unexpected error occurred while publishing email {comm_id}: {e}", exc_info=True)
