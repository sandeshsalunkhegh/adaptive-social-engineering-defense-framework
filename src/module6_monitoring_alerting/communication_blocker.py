# src/module6_monitoring_alerting/communication_blocker.py
import json
import os
import asyncio

from src.utils.logger import get_logger
from src.event_bus.consumer import KafkaConsumer
from src.event_bus.producer import event_producer
from src.database.connection_manager import get_session
from src.database.crud_operations import get_ingested_message, update_ingested_message
from src.database.models import CommunicationRecord
from src.utils.constants import (
    TOPIC_ALERTS, TOPIC_RESPONSE_ACTIONS, # New topic for response actions
    COMM_TYPE_EMAIL, COMM_TYPE_CHAT, COMM_TYPE_VOICE, COMM_TYPE_VIDEO,
    STATUS_BLOCKED_EMAIL, STATUS_BLOCKED_CHAT, STATUS_TERMINATED_CALL, STATUS_ERROR
)
from src.utils.exceptions import EventBusError, DatabaseError

logger = get_logger(__name__)

class CommunicationBlocker:
    def __init__(self):
        # CommunicationBlocker listens to TOPIC_ALERTS for critical incidents
        self.consumer = KafkaConsumer(
            topic=TOPIC_ALERTS, # Listen to alerts, then filter by risk level
            group_id="communication_blocker_group",
            callback_func=self.handle_block_request
        )
        self.consumer_task: asyncio.Task = None
        logger.info(f"CommunicationBlocker initialized, listening for {TOPIC_ALERTS}.")

    async def _block_email(self, comm_id: str, sender: str, recipient: str, subject: str):
        """Simulates blocking an email and publishes the action."""
        logger.critical(f"ACTION: Blocking email (ID: {comm_id}) from '{sender}' to '{recipient}' with subject '{subject}'")
        # In a real system, this would integrate with:
        # - Email Gateway API (e.g., Microsoft 365 Defender, Proofpoint, Mimecast)
        # - SMTP server rules
        try:
            async for session in get_session():
                await update_ingested_message(session, comm_id, {"status": STATUS_BLOCKED_EMAIL})
            logger.info(f"Email {comm_id} marked as {STATUS_BLOCKED_EMAIL} in DB.")
            await event_producer.publish(TOPIC_RESPONSE_ACTIONS, {
                "event_type": "COMMUNICATION_BLOCKED",
                "communication_id": comm_id,
                "action_type": "EMAIL_BLOCK",
                "details": {"sender": sender, "recipient": recipient, "subject": subject}
            }, key=comm_id)
        except (DatabaseError, EventBusError) as e:
            logger.error(f"Error blocking email {comm_id}: {e}", exc_info=True)
            async for session in get_session():
                await update_ingested_message(session, comm_id, {"status": STATUS_ERROR, "last_error": str(e)})

    async def _block_chat_message(self, comm_id: str, sender: str, recipient: str, message_text: str):
        """Simulates blocking/deleting a chat message and publishes the action."""
        logger.critical(f"ACTION: Blocking/Deleting chat message (ID: {comm_id}) from '{sender}' to '{recipient}'")
        # Integrate with Slack API, MS Teams API to delete message or ban user.
        try:
            async for session in get_session():
                await update_ingested_message(session, comm_id, {"status": STATUS_BLOCKED_CHAT})
            logger.info(f"Chat message {comm_id} marked as {STATUS_BLOCKED_CHAT} in DB.")
            await event_producer.publish(TOPIC_RESPONSE_ACTIONS, {
                "event_type": "COMMUNICATION_BLOCKED",
                "communication_id": comm_id,
                "action_type": "CHAT_BLOCK",
                "details": {"sender": sender, "recipient": recipient, "message_text_summary": message_text[:100]}
            }, key=comm_id)
        except (DatabaseError, EventBusError) as e:
            logger.error(f"Error blocking chat message {comm_id}: {e}", exc_info=True)
            async for session in get_session():
                await update_ingested_message(session, comm_id, {"status": STATUS_ERROR, "last_error": str(e)})

    async def _terminate_call(self, comm_id: str, sender: str, recipient: str):
        """Simulates terminating a voice/video call and publishes the action."""
        logger.critical(f"ACTION: Terminating call (ID: {comm_id}) between '{sender}' and '{recipient}'")
        # Integrate with VoIP/PBX system APIs (e.g., Twilio, Asterisk, Cisco Call Manager)
        try:
            async for session in get_session():
                await update_ingested_message(session, comm_id, {"status": STATUS_TERMINATED_CALL})
            logger.info(f"Call {comm_id} marked as {STATUS_TERMINATED_CALL} in DB.")
            await event_producer.publish(TOPIC_RESPONSE_ACTIONS, {
                "event_type": "COMMUNICATION_BLOCKED",
                "communication_id": comm_id,
                "action_type": "CALL_TERMINATION",
                "details": {"sender": sender, "recipient": recipient}
            }, key=comm_id)
        except (DatabaseError, EventBusError) as e:
            logger.error(f"Error terminating call {comm_id}: {e}", exc_info=True)
            async for session in get_session():
                await update_ingested_message(session, comm_id, {"status": STATUS_ERROR, "last_error": str(e)})


    async def handle_block_request(self, message: dict):
        """
        Asynchronous callback to handle incoming final decision results and trigger blocking actions.
        """
        event_type = message.get("event_type")
        comm_id = message.get("communication_id")

        if event_type != "SECURITY_ALERT" or not comm_id: # Expecting SECURITY_ALERT from DecisionMaker
            logger.warning(f"CommunicationBlocker received unexpected event type or missing data: {message}. Skipping.")
            return

        risk_level = message.get("risk_level", "UNKNOWN")
        if "governance" not in message:
            policy_allows_block = risk_level == "CRITICAL"
        else:
            governance = message.get("governance")
            allowed_actions = governance.get("allowed_automated_actions") if isinstance(governance, dict) else None
            policy_allows_block = isinstance(allowed_actions, list) and "block" in allowed_actions
        
        # Only block for critical threats and if explicitly enabled
        if policy_allows_block and os.getenv("ENABLE_COMMUNICATION_BLOCKING", "False").lower() == "true":
            logger.info(f"CommunicationBlocker considering blocking for {comm_id} (Risk: {risk_level})")
            
            comm_details = message.get("details", {}) # Get full details from the alert message
            
            # Fetch comm_type from DB if not present in details message (though it should be)
            comm_type = comm_details.get("comm_type")
            if not comm_type:
                try:
                    async for session in get_session():
                        record = await get_ingested_message(session, comm_id)
                        if record:
                            comm_type = record.comm_type
                            comm_details["sender_id"] = record.sender_id
                            comm_details["recipient_id"] = record.recipient_id
                            comm_details["subject"] = record.subject
                            comm_details["content_summary"] = record.content_summary
                        else:
                            logger.warning(f"Communication record not found in DB for {comm_id} for blocking. Cannot proceed.")
                            return # Cannot block if details are missing
                except DatabaseError as e:
                    logger.error(f"Database error fetching record for {comm_id} for blocking: {e}", exc_info=True)
                    return

            if comm_type == COMM_TYPE_EMAIL:
                await self._block_email(comm_id, comm_details.get("sender_id", "N/A"), comm_details.get("recipient_id", "N/A"), comm_details.get("subject", "N/A"))
            elif comm_type == COMM_TYPE_CHAT:
                await self._block_chat_message(comm_id, comm_details.get("sender_id", "N/A"), comm_details.get("recipient_id", "N/A"), comm_details.get("content_summary", "N/A"))
            elif comm_type in [COMM_TYPE_VOICE, COMM_TYPE_VIDEO]:
                await self._terminate_call(comm_id, comm_details.get("sender_id", "N/A"), comm_details.get("recipient_id", "N/A"))
            else:
                logger.warning(f"Unsupported communication type for blocking: {comm_type} for {comm_id}. No action taken.")
        else:
            logger.info(f"Communication {comm_id} did not meet governance/blocking policy. No blocking action triggered.")

    async def start(self):
        logger.info("CommunicationBlocker started.")
        self.consumer_task = asyncio.create_task(self.consumer.start_consuming())
        await self.consumer_task # Keep the main task running until consumer stops

    async def stop(self):
        if self.consumer:
            await self.consumer.close()
        if self.consumer_task:
            self.consumer_task.cancel()
            try:
                await self.consumer_task
            except asyncio.CancelledError:
                logger.info("CommunicationBlocker consumer task cancelled.")
        logger.info("CommunicationBlocker stopped.")

if __name__ == "__main__":
    # To run this for testing:
    # 1. Start Kafka and PostgreSQL (docker-compose up -d)
    # 2. Ensure Module 5's decision_maker.py is running and publishing to TOPIC_ALERTS.
    # 3. Set ENABLE_COMMUNICATION_BLOCKING=True in your .env to activate.
    # 4. Ingest a communication that you expect to be CRITICAL risk.
    # 5. Run this script:
    #    python -m src.module6_monitoring_alerting.communication_blocker
    async def run_blocker():
        blocker = CommunicationBlocker()
        try:
            await blocker.start()
        except EventBusError as e:
            logger.critical(f"CommunicationBlocker could not start due to event bus error: {e}", exc_info=True)
            await blocker.stop()
        except Exception as e:
            logger.error(f"CommunicationBlocker crashed unexpectedly: {e}", exc_info=True)
            await blocker.stop()

    asyncio.run(run_blocker())
