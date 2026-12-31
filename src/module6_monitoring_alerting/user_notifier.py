# src/module6_monitoring_alerting/user_notifier.py
import json
import requests # For sending notifications via webhooks (e.g., internal chat)
import asyncio
import os

from src.utils.logger import get_logger
from src.event_bus.consumer import KafkaConsumer
from src.event_bus.producer import kafka_producer # To publish notification actions
from src.database.connection_manager import get_session
from src.database.crud_operations import get_ingested_message, update_ingested_message
from src.database.models import CommunicationRecord
from src.utils.constants import TOPIC_ALERTS, TOPIC_RESPONSE_ACTIONS, STATUS_USER_NOTIFIED, STATUS_ERROR
from src.utils.exceptions import EventBusError, DatabaseError

logger = get_logger(__name__)

class UserNotifier:
    def __init__(self):
        # UserNotifier listens to TOPIC_ALERTS to inform users
        self.consumer = KafkaConsumer(
            topic=TOPIC_ALERTS,
            group_id="user_notifier_group",
            callback_func=self.handle_notification_request
        )
        self.consumer_task: asyncio.Task = None
        logger.info(f"UserNotifier initialized, listening for {TOPIC_ALERTS}.")

        # --- Configuration for user notification channels ---
        self.internal_chat_webhook_url = os.getenv("INTERNAL_CHAT_WEBHOOK_URL") # e.g., for direct messages to users
        self.enable_all_risk_level_notifications = os.getenv("ENABLE_ALL_RISK_LEVEL_NOTIFICATIONS", "False").lower() == "true"


    def _format_user_notification_message(self, comm_id: str, risk_level: str, sender_id: str, recipient_id: str, subject: str, comm_type: str) -> str:
        """Formats a user-friendly notification message."""
        if risk_level in ["CRITICAL", "HIGH"]:
            message = (
                f"⚠️ **Security Alert: Suspicious {comm_type.capitalize()} Detected** ⚠️\n"
                f"A communication from `{sender_id}` (Subject: `{subject[:100]}...`) intended for `{recipient_id}` has been flagged as **{risk_level} risk**.\n"
                "**DO NOT interact with it.** It may be a social engineering attempt.\n"
                f"The security team has been alerted and is taking action. Communication ID: `{comm_id}`\n"
                "Please report any similar suspicious activity."
            )
        elif risk_level == "MEDIUM":
            message = (
                f"💡 **Security Advisory: Potentially Suspicious {comm_type.capitalize()}** 💡\n"
                f"A communication from `{sender_id}` (Subject: `{subject[:100]}...`) intended for `{recipient_id}` has been flagged as **{risk_level} risk**.\n"
                "Please exercise caution. If it seems unusual, **DO NOT interact** and report it.\n"
                f"Communication ID: `{comm_id}`"
            )
        else: # Low or Safe
            message = (
                f"✅ **Communication Processed: {comm_type.capitalize()} from {sender_id}** ✅\n"
                f"Communication ID: `{comm_id}` has been analyzed and deemed {risk_level} risk. No immediate action required on your part."
            )
        return message

    async def _send_internal_chat_notification(self, recipient_id: str, message: str):
        """
        Sends a notification to a user via an internal chat system asynchronously.
        This often requires mapping user ID to chat ID or using a bot.
        For simplicity, we'll just log it and simulate a webhook post.
        """
        if not self.internal_chat_webhook_url:
            logger.warning("Internal chat webhook URL not configured. Skipping chat notification.")
            return

        # In a real system, you'd need to resolve recipient_id to a chat user ID or handle direct messages.
        # This is a placeholder for that complex integration.
        payload = {"text": f"To user {recipient_id}: {message}"}
        try:
            loop = asyncio.get_running_loop()
            await loop.run_in_executor(
                None, requests.post, self.internal_chat_webhook_url, json=payload, timeout=5
            )
            logger.info(f"Internal chat notification sent to user {recipient_id}.")
        except requests.exceptions.RequestException as e:
            logger.error(f"Failed to send internal chat notification to {recipient_id}: {e}")
        except Exception as e:
            logger.error(f"Error in _send_internal_chat_notification: {e}", exc_info=True)

    async def handle_notification_request(self, message: dict):
        """
        Asynchronous callback to handle incoming final decision results and trigger user notifications.
        """
        event_type = message.get("event_type")
        comm_id = message.get("communication_id")

        if event_type != "SECURITY_ALERT" or not comm_id: # Expecting SECURITY_ALERT from DecisionMaker
            logger.warning(f"UserNotifier received unexpected event type or missing data: {message}. Skipping.")
            return

        risk_level = message.get("risk_level", "UNKNOWN")
        
        comm_details = message.get("details", {}) # Get full details from the alert message
        
        # Extract necessary details from the message or fetch from DB if needed
        sender_id = comm_details.get("sender_id")
        recipient_id = comm_details.get("recipient_id")
        subject = comm_details.get("subject", "N/A")
        comm_type = comm_details.get("comm_type", "N/A")

        if not recipient_id:
            logger.warning(f"No recipient ID found for {comm_id}. Cannot send user notification.")
            return
        
        # Decide which notifications to send based on risk level and configuration
        if risk_level in ["CRITICAL", "HIGH", "MEDIUM"] or self.enable_all_risk_level_notifications:
            notification_message = self._format_user_notification_message(
                comm_id, risk_level, sender_id, recipient_id, subject, comm_type
            )
            
            await self._send_internal_chat_notification(recipient_id, notification_message)
            
            # Optionally update DB status
            try:
                async for session in get_session():
                    await update_ingested_message(session, comm_id, {"status": STATUS_USER_NOTIFIED})
                logger.info(f"Communication {comm_id} DB record marked as {STATUS_USER_NOTIFIED}.")
                await kafka_producer.publish(TOPIC_RESPONSE_ACTIONS, {
                    "event_type": "USER_NOTIFIED",
                    "communication_id": comm_id,
                    "action_type": "USER_NOTIFICATION",
                    "details": {"recipient_id": recipient_id, "risk_level": risk_level}
                }, key=comm_id)
            except (DatabaseError, EventBusError) as e:
                logger.error(f"Error updating DB or publishing user notification status for {comm_id}: {e}", exc_info=True)
                async for session in get_session():
                    await update_ingested_message(session, comm_id, {"status": STATUS_ERROR, "last_error": str(e)})
        else:
            logger.info(f"Communication {comm_id} has {risk_level} risk. No user notification triggered based on policy.")

    async def start(self):
        logger.info("UserNotifier started.")
        self.consumer_task = asyncio.create_task(self.consumer.start_consuming())
        await self.consumer_task

    async def stop(self):
        if self.consumer:
            await self.consumer.close()
        if self.consumer_task:
            self.consumer_task.cancel()
            try:
                await self.consumer_task
            except asyncio.CancelledError:
                logger.info("UserNotifier consumer task cancelled.")
        logger.info("UserNotifier stopped.")

if __name__ == "__main__":
    # To run this for testing:
    # 1. Start Kafka and PostgreSQL (docker-compose up -d)
    # 2. Ensure Module 5's decision_maker.py is running and publishing to TOPIC_ALERTS.
    # 3. Set INTERNAL_CHAT_WEBHOOK_URL in your .env for actual notifications.
    # 4. Set ENABLE_ALL_RISK_LEVEL_NOTIFICATIONS=True if you want to notify for all risk levels.
    # 5. Run this script:
    #    python -m src.module6_monitoring_alerting.user_notifier
    async def run_notifier():
        notifier = UserNotifier()
        try:
            await notifier.start()
        except EventBusError as e:
            logger.critical(f"UserNotifier could not start due to event bus error: {e}", exc_info=True)
            await notifier.stop()
        except Exception as e:
            logger.error(f"UserNotifier crashed unexpectedly: {e}", exc_info=True)
            await notifier.stop()

    asyncio.run(run_notifier())
