# src/module6_monitoring_alerting/alert_manager.py
import json
import requests # For webhooks
import asyncio
import os

from src.utils.logger import get_logger
from src.event_bus.consumer import KafkaConsumer
from src.database.connection_manager import get_session
from src.database.crud_operations import get_ingested_message
from src.database.models import CommunicationRecord # Import the model for type hinting
from src.utils.constants import TOPIC_ALERTS, STATUS_ALERTED
from src.utils.exceptions import EventBusError, DatabaseError

logger = get_logger(__name__)

class AlertManager:
    def __init__(self):
        # AlertManager now listens to TOPIC_ALERTS, which is published by DecisionMaker
        self.consumer = KafkaConsumer(
            topic=TOPIC_ALERTS,
            group_id="alert_manager_group",
            callback_func=self.handle_alert_trigger
        )
        self.consumer_task: asyncio.Task = None
        logger.info(f"AlertManager initialized, listening for {TOPIC_ALERTS}.")

        # --- Configuration for external alerting services ---
        self.slack_webhook_url = os.getenv("SLACK_WEBHOOK_URL")
        self.siem_api_endpoint = os.getenv("SIEM_API_ENDPOINT")
        self.dashboard_base_url = os.getenv("DASHBOARD_BASE_URL", "http://localhost:8000/dashboard").rstrip("/")

    def _format_alert_message(self, comm_id: str, risk_level: str, overall_score: float, detected_threats: list, comm_details: dict) -> str:
        """Formats a human-readable alert message."""
        # Ensure detected_threats is a list for join
        detected_threats_str = ', '.join(detected_threats) if detected_threats else 'None'

        message = (
            f"🚨 **ASE ALERT: {risk_level} Threat Detected** 🚨\n"
            f"**Communication ID:** `{comm_id}`\n"
            f"**Risk Level:** `{risk_level}` (Score: `{overall_score:.4f}`)\n"
            f"**Sender ID:** `{comm_details.get('sender_id', 'N/A')}`\n"
            f"**Recipient ID:** `{comm_details.get('recipient_id', 'N/A')}`\n"
            f"**Type:** `{comm_details.get('comm_type', 'N/A')}`\n"
            f"**Subject/Summary:** `{comm_details.get('subject', comm_details.get('content_summary', 'N/A'))[:150]}...`\n"
            f"**Detected Issues:** {detected_threats_str}\n"
            f"🔗 [View Details in Dashboard]({self.dashboard_base_url}/api/dashboard/communication/{comm_id})"
        )
        return message

    async def _send_slack_alert(self, message: str):
        """Sends an alert to a Slack channel via webhook asynchronously."""
        if not self.slack_webhook_url:
            logger.warning("Slack webhook URL not configured. Skipping Slack alert.")
            return
        
        payload = {"text": message}
        try:
            # Use asyncio-compatible HTTP client if available, or run in ThreadPoolExecutor
            # For quick operationalization, requests can be blocking.
            # In production, consider aiohttp or httpx for true async.
            loop = asyncio.get_running_loop()
            await loop.run_in_executor(
                None, requests.post, self.slack_webhook_url, json=payload, timeout=5
            )
            logger.info("Slack alert sent successfully.")
        except requests.exceptions.RequestException as e:
            logger.error(f"Failed to send Slack alert: {e}")
        except Exception as e:
            logger.error(f"Error in _send_slack_alert: {e}", exc_info=True)


    async def _send_siem_event(self, comm_id: str, risk_level: str, overall_score: float, detected_threats: list, comm_details: dict):
        """Sends an event to a SIEM system (e.g., Splunk, Elastic) via API asynchronously."""
        if not self.siem_api_endpoint:
            logger.warning("SIEM API endpoint not configured. Skipping SIEM event.")
            return

        siem_event = {
            "event_type": "ASE_Threat_Detection",
            "communication_id": comm_id,
            "risk_level": risk_level,
            "overall_risk_score": overall_score,
            "detected_threats": detected_threats,
            "sender_id": comm_details.get("sender_id"),
            "recipient_id": comm_details.get("recipient_id"),
            "comm_type": comm_details.get("comm_type"),
            "timestamp": comm_details.get("timestamp"),
            "subject": comm_details.get("subject"),
            "source_module": "ASE_Framework",
            "details": comm_details # Include full communication details if SIEM can handle
        }
        try:
            loop = asyncio.get_running_loop()
            await loop.run_in_executor(
                None, requests.post, self.siem_api_endpoint, json=siem_event, timeout=10
            )
            logger.info("SIEM event sent successfully.")
        except requests.exceptions.RequestException as e:
            logger.error(f"Failed to send SIEM event: {e}")
        except Exception as e:
            logger.error(f"Error in _send_siem_event: {e}", exc_info=True)

    async def handle_alert_trigger(self, message: dict):
        """
        Asynchronous callback to handle incoming final decision results and trigger alerts.
        This is called by the KafkaConsumer.
        """
        event_type = message.get("event_type")
        comm_id = message.get("communication_id")

        if event_type != "SECURITY_ALERT" or not comm_id: # Expecting SECURITY_ALERT from DecisionMaker
            logger.warning(f"AlertManager received unexpected event type or missing data: {message}. Skipping.")
            return

        overall_score = message.get("overall_score", 0.0)
        risk_level = message.get("risk_level", "UNKNOWN")
        detected_threats = message.get("detected_threats", [])
        comm_details_from_message = message.get("details", {}) # Details should come from DecisionMaker

        if risk_level in ["CRITICAL", "HIGH", "MEDIUM"]: # Only alert for higher risk levels
            logger.info(f"AlertManager preparing alert for {comm_id} (Risk: {risk_level})")
            
            # If comm_details from message is sufficient, no need to fetch from DB again.
            # However, if it's sparse, you might fetch more. For now, trust the message.
            comm_details = comm_details_from_message

            alert_message = self._format_alert_message(comm_id, risk_level, overall_score, detected_threats, comm_details)
            
            # Send to various channels concurrently
            await asyncio.gather(
                self._send_slack_alert(alert_message),
                self._send_siem_event(comm_id, risk_level, overall_score, detected_threats, comm_details)
            )
        else:
            logger.info(f"Communication {comm_id} is {risk_level}. No alert triggered by AlertManager.")


    async def start(self):
        logger.info("AlertManager started.")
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
                logger.info("AlertManager consumer task cancelled.")
        logger.info("AlertManager stopped.")

if __name__ == "__main__":
    # To run this for testing:
    # 1. Start Kafka and PostgreSQL (docker-compose up -d)
    # 2. Ensure Module 5's decision_maker.py is running and publishing to TOPIC_ALERTS.
    # 3. Set SLACK_WEBHOOK_URL and/or SIEM_API_ENDPOINT in your .env for actual alerts.
    # 4. Set DASHBOARD_BASE_URL (e.g., http://localhost:8000/dashboard) in your .env.
    # 5. Run this script:
    #    python -m src.module6_monitoring_alerting.alert_manager
    async def run_alert_manager():
        manager = AlertManager()
        try:
            await manager.start()
        except EventBusError as e:
            logger.critical(f"AlertManager could not start due to event bus error: {e}", exc_info=True)
            await manager.stop()
        except Exception as e:
            logger.error(f"AlertManager crashed unexpectedly: {e}", exc_info=True)
            await manager.stop()

    asyncio.run(run_alert_manager())
