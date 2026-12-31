# src/module6_monitoring_alerting/soar_integrator.py
import json
import requests # For SOAR API calls
import asyncio
import os

from src.utils.logger import get_logger
from src.event_bus.consumer import KafkaConsumer
from src.event_bus.producer import kafka_producer
from src.database.connection_manager import get_session
from src.database.crud_operations import get_ingested_message, update_ingested_message
from src.database.models import CommunicationRecord
from src.utils.constants import TOPIC_ALERTS, TOPIC_RESPONSE_ACTIONS, STATUS_SOAR_INTEGRATED, STATUS_ERROR
from src.utils.exceptions import EventBusError, DatabaseError

logger = get_logger(__name__)

class SOARIntegrator:
    def __init__(self):
        # SOARIntegrator listens to TOPIC_ALERTS for incidents to escalate
        self.consumer = KafkaConsumer(
            topic=TOPIC_ALERTS,
            group_id="soar_integrator_group",
            callback_func=self.integrate_with_soar
        )
        self.consumer_task: asyncio.Task = None
        logger.info(f"SOARIntegrator initialized, listening for {TOPIC_ALERTS}.")

        # --- Configuration for SOAR platform ---
        self.soar_api_base_url = os.getenv("SOAR_API_BASE_URL")
        self.soar_api_key = os.getenv("SOAR_API_KEY") # Or token/credentials

    async def _create_soar_incident(self, comm_id: str, risk_level: str, overall_score: float, detected_threats: list, comm_details: dict):
        """
        Creates an incident in the SOAR platform asynchronously.
        This is a highly simplified example. Real SOAR platforms have complex APIs.
        """
        if not self.soar_api_base_url or not self.soar_api_key:
            logger.warning("SOAR API URL or Key not configured. Skipping SOAR incident creation.")
            return

        incident_payload = {
            "title": f"ASE Threat: {risk_level} - Communication ID {comm_id}",
            "description": f"Automated detection of social engineering attempt.\n"
                           f"Risk Level: {risk_level} (Score: {overall_score:.4f})\n"
                           f"Detected Threats: {', '.join(detected_threats)}\n"
                           f"Sender ID: {comm_details.get('sender_id')}\n"
                           f"Recipient ID: {comm_details.get('recipient_id')}\n"
                           f"Type: {comm_details.get('comm_type')}\n"
                           f"Subject/Summary: {comm_details.get('subject', comm_details.get('content_summary'))}",
            "severity": risk_level, # Map to SOAR severity levels if different
            "status": "New",
            "tags": ["ASE_Framework", "Deepfake", "SocialEngineering", comm_details.get('comm_type')],
            "custom_fields": { # Add all relevant data as custom fields
                "communication_id": comm_id,
                "sender_id": comm_details.get('sender_id'),
                "recipient_id": comm_details.get('recipient_id'),
                "overall_risk_score": overall_score,
                "detected_threats_list": detected_threats,
                # Include specific module scores if desired, assuming they are in comm_details
                "contextual_anomaly_score": comm_details.get("contextual_anomaly_score"),
                "content_analysis_score": comm_details.get("content_analysis_score"),
                "overall_deepfake_score": comm_details.get("overall_deepfake_score"),
                "recognized_intent": comm_details.get("recognized_intent")
            }
        }
        
        headers = {"Authorization": f"Bearer {self.soar_api_key}", "Content-Type": "application/json"}
        incident_endpoint = f"{self.soar_api_base_url}/incidents" # Example endpoint

        try:
            loop = asyncio.get_running_loop()
            response = await loop.run_in_executor(
                None, requests.post, incident_endpoint, headers=headers, json=incident_payload, timeout=15
            )
            response.raise_for_status()
            soar_incident_id = response.json().get("id", "N/A") # Get incident ID from SOAR response
            logger.info(f"SOAR incident created successfully for {comm_id}. Incident ID: {soar_incident_id}")
            return soar_incident_id
        except requests.exceptions.RequestException as e:
            logger.error(f"Failed to create SOAR incident for {comm_id}: {e}", exc_info=True)
            return None
        except Exception as e:
            logger.error(f"Error in _create_soar_incident: {e}", exc_info=True)
            return None

    async def integrate_with_soar(self, message: dict):
        """
        Asynchronous callback to handle incoming final decision results and integrate with SOAR.
        """
        event_type = message.get("event_type")
        comm_id = message.get("communication_id")

        if event_type != "SECURITY_ALERT" or not comm_id: # Expecting SECURITY_ALERT from DecisionMaker
            logger.warning(f"SOARIntegrator received unexpected event type or missing data: {message}. Skipping.")
            return

        overall_score = message.get("overall_score", 0.0)
        risk_level = message.get("risk_level", "UNKNOWN")
        detected_threats = message.get("detected_threats", [])
        if "governance" not in message:
            policy_allows_soar = risk_level in ["CRITICAL", "HIGH"]
        else:
            governance = message.get("governance")
            allowed_actions = governance.get("allowed_automated_actions") if isinstance(governance, dict) else None
            policy_allows_soar = isinstance(allowed_actions, list) and "soar" in allowed_actions
        
        # Details should be comprehensive from DecisionMaker's alert
        comm_details = message.get("details", {}) 

        if policy_allows_soar: # Only create incidents for policy-approved threats
            logger.info(f"SOARIntegrator preparing incident for {comm_id} (Risk: {risk_level})")
            
            soar_incident_id = await self._create_soar_incident(comm_id, risk_level, overall_score, detected_threats, comm_details)
            
            if soar_incident_id:
                try:
                    async for session in get_session():
                        await update_ingested_message(session, comm_id, {"soar_incident_id": soar_incident_id, "status": STATUS_SOAR_INTEGRATED})
                    logger.info(f"Communication {comm_id} DB updated with SOAR Incident ID: {soar_incident_id}.")
                    await kafka_producer.publish(TOPIC_RESPONSE_ACTIONS, {
                        "event_type": "SOAR_INCIDENT_CREATED",
                        "communication_id": comm_id,
                        "action_type": "SOAR_INTEGRATION",
                        "details": {"soar_incident_id": soar_incident_id, "risk_level": risk_level}
                    }, key=comm_id)
                except (DatabaseError, EventBusError) as e:
                    logger.error(f"Error updating DB or publishing SOAR integration status for {comm_id}: {e}", exc_info=True)
                    async for session in get_session():
                        await update_ingested_message(session, comm_id, {"status": STATUS_ERROR, "last_error": str(e)})
            else:
                logger.error(f"SOAR incident creation failed for {comm_id}. DB not updated.")
        else:
            logger.info(f"Communication {comm_id} did not meet governance policy for SOAR escalation.")

    async def start(self):
        logger.info("SOARIntegrator started.")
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
                logger.info("SOARIntegrator consumer task cancelled.")
        logger.info("SOARIntegrator stopped.")

if __name__ == "__main__":
    # To run this for testing:
    # 1. Start Kafka and PostgreSQL (docker-compose up -d)
    # 2. Ensure Module 5's decision_maker.py is running and publishing to TOPIC_ALERTS.
    # 3. Set SOAR_API_BASE_URL and SOAR_API_KEY in your .env. (These should point to a mock SOAR or a real one)
    # 4. Run this script:
    #    python -m src.module6_monitoring_alerting.soar_integrator
    async def run_soar_integrator():
        integrator = SOARIntegrator()
        try:
            await integrator.start()
        except EventBusError as e:
            logger.critical(f"SOARIntegrator could not start due to event bus error: {e}", exc_info=True)
            await integrator.stop()
        except Exception as e:
            logger.error(f"SOARIntegrator crashed unexpectedly: {e}", exc_info=True)
            await integrator.stop()

    asyncio.run(run_soar_integrator())
