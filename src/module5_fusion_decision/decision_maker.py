# src/module5_fusion_decision/decision_maker.py
import json
import asyncio
from typing import Dict, List

from src.utils.logger import get_logger
from src.event_bus.consumer import KafkaConsumer
from src.event_bus.producer import event_producer
from src.database.connection_manager import get_session
from src.database.crud_operations import get_ingested_message, update_ingested_message
from src.database.models import CommunicationRecord # Import the model for type hinting
from src.utils.constants import TOPIC_ALERTS, TOPIC_FUSED_DEEPFAKE_RESULTS, STATUS_ALERTED, STATUS_ANALYZED, STATUS_ERROR
from src.utils.exceptions import DatabaseError, EventBusError

logger = get_logger(__name__)

class DecisionMaker:
    def __init__(self):
        # The DecisionMaker should listen to the final fused results from the multimodal_fusion module
        self.consumer = KafkaConsumer(
            topic=TOPIC_FUSED_DEEPFAKE_RESULTS, # Changed from "final_decision_results"
            group_id="decision_maker_group",
            callback_func=self.make_decision
        )
        self.consumer_task: asyncio.Task = None
        logger.info(f"DecisionMaker initialized, listening for {TOPIC_FUSED_DEEPFAKE_RESULTS}.")

    async def _send_alert(self, comm_id: str, risk_level: str, overall_score: float, detected_threats: list, comm_details: dict, governance: dict):
        """
        Publishes an alert message to the Kafka TOPIC_ALERTS topic.
        """
        alert_message_data = {
            "event_type": "SECURITY_ALERT",
            "communication_id": comm_id,
            "risk_level": risk_level,
            "overall_score": overall_score,
            "detected_threats": detected_threats,
            "details": comm_details,
            "governance": governance,
        }
        
        try:
            await event_producer.publish(TOPIC_ALERTS, alert_message_data, key=comm_id)
            logger.critical(f"🚨 ALERT PUBLISHED to {TOPIC_ALERTS} for Communication ID: {comm_id} (Risk: {risk_level})")
        except EventBusError as e:
            logger.error(f"Failed to publish alert for {comm_id}: {e}", exc_info=True)

        # In a real system, the 'alert_consumer' (a new module/service)
        # would pick up from TOPIC_ALERTS and integrate with:
        # - Email (SMTP): smtplib.SMTP(...)
        # - Slack/Teams webhooks: requests.post(...)
        # - SIEM (Splunk, Elastic, Sentinel): specific APIs/SDKs
        # - Incident Management System (ServiceNow, Jira): API calls

    def _build_governance_controls(self, risk_level: str) -> Dict[str, List[str]]:
        """
        Creates centralized governance controls for downstream automation.
        """
        allowed_actions: List[str] = []
        if risk_level in ["CRITICAL", "HIGH", "MEDIUM"]:
            allowed_actions.append("alert")
        if risk_level in ["CRITICAL", "HIGH"]:
            allowed_actions.extend(["soar", "counter_engage"])
        if risk_level == "CRITICAL":
            allowed_actions.append("block")

        return {
            "policy_version": "v1",
            "requires_human_review": risk_level in ["CRITICAL", "HIGH"],
            "allowed_automated_actions": allowed_actions,
        }

    async def _trigger_automated_response(self, comm_id: str, risk_level: str, comm_details: dict, governance: dict):
        """Simulates triggering an automated response based on risk level."""
        response_triggered = False
        allowed_actions = set(governance.get("allowed_automated_actions", []))

        if risk_level == "CRITICAL" and "block" in allowed_actions:
            logger.warning(f"AUTOMATED RESPONSE: Initiating quarantine/block for communication ID: {comm_id}")
            # Example: Publish to a "quarantine_action" topic
            # await kafka_producer.publish("quarantine_actions", {"comm_id": comm_id, "action": "quarantine"})
            response_triggered = True
        elif risk_level == "HIGH" and "counter_engage" in allowed_actions:
            logger.warning(f"AUTOMATED RESPONSE: Flagging for immediate human review for communication ID: {comm_id}")
            # Example: Publish to a "human_review_queue" topic
            # await kafka_producer.publish("human_review_queue", {"comm_id": comm_id, "priority": "high"})
            response_triggered = True

        if response_triggered:
            logger.info(f"Automated response for {comm_id} at {risk_level} risk level initiated.")

    async def make_decision(self, message: dict):
        """Callback to make decisions based on the final risk assessment."""
        event_type = message.get("event_type")
        comm_id = message.get("communication_id")

        # The multimodal_fusion module publishes "FINAL_RISK_ASSESSMENT_COMPLETED"
        if event_type != "FINAL_RISK_ASSESSMENT_COMPLETED" or not comm_id:
            logger.warning(f"DecisionMaker received unexpected event type or missing data: {message}. Skipping.")
            return

        overall_score = message.get("overall_risk_score", 0.0)
        risk_level = message.get("risk_level", "UNKNOWN")
        detected_threats = message.get("detected_threats", [])
        fusion_details = message.get("fusion_details", {}) # Get full fusion details
        governance = self._build_governance_controls(risk_level)

        logger.info(f"DecisionMaker processing final risk for {comm_id}: {risk_level} (Score: {overall_score:.4f})")

        comm_details = {}
        current_status = STATUS_ANALYZED # Default to analyzed unless alert is generated

        try:
            async for session in get_session():
                record: CommunicationRecord = await get_ingested_message(session, comm_id)
                if record:
                    comm_details = {
                        "sender_id": record.sender_id,
                        "recipient_id": record.recipient_id,
                        "comm_type": record.comm_type,
                        "timestamp": record.timestamp.isoformat() if record.timestamp else None,
                        "raw_data_path": record.raw_data_path,
                        "processed_data_path": record.processed_data_path,
                        "communication_id": record.communication_id,
                        "deepfake_score": record.deepfake_score, # Include final deepfake score
                        "deepfake_fusion_details": json.loads(record.deepfake_diagnostics) if record.deepfake_diagnostics else {},
                        "governance": governance,
                    }
                    
                    decision = "NO_ACTION"
                    # Update the record with final decision details
                    governed_fusion_details = dict(fusion_details or {})
                    governed_fusion_details["governance_controls"] = governance
                    governed_fusion_details["response_enforcement"] = {
                        "intended_actions": list(governance.get("allowed_automated_actions", [])),
                        "execution_status": "PENDING",
                    }
                    update_fields = {
                        "overall_risk_score": overall_score,
                        "risk_level": risk_level,
                        "detected_threats": json.dumps(detected_threats),
                        "fusion_details": json.dumps(governed_fusion_details), # Store comprehensive fusion details
                    }

                    if risk_level in ["CRITICAL", "HIGH", "MEDIUM"]:
                        current_status = STATUS_ALERTED
                        update_fields["status"] = STATUS_ALERTED
                        update_fields["is_deepfake"] = True if record.deepfake_score and record.deepfake_score >= 0.5 else False # Or based on explicit policy
                        decision = "GENERATE_ALERT"
                    else:
                        current_status = STATUS_ANALYZED
                        update_fields["status"] = STATUS_ANALYZED
                        update_fields["is_deepfake"] = False
                        if risk_level == "LOW":
                            decision = "MONITOR_COMMUNICATION"

                    update_fields["decision"] = decision
                    
                    await update_ingested_message(session, comm_id, update_fields)
                    logger.info(f"Communication {comm_id} DB record updated with final decision and status '{current_status}'.")

                else:
                    logger.warning(f"Communication record not found in DB for {comm_id} when making decision. Cannot update record.")

        except DatabaseError as e:
            logger.error(f"Database error when processing decision for {comm_id}: {e}", exc_info=True)
            # You might want to publish to an error topic here
            current_status = STATUS_ERROR
        except Exception as e:
            logger.critical(f"Unhandled error in DecisionMaker for {comm_id}: {e}", exc_info=True)
            current_status = STATUS_ERROR
        
        finally:
            # 1. Generate Alert
            if risk_level in ["CRITICAL", "HIGH", "MEDIUM"]:
                await self._send_alert(comm_id, risk_level, overall_score, detected_threats, comm_details, governance)
            else:
                logger.info(f"Communication {comm_id} is {risk_level}. No alert generated.")

            # 2. Trigger Automated Response (if applicable)
            if risk_level in ["CRITICAL", "HIGH"]:
                await self._trigger_automated_response(comm_id, risk_level, comm_details, governance)


    async def start(self):
        logger.info("DecisionMaker started.")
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
                logger.info("DecisionMaker consumer task cancelled.")
        logger.info("DecisionMaker stopped.")

if __name__ == "__main__":
    # To run this for testing:
    # 1. Start Kafka and PostgreSQL (docker-compose up -d)
    # 2. Ensure DB tables are created/updated via init_db.
    # 3. Ensure all previous modules (ingestion, preprocessor, authenticators, multimodal_fusion) are running
    #    and publishing to the correct topics.
    # 4. Then run this script:
    #    python -m src.module5_fusion_decision.decision_maker
    async def run_decision_maker():
        maker = DecisionMaker()
        try:
            await maker.start()
        except EventBusError as e:
            logger.critical(f"DecisionMaker could not start due to event bus error: {e}", exc_info=True)
            await maker.stop()
        except Exception as e:
            logger.error(f"DecisionMaker crashed unexpectedly: {e}", exc_info=True)
            await maker.stop()

    asyncio.run(run_decision_maker())
