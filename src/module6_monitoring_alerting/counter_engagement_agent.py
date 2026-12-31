# src/module6_monitoring_alerting/counter_engagement_agent.py
import json
import time
import random
import asyncio
import os

from src.utils.logger import get_logger
from src.event_bus.consumer import KafkaConsumer
from src.event_bus.producer import kafka_producer
from src.database.connection_manager import get_session
from src.database.crud_operations import get_ingested_message, update_ingested_message
from src.database.models import CommunicationRecord
from src.utils.constants import TOPIC_ALERTS, TOPIC_RESPONSE_ACTIONS, STATUS_COUNTER_ENGAGED, STATUS_ERROR
from src.utils.exceptions import EventBusError, DatabaseError

# For LLM generation for counter-engagement text
# Consider a library like 'ollama' or 'langchain' for local LLMs, or 'openai' for cloud APIs
# For operationalization, we'll use a placeholder for a non-blocking LLM call.
# from transformers import pipeline # Example: using a text generation pipeline (blocking)

logger = get_logger(__name__)

class CounterEngagementAgent:
    def __init__(self):
        # CounterEngagementAgent listens to TOPIC_ALERTS for relevant incidents
        self.consumer = KafkaConsumer(
            topic=TOPIC_ALERTS,
            group_id="counter_engagement_agent_group",
            callback_func=self.handle_counter_engagement_trigger
        )
        self.consumer_task: asyncio.Task = None
        logger.info(f"CounterEngagementAgent initialized, listening for {TOPIC_ALERTS}.")

        # --- LLM for generating counter-engagement text ---
        # This LLM should be specifically fine-tuned for this purpose,
        # to generate safe, non-revealing, intelligence-gathering responses.
        # Placeholder: In a real system, you'd initialize an async LLM client here.
        # Example: self.llm_client = AsyncOpenAI(...) or AsyncOllama(...)
        self.llm_client = None # For now, we'll use static templates or simple logic

    async def _generate_counter_response(self, original_comm_details: dict, detected_threats: list) -> str:
        """
        Generates a safe, intelligence-gathering counter-engagement response.
        This is a highly critical function and must be designed with extreme care.
        Uses static templates for now, would integrate with an LLM.
        """
        prompt_templates = [
            "I'm experiencing a technical issue with the attachment. Could you please send it in a standard PDF format, or perhaps share it via our secure document portal?",
            "Thank you for your urgent message. I'm currently away from my desk. I will attend to this as soon as possible, likely within the next 24 hours.",
            "To ensure the security of this transaction, could you please confirm the details using our established secure verification process? I'm unable to proceed without it.",
            "I'm having trouble verifying the sender's identity for this request. Could you please provide an alternative contact method or a reference number?"
        ]

        response_template = random.choice(prompt_templates)

        if self.llm_client:
            try:
                # This is a very basic example. Real usage would involve careful prompt engineering
                # and non-blocking LLM calls (e.g., await self.llm_client.generate_text(...)).
                # For now, we'll stick to the template as actual async LLM integration is complex.
                logger.debug("LLM client available, but using static template for operationalization.")
                return response_template
            except Exception as e:
                logger.error(f"Error generating LLM counter-response: {e}. Falling back to template.", exc_info=True)
                return response_template
        else:
            return response_template

    async def _send_counter_response(self, comm_id: str, original_recipient_id: str, original_sender_id: str, response_text: str, comm_type: str):
        """Simulates sending the counter-engagement response and publishes the action."""
        logger.critical(f"ACTION: Sending Counter-Engagement for {comm_id} ({comm_type})\n"
                        f"  From (simulated): {original_recipient_id}\n"
                        f"  To: {original_sender_id}\n"
                        f"  Response: '{response_text}'")
        
        # In a real system, this would involve:
        # - Using the appropriate communication API (email, chat, voice)
        # - Ensuring the response comes from a controlled, sandboxed identity
        # - Logging the full interaction for intelligence gathering
        
        try:
            async for session in get_session():
                await update_ingested_message(session, comm_id, {"status": STATUS_COUNTER_ENGAGED, "counter_response": response_text})
            logger.info(f"Counter-engagement for {comm_id} marked as {STATUS_COUNTER_ENGAGED} in DB.")
            await kafka_producer.publish(TOPIC_RESPONSE_ACTIONS, {
                "event_type": "COUNTER_ENGAGEMENT_SENT",
                "communication_id": comm_id,
                "action_type": "COUNTER_ENGAGE",
                "details": {
                    "original_sender": original_sender_id,
                    "original_recipient": original_recipient_id,
                    "comm_type": comm_type,
                    "response_text": response_text
                }
            }, key=comm_id)
        except (DatabaseError, EventBusError) as e:
            logger.error(f"Error sending counter-engagement for {comm_id}: {e}", exc_info=True)
            async for session in get_session():
                await update_ingested_message(session, comm_id, {"status": STATUS_ERROR, "last_error": str(e)})


    async def handle_counter_engagement_trigger(self, message: dict):
        """
        Asynchronous callback to handle incoming final decision results and trigger counter-engagement.
        """
        event_type = message.get("event_type")
        comm_id = message.get("communication_id")

        if event_type != "SECURITY_ALERT" or not comm_id: # Expecting SECURITY_ALERT from DecisionMaker
            logger.warning(f"CounterEngagementAgent received unexpected event type or missing data: {message}. Skipping.")
            return

        risk_level = message.get("risk_level", "UNKNOWN")
        detected_threats = message.get("detected_threats", [])
        if "governance" not in message:
            policy_allows_counter = risk_level in ["CRITICAL", "HIGH"]
        else:
            governance = message.get("governance")
            allowed_actions = governance.get("allowed_automated_actions") if isinstance(governance, dict) else None
            policy_allows_counter = isinstance(allowed_actions, list) and "counter_engage" in allowed_actions

        # Only counter-engage for HIGH or CRITICAL threats, and if explicitly allowed/configured
        if policy_allows_counter and os.getenv("ENABLE_COUNTER_ENGAGEMENT", "False").lower() == "true":
            logger.info(f"CounterEngagementAgent considering action for {comm_id} (Risk: {risk_level})")
            
            comm_details = message.get("details", {}) # Get full details from the alert message
            
            # Fetch comm_type, sender_id, recipient_id from DB if not present in details message
            sender_id = comm_details.get("sender_id")
            recipient_id = comm_details.get("recipient_id")
            comm_type = comm_details.get("comm_type")
            
            if not (sender_id and recipient_id and comm_type):
                try:
                    async for session in get_session():
                        record = await get_ingested_message(session, comm_id)
                        if record:
                            sender_id = record.sender_id
                            recipient_id = record.recipient_id
                            comm_type = record.comm_type
                            comm_details["subject"] = record.subject
                            comm_details["content_summary"] = record.content_summary
                        else:
                            logger.warning(f"Communication record not found in DB for {comm_id} for counter-engagement. Cannot proceed.")
                            return
                except DatabaseError as e:
                    logger.error(f"Database error fetching record for {comm_id} for counter-engagement: {e}", exc_info=True)
                    return
            
            # Generate and send the counter-response
            counter_response_text = await self._generate_counter_response(comm_details, detected_threats)
            await self._send_counter_response(
                comm_id,
                recipient_id, # The "target" from original comm becomes the sender of counter-response
                sender_id,    # The "attacker" from original comm becomes the recipient
                counter_response_text,
                comm_type
            )
        else:
            logger.info(f"Communication {comm_id} did not meet governance policy for counter-engagement.")

    async def start(self):
        logger.info("CounterEngagementAgent started.")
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
                logger.info("CounterEngagementAgent consumer task cancelled.")
        logger.info("CounterEngagementAgent stopped.")

if __name__ == "__main__":
    # To run this for testing:
    # 1. Start Kafka and PostgreSQL (docker-compose up -d)
    # 2. Ensure Module 5's decision_maker.py is running and publishing to TOPIC_ALERTS.
    # 3. Set ENABLE_COUNTER_ENGAGEMENT=True in your .env to activate.
    # 4. Ingest a communication that you expect to be HIGH or CRITICAL risk.
    # 5. Run this script:
    #    python -m src.module6_monitoring_alerting.counter_engagement_agent
    async def run_agent():
        agent = CounterEngagementAgent()
        try:
            await agent.start()
        except EventBusError as e:
            logger.critical(f"CounterEngagementAgent could not start due to event bus error: {e}", exc_info=True)
            await agent.stop()
        except Exception as e:
            logger.error(f"CounterEngagementAgent crashed unexpectedly: {e}", exc_info=True)
            await agent.stop()

    asyncio.run(run_agent())
