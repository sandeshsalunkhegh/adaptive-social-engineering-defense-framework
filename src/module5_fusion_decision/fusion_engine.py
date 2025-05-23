# src/module5_fusion_decision/fusion_engine.py
import json
import time
import asyncio
from collections import defaultdict

from src.utils.logger import get_logger
from src.event_bus.consumer import KafkaConsumer
from src.event_bus.producer import kafka_producer
from src.database.connection_manager import get_session
from src.database.crud_operations import get_ingested_message, update_ingested_message
from src.database.models import CommunicationRecord # For type hinting
from src.utils.constants import (
    TOPIC_RAW_COMMUNICATIONS, TOPIC_PROCESSED_MEDIA_COMMUNICATIONS, # Not consumed directly, but good to know
    TOPIC_DEEPFAKE_AUTH_RESULTS, TOPIC_FUSED_DEEPFAKE_RESULTS, # Important for Module 4 integration
    TOPIC_ANALYSIS_RESULTS, # For general analysis results like context/content
    STATUS_ANALYZING, STATUS_ANALYZED, STATUS_ERROR,
    COMM_TYPE_VIDEO, COMM_TYPE_VOICE, COMM_TYPE_IMAGE, COMM_TYPE_EMAIL, COMM_TYPE_CHAT, COMM_TYPE_DOCUMENT
)
from src.utils.exceptions import DatabaseError, EventBusError, MediaProcessingError

# Import the new components for cleaner separation
from src.module5_fusion_decision.score_aggregator import ScoreAggregator
from src.module5_fusion_decision.threat_classifier import ThreatClassifier
from src.module5_fusion_decision.explainability_generator import ExplainabilityGenerator # If you want to generate explanation here

logger = get_logger(__name__)

class FusionEngine:
    def __init__(self):
        # Topics to listen to for analysis results
        self.topics_to_listen = [
            TOPIC_ANALYSIS_RESULTS,       # For context/content/intent from Modules 2 & 3
            TOPIC_DEEPFAKE_AUTH_RESULTS   # For individual deepfake authenticator results (if fusion engine needs intermediate)
                                          # NOTE: As per Module 4 plan, multimodal_fusion now publishes to TOPIC_FUSED_DEEPFAKE_RESULTS
                                          # so we might only need to listen to TOPIC_FUSED_DEEPFAKE_RESULTS directly
                                          # if Module 4's multimodal_fusion is the sole source of deepfake data.
                                          # If other modules also publish to TOPIC_DEEPFAKE_AUTH_RESULTS for individual scores,
                                          # we might need to handle those. For now, assuming deepfake_auth_results are
                                          # aggregated by multimodal_fusion *before* reaching this engine.
                                          # So, we expect fused deepfake results.
            # TOPIC_FUSED_DEEPFAKE_RESULTS # We receive the *final* fused deepfake score from Module 4's multimodal_fusion.
                                         # The FusionEngine then combines this with other analysis scores.
        ]
        
        # A more refined approach: Listen to specific result types from TOPIC_ANALYSIS_RESULTS
        # and the final fused deepfake results.
        self.expected_event_types = {
            "CONTEXT_ANOMALY_RESULT": False,
            "CONTENT_ANALYSIS_RESULT": False,
            "INTENT_RECOGNITION_RESULT": False,
            "FINAL_DEEPFAKE_FUSION_RESULT": False # This comes from Module 4's multimodal_fusion
        }

        # Dictionary to hold partial results for each communication_id
        # Structure: {comm_id: {"timestamp": <time_received>, "results": {<event_type>: <message_data>}}}
        self.pending_communications = defaultdict(lambda: {"timestamp": time.time(), "results": {}, "record_comm_type": None})
        self.processing_timeout_seconds = 180 # Max time to wait for all results for a single communication (increased)

        # Consumers for each relevant topic (or single consumer if using multiple event_types)
        # For simplicity, we'll use a single consumer listening to TOPIC_ANALYSIS_RESULTS and TOPIC_FUSED_DEEPFAKE_RESULTS
        self.consumer_tasks = []
        self.consumer_main = KafkaConsumer(
            topic=TOPIC_ANALYSIS_RESULTS, # Covers context, content, intent
            group_id="fusion_engine_analysis_group",
            callback_func=self._process_incoming_result
        )
        self.consumer_deepfake = KafkaConsumer(
            topic=TOPIC_FUSED_DEEPFAKE_RESULTS, # Dedicated consumer for deepfake fusion results
            group_id="fusion_engine_deepfake_group",
            callback_func=self._process_incoming_result
        )
        
        self.score_aggregator = ScoreAggregator()
        self.threat_classifier = ThreatClassifier()
        self.explainability_generator = ExplainabilityGenerator()

        logger.info(f"FusionEngine initialized. Listening to: {TOPIC_ANALYSIS_RESULTS} and {TOPIC_FUSED_DEEPFAKE_RESULTS}")

    async def _process_incoming_result(self, message: dict):
        """Asynchronous callback for each incoming analysis result."""
        event_type = message.get("event_type")
        comm_id = message.get("communication_id")

        if not comm_id:
            logger.warning(f"Received message without communication_id, skipping: {message}")
            return

        logger.info(f"FusionEngine received '{event_type}' result for ID: {comm_id}")

        # Store the result
        self.pending_communications[comm_id]["results"][event_type] = message
        self.pending_communications[comm_id]["timestamp"] = time.time() # Update last activity time
        
        # Optionally, fetch comm_type from DB once
        if not self.pending_communications[comm_id]["record_comm_type"]:
            try:
                async for session in get_session():
                    record: CommunicationRecord = await get_ingested_message(session, comm_id)
                    if record:
                        self.pending_communications[comm_id]["record_comm_type"] = record.comm_type
                    else:
                        logger.error(f"Communication record not found for ID: {comm_id}. Cannot determine comm_type.")
            except DatabaseError:
                logger.error(f"Database error fetching record for {comm_id}. Cannot determine comm_type.", exc_info=True)


        # Trigger check for fusion
        asyncio.create_task(self._check_and_fuse(comm_id))

    async def _check_and_fuse(self, comm_id: str):
        """
        Asynchronously checks if all necessary results for a communication are present or if a timeout occurred,
        then triggers the fusion process.
        """
        await asyncio.sleep(0.1) # Small delay to allow other messages for same comm_id to arrive

        comm_data = self.pending_communications.get(comm_id)
        if not comm_data:
            return # Already processed or timed out and removed

        current_results = comm_data["results"]
        record_comm_type = comm_data["record_comm_type"]

        if not record_comm_type: # Wait until we have comm_type from DB
            logger.debug(f"Waiting for comm_type for {comm_id} before checking fusion.")
            return

        # Determine which events are expected based on communication type
        expected_events_for_comm = [
            "CONTEXT_ANOMALY_RESULT",
            "CONTENT_ANALYSIS_RESULT",
            "INTENT_RECOGNITION_RESULT"
        ]
        if record_comm_type in [COMM_TYPE_IMAGE, COMM_TYPE_VOICE, COMM_TYPE_VIDEO]:
            expected_events_for_comm.append("FINAL_DEEPFAKE_FUSION_RESULT")

        all_expected_present = all(event_name in current_results for event_name in expected_events_for_comm)

        # Check for timeout
        elapsed_time = time.time() - comm_data["timestamp"]
        timeout_reached = elapsed_time > self.processing_timeout_seconds

        if all_expected_present or timeout_reached:
            if all_expected_present:
                logger.info(f"Fusion ready for {comm_id}: All expected results present.")
            elif timeout_reached:
                logger.warning(f"Fusion for {comm_id}: Timeout reached ({elapsed_time:.2f}s). Fusing with available data. Missing: {set(expected_events_for_comm) - set(current_results.keys())}")
            
            try:
                await self._perform_fusion(comm_id, current_results, expected_events_for_comm)
            except Exception as e:
                logger.error(f"Error performing fusion for {comm_id}: {e}", exc_info=True)
                # Attempt to update DB with error status
                try:
                    async for session in get_session():
                        await update_ingested_message(session, comm_id, {
                            "status": STATUS_ERROR,
                            "fusion_details": json.dumps({"error": str(e), "stage": "fusion_engine"})
                        })
                except Exception as db_e:
                    logger.critical(f"Failed to update DB with ERROR status for {comm_id} after fusion failure: {db_e}", exc_info=True)
            finally:
                # Clean up processed communication from pending list
                if comm_id in self.pending_communications:
                    del self.pending_communications[comm_id]
        else:
            logger.debug(f"Still waiting for results for {comm_id}. Missing: {set(expected_events_for_comm) - set(current_results.keys())}")


    async def _perform_fusion(self, comm_id: str, results: dict, expected_events: list):
        """Asynchronously aggregates scores and applies fusion logic."""
        logger.info(f"Fusing results for communication ID: {comm_id}")

        overall_risk_score = 0.0
        detected_threats = []
        fusion_details = {}

        # 1. Collect and normalize scores
        # Default to 0.0 if a result isn't present due to timeout
        context_score = results.get("CONTEXT_ANOMALY_RESULT", {}).get("data", {}).get("contextual_anomaly_score", 0.0)
        content_score = results.get("CONTENT_ANALYSIS_RESULT", {}).get("data", {}).get("content_analysis_score", 0.0)
        intent_confidence = results.get("INTENT_RECOGNITION_RESULT", {}).get("data", {}).get("intent_confidence", 0.0)
        deepfake_score = results.get("FINAL_DEEPFAKE_FUSION_RESULT", {}).get("data", {}).get("overall_deepfake_score", 0.0)

        # Get recognized intent to adjust its risk contribution
        recognized_intent = results.get("INTENT_RECOGNITION_RESULT", {}).get("data", {}).get("recognized_intent", "unknown")

        # Normalize scores to 0-1 (if not already) - here they are assumed to be 0-1
        # If a module's score range is 0-100, divide by 100 here before aggregation.

        # 2. Aggregate detected anomalies/artifacts
        detected_threats.extend(results.get("CONTEXT_ANOMALY_RESULT", {}).get("data", {}).get("detected_anomalies", []))
        detected_threats.extend(results.get("CONTENT_ANALYSIS_RESULT", {}).get("data", {}).get("detected_content_anomalies", []))
        
        # If intent is clearly malicious, add it as a threat indicator
        malicious_intents = ["phishing", "bec", "malware", "urgent_action_scam"] # Define your malicious intents
        if recognized_intent and recognized_intent in malicious_intents:
            detected_threats.append(f"malicious_intent_{recognized_intent}")

        # Deepfake related artifacts
        if "FINAL_DEEPFAKE_FUSION_RESULT" in results:
            df_data = results["FINAL_DEEPFAKE_FUSION_RESULT"]["data"]
            detected_threats.extend(df_data.get("fused_artifacts", []))
            detected_threats.extend(df_data.get("cross_modal_inconsistencies", []))
            # Also include individual deepfake module artifacts if they exist and are relevant
            if df_data.get("image_deepfake_artifacts"): detected_threats.append(f"image_artifacts:{df_data['image_deepfake_artifacts']}")
            if df_data.get("voice_deepfake_artifacts"): detected_threats.append(f"voice_artifacts:{df_data['voice_deepfake_artifacts']}")
            if df_data.get("video_deepfake_artifacts"): detected_threats.append(f"video_artifacts:{df_data['video_deepfake_artifacts']}")


        # 3. Apply Fusion Logic using ScoreAggregator
        # Weights should be determined by expert knowledge or trained on historical data.
        # These weights are for how much each component contributes to the overall risk score.
        weights_for_aggregation = {
            "context_score": 0.2,
            "content_score": 0.3,
            "effective_intent_score": 0.3, # This weight would be for the *maliciousness* of the intent
            "deepfake_score": 0.5 # Higher weight for deepfake as it's a direct manipulation
        }
        
        # Adjust intent's contribution: if intent is clearly malicious, it contributes more.
        # If intent is legitimate, it lowers the score or adds nothing.
        effective_intent_score = 0.0
        if recognized_intent and recognized_intent in malicious_intents:
            effective_intent_score = intent_confidence # If malicious, use its confidence as a positive contribution
        elif recognized_intent == "legitimate_inquiry":
            effective_intent_score = 0.0 # Legitimate inquiry doesn't add to risk

        scores_to_aggregate = {
            "context_score": context_score,
            "content_score": content_score,
            "effective_intent_score": effective_intent_score,
            "deepfake_score": deepfake_score
        }

        overall_risk_score = self.score_aggregator.aggregate_scores(scores_to_aggregate, weights_for_aggregation)

        # Cap the score at 1.0
        overall_risk_score = min(1.0, overall_risk_score)

        # 4. Determine Risk Level using ThreatClassifier
        risk_level = self.threat_classifier.classify_risk_level(overall_risk_score)

        # 5. Populate fusion_details for DB and explanation
        fusion_details = {
            "context_score": context_score,
            "content_score": content_score,
            "intent_confidence": intent_confidence, # raw intent confidence
            "recognized_intent": recognized_intent, # raw recognized intent
            "effective_intent_score": effective_intent_score, # intent's contribution to risk
            "deepfake_score": deepfake_score,
            "weighted_scores_contribution": {
                "context": context_score * weights_for_aggregation["context"],
                "content": content_score * weights_for_aggregation["content"],
                "intent": effective_intent_score * weights_for_aggregation["effective_intent_score"],
                "deepfake": deepfake_score * weights_for_aggregation["deepfake"],
            },
            "raw_module_results": {k: v.get("data") for k, v in results.items()} # Store raw results for debugging
        }

        # 6. Store Results in DB
        try:
            async for session in get_session():
                record: CommunicationRecord = await get_ingested_message(session, comm_id)
                if record:
                    # Update these fields from the fusion
                    update_fields = {
                        "overall_risk_score": overall_risk_score,
                        "risk_level": risk_level,
                        "detected_threats": json.dumps(list(set(detected_threats))), # Remove duplicates
                        "fusion_details": json.dumps(fusion_details), # Store comprehensive fusion details
                        "status": STATUS_ANALYZED, # Mark as analyzed after fusion
                        "is_deepfake": True if deepfake_score and deepfake_score >= 0.5 else False # Simple rule
                    }
                    await update_ingested_message(session, comm_id, update_fields)
                    logger.info(f"Communication {comm_id} - FINAL RISK: {risk_level} (Score: {overall_risk_score:.4f}). DB updated.")
                else:
                    logger.error(f"Communication record {comm_id} not found in DB for fusion update. Skipping DB update.")
        except DatabaseError as e:
            logger.error(f"Database error during fusion for {comm_id}: {e}", exc_info=True)
            # You might want to publish to an error topic here
        except Exception as e:
            logger.critical(f"Unhandled error updating DB after fusion for {comm_id}: {e}", exc_info=True)

        # 7. Generate Explanation (Optional, can be done in DecisionMaker or a separate service)
        explanation = self.explainability_generator.generate_explanation(
            overall_risk_score, risk_level, list(set(detected_threats)), fusion_details
        )
        logger.info(f"Explanation for {comm_id}:\n{explanation}")


        # 8. Publish Final Decision Event
        try:
            await kafka_producer.publish(TOPIC_FUSED_DEEPFAKE_RESULTS, { # Renamed from "final_decision_results" to keep it consistent
                "event_type": "FINAL_RISK_ASSESSMENT_COMPLETED", # Event type for DecisionMaker
                "communication_id": comm_id,
                "overall_risk_score": overall_risk_score,
                "risk_level": risk_level,
                "detected_threats": list(set(detected_threats)),
                "fusion_details": fusion_details, # Pass full details for DecisionMaker and Explainability
                "explanation": explanation # Optionally pass explanation directly
            }, key=comm_id)
            logger.info(f"Published FINAL_RISK_ASSESSMENT_COMPLETED event for {comm_id} to {TOPIC_FUSED_DEEPFAKE_RESULTS}.")
        except EventBusError as e:
            logger.error(f"Failed to publish final decision for {comm_id}: {e}", exc_info=True)


    async def _timeout_monitor(self):
        """Monitors pending communications for timeouts."""
        while True:
            await asyncio.sleep(self.processing_timeout_seconds / 5) # Check every 20% of the timeout period
            current_time = time.time()
            comm_ids_to_check = list(self.pending_communications.keys()) # Copy keys to avoid modification during iteration

            for comm_id in comm_ids_to_check:
                comm_data = self.pending_communications.get(comm_id)
                if comm_data: # Ensure it still exists
                    elapsed_time = current_time - comm_data["timestamp"]
                    if elapsed_time > self.processing_timeout_seconds:
                        logger.warning(f"Timeout for communication ID: {comm_id}. Forcing fusion with available data.")
                        asyncio.create_task(self._check_and_fuse(comm_id)) # This will trigger fusion

    async def start(self):
        logger.info("FusionEngine started, listening for analysis results...")
        self.consumer_tasks.append(asyncio.create_task(self.consumer_main.start_consuming()))
        self.consumer_tasks.append(asyncio.create_task(self.consumer_deepfake.start_consuming()))
        self.consumer_tasks.append(asyncio.create_task(self._timeout_monitor()))
        
        await asyncio.gather(*self.consumer_tasks) # Keep main task alive

    async def stop(self):
        for task in self.consumer_tasks:
            task.cancel()
        
        for consumer in [self.consumer_main, self.consumer_deepfake]:
            if consumer:
                await consumer.close()
        
        try:
            await asyncio.gather(*self.consumer_tasks, return_exceptions=True)
        except asyncio.CancelledError:
            logger.info("FusionEngine tasks cancelled.")
        logger.info("FusionEngine stopped.")


if __name__ == "__main__":
    # To run this for testing:
    # 1. Start Kafka and PostgreSQL (docker-compose up -d)
    # 2. Ensure DB tables are created/updated via init_db.
    # 3. Ensure all previous modules (Preprocessor, Context Anomaly, LLM Analyzer, Intent Recognizer, 
    #    Image/Voice/Video Authenticators, and Multimodal Fusion) are running and publishing to the correct topics.
    #    This engine will then start receiving results from TOPIC_ANALYSIS_RESULTS and TOPIC_FUSED_DEEPFAKE_RESULTS.
    # 4. Then run this script:
    #    python -m src.module5_fusion_decision.fusion_engine
    async def run_fusion_engine():
        engine = FusionEngine()
        try:
            await engine.start()
        except EventBusError as e:
            logger.critical(f"FusionEngine could not start due to event bus error: {e}", exc_info=True)
            await engine.stop()
        except Exception as e:
            logger.error(f"FusionEngine crashed unexpectedly: {e}", exc_info=True)
            await engine.stop()

    asyncio.run(run_fusion_engine())
