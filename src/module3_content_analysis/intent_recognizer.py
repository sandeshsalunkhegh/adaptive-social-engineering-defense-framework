# src/module3_content_analysis/intent_recognizer.py
import os
import json
import asyncio
from transformers import AutoTokenizer, AutoModelForSequenceClassification, pipeline
from transformers.pipelines.base import PipelineException

from src.utils.logger import get_logger
from src.event_bus.consumer import KafkaConsumer
from src.event_bus.producer import event_producer
from src.database.connection_manager import get_session
from src.database.crud_operations import update_ingested_message
from src.utils.constants import TOPIC_PROCESSED_TEXT_COMMUNICATIONS, TOPIC_CONTENT_ANALYSIS_RESULTS, TOPIC_ANALYSIS_RESULTS
from src.utils.exceptions import ContentAnalysisError, DatabaseError, EventBusError, ModelLoadingError

logger = get_logger(__name__)

# Placeholder for a pre-trained model for intent recognition.
# For a production system, you'd likely fine-tune a BERT-like model
# (e.g., 'bert-base-uncased' or 'distilbert-base-uncased') on your specific organizational intents.
# Using a general-purpose text classification model or NER model for demonstration.
# "bert-base-uncased" is a good base for fine-tuning.
# "dslim/bert-base-NER" is a good pre-trained NER model.
DEFAULT_NER_MODEL = "dslim/bert-base-NER" # A common choice for general NER

class IntentRecognizer:
    def __init__(self, model_name: str = DEFAULT_NER_MODEL):
        try:
            # NER component for slot filling (extracting entities like persons, organizations, locations)
            self.ner_pipeline = pipeline("ner", model=model_name, tokenizer=model_name, grouped_entities=True)
            logger.info(f"IntentRecognizer initialized with NER model: {model_name}")

            # Placeholder for actual intent classification model
            # For this example, we'll simulate intent based on keywords and NER results
            # In a real system, you'd load your fine-tuned intent classifier here:
            # self.intent_classifier_pipeline = pipeline("text-classification", model="your_finetuned_intent_model_path")

        except Exception as e:
            logger.error(f"Failed to load Hugging Face model {model_name}: {e}", exc_info=True)
            raise ModelLoadingError(f"Failed to load Hugging Face model for IntentRecognizer: {model_name}", original_exception=e)

        self.consumer: KafkaConsumer = None
        self.consumer_task: asyncio.Task = None
        logger.info("IntentRecognizer setup complete.")

    def _get_text_content(self, comm_data: dict) -> str:
        """Extracts the primary text content from communication data."""
        # Preprocessor now explicitly adds 'text_content'
        return comm_data.get('text_content', '') or ""

    def _simulate_intent_classification(self, text_content: str, entities: list) -> (str, float):
        """
        Simulates intent classification based on keywords and extracted entities.
        In a real system, this would be a trained classification model.
        """
        text_lower = text_content.lower()
        intent = "legitimate_inquiry"
        confidence = 0.5 # Default confidence

        # Check for BEC keywords
        if "wire transfer" in text_lower or "bank details" in text_lower or "invoice payment" in text_lower and \
           ("urgent" in text_lower or "immediately" in text_lower or "due date" in text_lower):
            intent = "bec_wire_transfer"
            confidence = 0.9

        # Check for credential harvesting keywords
        elif "verify account" in text_lower or "login required" in text_lower or "password reset" in text_lower and \
             ("click here" in text_lower or "suspicious activity" in text_lower):
            intent = "phishing_credential_harvesting"
            confidence = 0.85

        # Check for malware delivery keywords/patterns
        # Simplified heuristic: attached document + action words, and no clear organizational context
        elif "attached document" in text_lower and ("review" in text_lower or "open" in text_lower or "download" in text_lower) and \
             not any(e['entity_type'] == 'ORG' and 'report' not in e['entity_text'].lower() for e in entities):
            intent = "malware_delivery"
            confidence = 0.75

        elif "urgent" in text_lower or "action required" in text_lower or "important" in text_lower:
            intent = "urgent_action_general"
            confidence = max(confidence, 0.6) # Boost if already some intent

        # Refine confidence based on entities (e.g., if a PERSON or ORG entity is detected in a suspicious request)
        if intent in ["bec_wire_transfer", "phishing_credential_harvesting"]:
            for entity in entities:
                if entity['entity_type'] in ['PER', 'ORG'] and entity['score'] > 0.9: # PER for person, ORG for organization
                    confidence = min(1.0, confidence + 0.1) # Boost confidence if key entities are present.

        return intent, confidence

    async def recognize_intent(self, message: dict):
        """Callback to recognize intent from incoming communications asynchronously."""
        event_type = message.get("event_type")
        comm_data = message.get("data") or message
        comm_id = message.get("communication_id") or comm_data.get("communication_id")

        if event_type != "TEXT_FOR_ANALYSIS" or not comm_data:
            logger.warning(f"[{comm_id}] IntentRecognizer received unexpected event type or missing data: {message}. Skipping.")
            return

        text_content = self._get_text_content(comm_data)

        if not text_content:
            logger.warning(f"[{comm_id}] No text content for intent recognition. Skipping.")
            await self._publish_results(comm_id, "unknown", 0.0, [], {"reason": "no_text_content"})
            return

        logger.info(f"[{comm_id}] IntentRecognizer processing text.")

        try:
            # 1. Named Entity Recognition (NER)
            entities = self.ner_pipeline(text_content)
            # Filter and simplify entities for storage
            processed_entities = []
            for ent in entities:
                processed_entities.append({
                    "entity_text": ent['word'],
                    "entity_type": ent['entity_group'], # e.g., 'PER', 'ORG', 'LOC', 'MISC'
                    "score": float(ent['score']) # Ensure it's a native float for JSON
                })
            logger.debug(f"[{comm_id}] Extracted entities: {processed_entities}")

            # 2. Intent Classification (Simulated for now)
            recognized_intent, intent_confidence = self._simulate_intent_classification(text_content, processed_entities)
            logger.debug(f"[{comm_id}] Simulated intent: {recognized_intent} (Confidence: {intent_confidence:.2f})")

            await self._publish_results(
                comm_id,
                recognized_intent,
                intent_confidence,
                processed_entities,
                {"raw_text_excerpt": text_content[:200] + "..." if len(text_content) > 200 else text_content}
            )

        except ModelLoadingError as e:
            logger.error(f"[{comm_id}] Intent recognition skipped due to missing/corrupted model: {e}")
            await self._publish_results(comm_id, "error", 0.0, [], {"error": str(e), "reason": "model_loading_error"})
        except PipelineException as e:
            logger.error(f"[{comm_id}] Hugging Face pipeline error during intent recognition: {e}", exc_info=True)
            raise ContentAnalysisError(f"Hugging Face pipeline error for {comm_id}", original_exception=e)
        except Exception as e:
            logger.error(f"[{comm_id}] An unexpected error occurred during intent recognition: {e}", exc_info=True)
            raise ContentAnalysisError(f"Unexpected error during intent recognition for {comm_id}", original_exception=e)

    async def _publish_results(self, comm_id: str, intent: str, confidence: float, entities: list, details: dict):
        """Helper to update DB and publish results to event bus asynchronously."""
        try:
            async for session in get_session():
                await update_ingested_message(session, comm_id, {
                    "recognized_intent": intent,
                    "intent_confidence": confidence,
                    "extracted_entities": json.dumps(entities), # Store as JSON string
                    "intent_recognition_details": json.dumps(details) # Store additional details
                })
            logger.info(f"[{comm_id}] DB Updated - Intent: {intent} (Conf: {confidence:.2f}), Entities: {len(entities)}")

            await event_producer.publish(TOPIC_CONTENT_ANALYSIS_RESULTS, {
                "event_type": "INTENT_RECOGNITION_RESULT",
                "communication_id": comm_id,
                "data": {
                    "communication_id": comm_id,
                    "recognized_intent": intent,
                    "intent_confidence": confidence,
                    "extracted_entities_count": len(entities),
                },
                # Compatibility top-level fields retained for older consumers.
                "recognized_intent": intent,
                "intent_confidence": confidence,
                "extracted_entities_count": len(entities) # Just count for event, details in DB
            }, key=comm_id)
            logger.debug(f"[{comm_id}] Published intent recognition results to '{TOPIC_CONTENT_ANALYSIS_RESULTS}'.")

        except DatabaseError as e:
            logger.error(f"[{comm_id}] Failed to update database with intent recognition results: {e}", exc_info=True)
        except EventBusError as e:
            logger.error(f"[{comm_id}] Failed to publish intent recognition results to event bus: {e}", exc_info=True)
        except Exception as e:
            logger.error(f"[{comm_id}] An unexpected error occurred in _publish_results for intent: {e}", exc_info=True)

    async def start(self):
        """Starts the intent recognizer, connecting to the event bus and consuming messages."""
        logger.info("IntentRecognizer starting...")
        self.consumer = KafkaConsumer()
        self.consumer_task = asyncio.create_task(
            self.consumer.consume(
                [TOPIC_PROCESSED_TEXT_COMMUNICATIONS, TOPIC_ANALYSIS_RESULTS],
                "intent_recognition_group",
                self.recognize_intent
            )
        )
        logger.info(
            "IntentRecognizer started, listening on topics "
            f"'{TOPIC_PROCESSED_TEXT_COMMUNICATIONS}' and '{TOPIC_ANALYSIS_RESULTS}'."
        )

    async def stop(self):
        """Stops the intent recognizer gracefully."""
        logger.info("IntentRecognizer stopping...")
        if self.consumer_task:
            self.consumer_task.cancel()
            try:
                await self.consumer_task
            except asyncio.CancelledError:
                logger.info("IntentRecognizer consumer task cancelled.")
            except Exception as e:
                logger.error(f"Error while stopping intent recognizer task: {e}", exc_info=True)

        if self.consumer:
            await self.consumer.disconnect()
        logger.info("IntentRecognizer stopped.")

if __name__ == "__main__":
    async def main():
        recognizer = IntentRecognizer()
        try:
            await event_producer.connect() # Connect producer for standalone testing
            await recognizer.start()
            logger.info("IntentRecognizer running. Press Ctrl+C to stop.")
            while True:
                await asyncio.sleep(1) # Keep event loop alive
        except KeyboardInterrupt:
            logger.info("Ctrl+C detected. Initiating graceful shutdown.")
        except Exception as e:
            logger.error(f"IntentRecognizer crashed: {e}", exc_info=True)
        finally:
            await recognizer.stop()
            await event_producer.disconnect() # Disconnect producer

    asyncio.run(main())
