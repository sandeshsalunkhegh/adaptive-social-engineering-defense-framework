# src/module3_content_analysis/llm_analyzer.py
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

class LLMAnalyzer:
    def __init__(self, model_name: str = "distilbert-base-uncased-finetuned-sst2-english"):
        # For initial setup, we'll use a sentiment analysis model as a placeholder
        # for a more complex LLM text analysis. A real LLM analyzer might use:
        # 1. A dedicated AI-text detection model (e.g., GLTR, or fine-tuned classifier)
        # 2. Perplexity/burstiness calculation using a large LM
        # 3. Prompt-based analysis using a general-purpose LLM (e.g., Llama, Mistral)
        try:
            self.tokenizer = AutoTokenizer.from_pretrained(model_name)
            self.model = AutoModelForSequenceClassification.from_pretrained(model_name)
            self.sentiment_pipeline = pipeline("sentiment-analysis", model=model_name, tokenizer=model_name)
            logger.info(f"LLMAnalyzer initialized with placeholder model: {model_name}")
        except Exception as e:
            logger.error(f"Failed to load Hugging Face model {model_name} for LLMAnalyzer: {e}", exc_info=True)
            raise ModelLoadingError(f"Failed to load Hugging Face model for LLMAnalyzer: {model_name}", original_exception=e)

        self.consumer: KafkaConsumer = None
        self.consumer_task: asyncio.Task = None
        logger.info("LLMAnalyzer setup complete.")

    def _get_text_content(self, comm_data: dict) -> str:
        """Extracts the primary text content from communication data."""
        return comm_data.get('text_content', '') or ""

    async def analyze_content(self, message: dict):
        """Callback to analyze text content of incoming communications asynchronously."""
        event_type = message.get("event_type")
        comm_data = message.get("data") or message
        comm_id = message.get("communication_id") or comm_data.get("communication_id")

        if event_type != "TEXT_FOR_ANALYSIS" or not comm_data:
            logger.warning(f"[{comm_id}] LLMAnalyzer received unexpected event type or missing data: {message}. Skipping.")
            return

        text_content = self._get_text_content(comm_data)

        if not text_content:
            logger.warning(f"[{comm_id}] No text content to analyze for LLMAnalyzer. Skipping.")
            await self._publish_results(comm_id, 0.0, "no_content", {"reason": "no_text_content"}, "No content analyzed.")
            return

        logger.info(f"[{comm_id}] LLMAnalyzer processing text.")

        try:
            # --- Placeholder for Sophistication/AI-detection logic ---
            # For now, we'll use sentiment analysis as a basic example of LLM usage.
            # In a real scenario, this would involve a model specifically trained
            # to detect AI-generated text or assess its sophistication/threat level.

            sentiment_result = self.sentiment_pipeline(text_content)[0]
            # Convert sentiment score to a 'sophistication' or 'suspiciousness' score
            # Example heuristic: very neutral or overly positive/negative with certain keywords might be suspicious
            llm_analysis_score = 0.0
            llm_analysis_anomalies = []
            llm_analysis_summary = f"Sentiment: {sentiment_result['label']} (Score: {sentiment_result['score']:.4f})."

            if sentiment_result['label'] == 'NEGATIVE' and sentiment_result['score'] > 0.8:
                llm_analysis_score += 0.4 # Strong negative sentiment can be suspicious
                llm_analysis_anomalies.append("strong_negative_sentiment")
                llm_analysis_summary += " Detected strong negative sentiment."
            elif sentiment_result['label'] == 'POSITIVE' and sentiment_result['score'] > 0.95:
                # Unnaturally positive/neutral text can sometimes indicate AI generation or manipulation
                llm_analysis_score += 0.1
                llm_analysis_anomalies.append("unnaturally_positive_sentiment")
                llm_analysis_summary += " Detected unnaturally positive sentiment."

            # Simple keyword check for potential urgency/phishing indicators
            text_lower = text_content.lower()
            if any(keyword in text_lower for keyword in ["urgent", "immediately", "action required", "transfer funds", "account suspended"]):
                llm_analysis_score += 0.3
                llm_analysis_anomalies.append("urgent_keywords_in_content")
                llm_analysis_summary += " Contains urgent or suspicious keywords."

            # This score and anomaly list would be much richer with a true LLM-based analysis
            llm_analysis_score = min(1.0, llm_analysis_score) # Cap at 1.0

            await self._publish_results(comm_id, llm_analysis_score, llm_analysis_anomalies, sentiment_result, llm_analysis_summary)

        except ModelLoadingError as e:
            logger.error(f"[{comm_id}] LLM analysis skipped due to missing/corrupted model: {e}")
            await self._publish_results(comm_id, 0.0, ["llm_analysis_skipped_model_error"], {"error": str(e)}, "Analysis skipped due to model error.")
        except PipelineException as e:
            logger.error(f"[{comm_id}] Hugging Face pipeline error during LLM analysis: {e}", exc_info=True)
            raise ContentAnalysisError(f"Hugging Face pipeline error for {comm_id}", original_exception=e)
        except Exception as e:
            logger.error(f"[{comm_id}] An unexpected error occurred during LLM analysis: {e}", exc_info=True)
            raise ContentAnalysisError(f"Unexpected error during LLM analysis for {comm_id}", original_exception=e)


    async def _publish_results(self, comm_id: str, score: float, anomalies: list, details: dict, summary: str):
        """Helper to update DB and publish results to event bus asynchronously."""
        try:
            async for session in get_session():
                await update_ingested_message(session, comm_id, {
                    "llm_analysis_score": score,
                    "content_analysis_score": score,
                    "llm_analysis_anomalies": json.dumps(anomalies), # Store as JSON string
                    "content_anomalies_detected": json.dumps(anomalies),
                    "llm_analysis_summary": summary # Store LLM's summarized findings
                })
            logger.info(f"[{comm_id}] DB Updated - LLM Analysis Score: {score:.4f}, Anomalies: {anomalies}")

            await event_producer.publish(TOPIC_CONTENT_ANALYSIS_RESULTS, {
                "event_type": "CONTENT_ANALYSIS_RESULT",
                "communication_id": comm_id,
                "data": {
                    "communication_id": comm_id,
                    "content_analysis_score": score,
                    "detected_content_anomalies": anomalies,
                    "llm_analysis_summary": summary,
                },
                # Compatibility top-level fields retained for older consumers.
                "llm_analysis_score": score,
                "content_analysis_score": score,
                "detected_content_anomalies": anomalies,
                "llm_analysis_summary": summary # Include summary in event for quick logging/downstream use
            }, key=comm_id)
            logger.debug(f"[{comm_id}] Published LLM analysis results to '{TOPIC_CONTENT_ANALYSIS_RESULTS}'.")

        except DatabaseError as e:
            logger.error(f"[{comm_id}] Failed to update database with LLM analysis results: {e}", exc_info=True)
        except EventBusError as e:
            logger.error(f"[{comm_id}] Failed to publish LLM analysis results to event bus: {e}", exc_info=True)
        except Exception as e:
            logger.error(f"[{comm_id}] An unexpected error occurred in _publish_results for LLM analysis: {e}", exc_info=True)

    async def start(self):
        """Starts the LLM analyzer, connecting to the event bus and consuming messages."""
        logger.info("LLMAnalyzer starting...")
        self.consumer = KafkaConsumer()
        self.consumer_task = asyncio.create_task(
            self.consumer.consume(
                [TOPIC_PROCESSED_TEXT_COMMUNICATIONS, TOPIC_ANALYSIS_RESULTS],
                "llm_analysis_group",
                self.analyze_content
            )
        )
        logger.info(
            "LLMAnalyzer started, listening on topics "
            f"'{TOPIC_PROCESSED_TEXT_COMMUNICATIONS}' and '{TOPIC_ANALYSIS_RESULTS}'."
        )

    async def stop(self):
        """Stops the LLM analyzer gracefully."""
        logger.info("LLMAnalyzer stopping...")
        if self.consumer_task:
            self.consumer_task.cancel()
            try:
                await self.consumer_task
            except asyncio.CancelledError:
                logger.info("LLMAnalyzer consumer task cancelled.")
            except Exception as e:
                logger.error(f"Error while stopping LLM analyzer task: {e}", exc_info=True)

        if self.consumer:
            await self.consumer.disconnect()
        logger.info("LLMAnalyzer stopped.")

if __name__ == "__main__":
    async def main():
        analyzer = LLMAnalyzer()
        try:
            await event_producer.connect() # Connect producer for standalone testing
            await analyzer.start()
            logger.info("LLMAnalyzer running. Press Ctrl+C to stop.")
            while True:
                await asyncio.sleep(1) # Keep event loop alive
        except KeyboardInterrupt:
            logger.info("Ctrl+C detected. Initiating graceful shutdown.")
        except Exception as e:
            logger.error(f"LLMAnalyzer crashed: {e}", exc_info=True)
        finally:
            await analyzer.stop()
            await event_producer.disconnect() # Disconnect producer

    asyncio.run(main())
