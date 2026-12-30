# src/module3_content_analysis/sentiment_analyzer.py
import json
import asyncio
from transformers import pipeline
from transformers.pipelines.base import PipelineException # Import specific exception

from src.utils.logger import get_logger
from src.event_bus.consumer import KafkaConsumer
from src.event_bus.producer import event_producer
from src.database.connection_manager import get_session
from src.database.crud_operations import update_ingested_message
from src.utils.constants import TOPIC_PROCESSED_TEXT_COMMUNICATIONS, TOPIC_CONTENT_ANALYSIS_RESULTS, TOPIC_ANALYSIS_RESULTS
from src.utils.exceptions import ContentAnalysisError, DatabaseError, EventBusError, ModelLoadingError

logger = get_logger(__name__)

class SentimentAnalyzer:
    def __init__(self, model_name: str = "distilbert-base-uncased-finetuned-sst2-english"):
        try:
            # Using a pre-trained sentiment analysis model
            self.sentiment_pipeline = pipeline("sentiment-analysis", model=model_name, tokenizer=model_name)
            logger.info(f"SentimentAnalyzer initialized with model: {model_name}")
        except Exception as e:
            logger.error(f"Failed to load Hugging Face model {model_name} for SentimentAnalyzer: {e}", exc_info=True)
            raise ModelLoadingError(f"Failed to load Hugging Face model for SentimentAnalyzer: {model_name}", original_exception=e)

        self.consumer: KafkaConsumer = None
        self.consumer_task: asyncio.Task = None
        logger.info("SentimentAnalyzer setup complete.")

    def _get_text_content(self, comm_data: dict) -> str:
        """Extracts the primary text content from communication data."""
        return comm_data.get('text_content', '') or ""

    async def analyze_sentiment(self, message: dict):
        """Callback to analyze sentiment of incoming communications asynchronously."""
        event_type = message.get("event_type")
        comm_data = message.get("data") or message
        comm_id = message.get("communication_id") or comm_data.get("communication_id")

        if event_type != "TEXT_FOR_ANALYSIS" or not comm_data:
            logger.warning(f"[{comm_id}] SentimentAnalyzer received unexpected event type or missing data: {message}. Skipping.")
            return

        text_content = self._get_text_content(comm_data)

        if not text_content:
            logger.warning(f"[{comm_id}] No text content for sentiment analysis. Skipping.")
            await self._publish_results(comm_id, "UNKNOWN", 0.0, {"reason": "no_text_content"})
            return

        logger.info(f"[{comm_id}] SentimentAnalyzer processing text.")

        try:
            sentiment_result = self.sentiment_pipeline(text_content)[0]
            label = sentiment_result['label']
            score = float(sentiment_result['score']) # Ensure it's a native float for JSON

            # Publish results
            await self._publish_results(comm_id, label, score, {"raw_text_excerpt": text_content[:200] + "..." if len(text_content) > 200 else text_content})

        except ModelLoadingError as e:
            logger.error(f"[{comm_id}] Sentiment analysis skipped due to missing/corrupted model: {e}")
            await self._publish_results(comm_id, "ERROR", 0.0, {"error": str(e), "reason": "model_loading_error"})
        except PipelineException as e:
            logger.error(f"[{comm_id}] Hugging Face pipeline error during sentiment analysis: {e}", exc_info=True)
            raise ContentAnalysisError(f"Hugging Face pipeline error for {comm_id}", original_exception=e)
        except Exception as e:
            logger.error(f"[{comm_id}] An unexpected error occurred during sentiment analysis: {e}", exc_info=True)
            raise ContentAnalysisError(f"Unexpected error during sentiment analysis for {comm_id}", original_exception=e)

    async def _publish_results(self, comm_id: str, label: str, score: float, details: dict):
        """Helper to update DB and publish results to event bus asynchronously."""
        try:
            async for session in get_session():
                await update_ingested_message(session, comm_id, {
                    "sentiment_label": label,
                    "sentiment_score": score,
                    "sentiment_details": json.dumps(details)
                })
            logger.info(f"[{comm_id}] DB Updated - Sentiment: {label} (Score: {score:.4f})")

            await event_producer.publish(TOPIC_CONTENT_ANALYSIS_RESULTS, {
                "event_type": "CONTENT_ANALYSIS_RESULT",
                "communication_id": comm_id,
                "data": {
                    "communication_id": comm_id,
                    "sentiment_label": label,
                    "sentiment_score": score,
                },
                # Compatibility top-level fields retained for older consumers.
                "sentiment_label": label,
                "sentiment_score": score
            }, key=comm_id)
            logger.debug(f"[{comm_id}] Published sentiment analysis results to '{TOPIC_CONTENT_ANALYSIS_RESULTS}'.")

        except DatabaseError as e:
            logger.error(f"[{comm_id}] Failed to update database with sentiment results: {e}", exc_info=True)
        except EventBusError as e:
            logger.error(f"[{comm_id}] Failed to publish sentiment results to event bus: {e}", exc_info=True)
        except Exception as e:
            logger.error(f"[{comm_id}] An unexpected error occurred in _publish_results for sentiment: {e}", exc_info=True)

    async def start(self):
        """Starts the sentiment analyzer, connecting to the event bus and consuming messages."""
        logger.info("SentimentAnalyzer starting...")
        self.consumer = KafkaConsumer()
        self.consumer_task = asyncio.create_task(
            self.consumer.consume(
                [TOPIC_PROCESSED_TEXT_COMMUNICATIONS, TOPIC_ANALYSIS_RESULTS],
                "sentiment_analysis_group",
                self.analyze_sentiment
            )
        )
        logger.info(
            "SentimentAnalyzer started, listening on topics "
            f"'{TOPIC_PROCESSED_TEXT_COMMUNICATIONS}' and '{TOPIC_ANALYSIS_RESULTS}'."
        )

    async def stop(self):
        """Stops the sentiment analyzer gracefully."""
        logger.info("SentimentAnalyzer stopping...")
        if self.consumer_task:
            self.consumer_task.cancel()
            try:
                await self.consumer_task
            except asyncio.CancelledError:
                logger.info("SentimentAnalyzer consumer task cancelled.")
            except Exception as e:
                logger.error(f"Error while stopping sentiment analyzer task: {e}", exc_info=True)

        if self.consumer:
            await self.consumer.disconnect()
        logger.info("SentimentAnalyzer stopped.")

if __name__ == "__main__":
    async def main():
        analyzer = SentimentAnalyzer()
        try:
            await event_producer.connect() # Connect producer for standalone testing
            await analyzer.start()
            logger.info("SentimentAnalyzer running. Press Ctrl+C to stop.")
            while True:
                await asyncio.sleep(1) # Keep event loop alive
        except KeyboardInterrupt:
            logger.info("Ctrl+C detected. Initiating graceful shutdown.")
        except Exception as e:
            logger.error(f"SentimentAnalyzer crashed unexpectedly: {e}", exc_info=True)
        finally:
            await analyzer.stop()
            await event_producer.disconnect() # Disconnect producer

    asyncio.run(main())
