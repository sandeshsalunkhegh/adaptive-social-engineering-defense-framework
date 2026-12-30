# src/module2_context_anomaly/topic_drift_detector.py
import json
import numpy as np
import os
import asyncio

from sklearn.feature_extraction.text import TfidfVectorizer # Kept for type hinting, though loaded
from sklearn.metrics.pairwise import cosine_similarity
import joblib # For saving/loading models

from src.utils.logger import get_logger
from src.event_bus.consumer import KafkaConsumer
from src.event_bus.producer import event_producer
from src.database.connection_manager import get_session
from src.database.crud_operations import update_ingested_message
from src.utils.constants import TOPIC_PROCESSED_TEXT_COMMUNICATIONS, TOPIC_ANALYSIS_RESULTS
from src.utils.exceptions import AnomalyDetectionError, DatabaseError, EventBusError, ModelLoadingError

logger = get_logger(__name__)

class TopicDriftDetector:
    def __init__(self, baseline_storage_path="models/context_baselines/"):
        self.baseline_storage_path = baseline_storage_path
        self.vectorizer_path = os.path.join(self.baseline_storage_path, "tfidf_vectorizer.pkl")
        self.topic_centroids_path = os.path.join(self.baseline_storage_path, "topic_centroids.pkl")

        self.vectorizer = self._load_model(self.vectorizer_path)
        self.topic_centroids = self._load_model(self.topic_centroids_path)

        self.consumer: KafkaConsumer = None
        self.consumer_task: asyncio.Task = None
        logger.info("TopicDriftDetector initialized.")

    def _load_model(self, path):
        if os.path.exists(path):
            try:
                logger.info(f"Loading model from {path}")
                return joblib.load(path)
            except Exception as e:
                logger.error(f"Failed to load model {os.path.basename(path)}: {e}")
                raise ModelLoadingError(f"Failed to load model {os.path.basename(path)}", original_exception=e, model_path=path)
        logger.warning(f"Model file not found: {path}. Please ensure baselines are generated.")
        return None

    def _extract_text_content(self, comm_data: dict) -> str:
        """Extracts the primary text content from communication data."""
        return comm_data.get('text_content', '') # Preprocessor now explicitly adds 'text_content'

    async def detect_topic_drift(self, message: dict):
        """Callback to detect topic drift in incoming communications asynchronously."""
        event_type = message.get("event_type")
        comm_data = message.get("data") or message
        comm_id = message.get("communication_id") or comm_data.get("communication_id")

        if event_type != "TEXT_FOR_ANALYSIS" or not comm_data:
            logger.warning(f"[{comm_id}] TopicDriftDetector received unexpected event type or missing data: {message}. Skipping.")
            return

        text_content = self._extract_text_content(comm_data)

        if not text_content or not self.vectorizer or not self.topic_centroids:
            logger.warning(f"[{comm_id}] Skipping topic drift detection: Missing text content or models. (Vectorizer: {self.vectorizer is not None}, Centroids: {self.topic_centroids is not None})")
            await self._publish_results(comm_id, 0.0, ["missing_text_or_models"], {"reason": "missing_text_or_models"})
            return

        logger.info(f"[{comm_id}] TopicDriftDetector processing text for communication.")

        try:
            # Transform the incoming text into a TF-IDF vector
            text_vector = self.vectorizer.transform([text_content])

            # Calculate cosine similarity with each topic centroid
            similarities = []
            for topic_name, centroid in self.topic_centroids.items():
                if isinstance(centroid, np.ndarray): # Ensure it's a numpy array for reshape
                    sim = cosine_similarity(text_vector, centroid.reshape(1, -1))[0][0]
                    similarities.append((topic_name, float(sim))) # Convert to float for JSON
                else:
                    logger.warning(f"[{comm_id}] Topic centroid '{topic_name}' is not a numpy array. Skipping similarity calculation.")
                    similarities.append((topic_name, 0.0))

            # Find the highest similarity
            if similarities:
                most_similar_topic, max_similarity = max(similarities, key=lambda item: item[1])
            else:
                most_similar_topic, max_similarity = "unknown", 0.0

            # A low max_similarity could indicate a drift from known topics
            # Threshold for drift (e.g., if max similarity is below 0.5, it's a drift)
            drift_score = 1.0 - max_similarity # Higher score means more drift (0=perfect match, 1=no match)

            detected_anomalies = []
            if drift_score > 0.8: # Arbitrary threshold for significant drift
                detected_anomalies.append("significant_topic_drift")
            elif drift_score > 0.5:
                detected_anomalies.append("moderate_topic_drift")

            await self._publish_results(comm_id, drift_score, detected_anomalies, {
                "most_similar_topic": most_similar_topic,
                "max_similarity": round(max_similarity, 4)
            })

        except ModelLoadingError as e:
            logger.error(f"[{comm_id}] Topic drift detection skipped due to missing/corrupted models: {e}")
            await self._publish_results(comm_id, 0.0, ["topic_drift_detection_skipped_model_error"], {"error": str(e)})
        except Exception as e:
            logger.error(f"[{comm_id}] Error during topic drift detection: {e}", exc_info=True)
            await self._publish_results(comm_id, 0.0, ["topic_drift_detection_error"], {"error": str(e)})


    async def _publish_results(self, comm_id: str, score: float, anomalies: list, details: dict):
        """Helper to update DB and publish results to event bus asynchronously."""
        try:
            async for session in get_session():
                await update_ingested_message(session, comm_id, {
                    "topic_drift_score": score,
                    "topic_drift_anomalies": json.dumps(anomalies),
                    "topic_drift_details": json.dumps(details)
                })
            logger.info(f"[{comm_id}] Topic Drift Score: {score:.4f}, Anomalies: {anomalies}")

            await event_producer.publish(TOPIC_ANALYSIS_RESULTS, {
                "event_type": "CONTEXT_ANOMALY_RESULT",
                "communication_id": comm_id,
                "data": {
                    "communication_id": comm_id,
                    "contextual_anomaly_score": score,
                    "detected_anomalies": anomalies + ["topic_drift_detected"],
                },
                # Compatibility top-level fields retained for older consumers.
                "contextual_anomaly_score": score,
                "detected_anomalies": anomalies + ["topic_drift_detected"],
            }, key=comm_id)
            logger.debug(f"[{comm_id}] Published topic drift results to '{TOPIC_ANALYSIS_RESULTS}'.")
        except DatabaseError as e:
            logger.error(f"[{comm_id}] Failed to update database with topic drift results: {e}", exc_info=True)
            # Consider re-queueing or dead-lettering if DB update is critical
        except EventBusError as e:
            logger.error(f"[{comm_id}] Failed to publish topic drift results to event bus: {e}", exc_info=True)
            # Consider re-queueing
        except Exception as e:
            logger.error(f"[{comm_id}] An unexpected error occurred in _publish_results: {e}", exc_info=True)


    async def start(self):
        """Starts the topic drift detector, connecting to the event bus and consuming messages."""
        logger.info("TopicDriftDetector starting...")
        self.consumer = KafkaConsumer()
        self.consumer_task = asyncio.create_task(
            self.consumer.consume(
                [TOPIC_PROCESSED_TEXT_COMMUNICATIONS, TOPIC_ANALYSIS_RESULTS],
                "topic_drift_group",
                self.detect_topic_drift
            )
        )
        logger.info(
            "TopicDriftDetector started, listening for messages on topics "
            f"'{TOPIC_PROCESSED_TEXT_COMMUNICATIONS}' and '{TOPIC_ANALYSIS_RESULTS}'."
        )

    async def stop(self):
        """Stops the topic drift detector gracefully."""
        logger.info("TopicDriftDetector stopping...")
        if self.consumer_task:
            self.consumer_task.cancel()
            try:
                await self.consumer_task
            except asyncio.CancelledError:
                logger.info("TopicDriftDetector consumer task cancelled.")
            except Exception as e:
                logger.error(f"Error while stopping topic drift detector task: {e}", exc_info=True)

        if self.consumer:
            await self.consumer.disconnect()
        logger.info("TopicDriftDetector stopped.")

if __name__ == "__main__":
    async def main():
        detector = TopicDriftDetector()
        try:
            # Ensure producer is connected if it's used in standalone tests
            await event_producer.connect()
            await detector.start()

            logger.info("TopicDriftDetector running. Press Ctrl+C to stop.")
            while True:
                await asyncio.sleep(1) # Keep event loop alive
        except KeyboardInterrupt:
            logger.info("Ctrl+C detected. Initiating graceful shutdown.")
        except Exception as e:
            logger.error(f"TopicDriftDetector crashed unexpectedly: {e}", exc_info=True)
        finally:
            await detector.stop()
            await event_producer.disconnect() # Disconnect producer if it was connected

    asyncio.run(main())
