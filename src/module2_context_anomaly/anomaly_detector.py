# src/module2_context_anomaly/anomaly_detector.py
import pandas as pd
import joblib
import os
import json
from datetime import datetime
import asyncio

from src.utils.logger import get_logger
from src.event_bus.consumer import KafkaConsumer
from src.event_bus.producer import event_producer
from src.database.connection_manager import get_session
from src.database.crud_operations import update_ingested_message
from src.utils.constants import (
    TOPIC_PROCESSED_TEXT_COMMUNICATIONS,
    TOPIC_ANALYSIS_RESULTS,
    THREAT_LEVEL_LOW,
    THREAT_LEVEL_MEDIUM,
    THREAT_LEVEL_HIGH,
)
from src.utils.exceptions import AnomalyDetectionError, DatabaseError, EventBusError, ModelLoadingError

logger = get_logger(__name__)

class ContextAnomalyDetector:
    def __init__(self, baseline_storage_path="models/context_baselines/"):
        self.baseline_storage_path = baseline_storage_path
        self.user_baselines = self._load_baseline("user_baselines.pkl")
        self.org_baseline = self._load_baseline("org_baseline.pkl")
        self.consumer: KafkaConsumer = None
        self.consumer_task: asyncio.Task = None
        logger.info("ContextAnomalyDetector initialized.")

    def _load_baseline(self, filename):
        path = os.path.join(self.baseline_storage_path, filename)
        if os.path.exists(path):
            try:
                logger.info(f"Loading baseline from {path}")
                return joblib.load(path)
            except Exception as e:
                logger.error(f"Failed to load baseline {filename}: {e}")
                raise ModelLoadingError(f"Failed to load baseline {filename}", original_exception=e, model_path=path)
        logger.warning(f"Baseline file not found: {path}. Please run baseline_generator first.")
        return {}

    def _extract_features(self, comm_data: dict):
        """Extracts features from incoming communication for anomaly detection."""
        # Ensure timestamp is parsed correctly
        timestamp_str = comm_data.get('timestamp')
        timestamp = pd.to_datetime(timestamp_str) if timestamp_str else datetime.utcnow()

        content_summary = comm_data.get('text_content', '') # Preprocessor now explicitly adds 'text_content'
        subject = comm_data.get('metadata', {}).get('subject', '') or ""

        features = {
            'hour_of_day': timestamp.hour,
            'day_of_week': timestamp.dayofweek,
            'is_weekend': int(timestamp.dayofweek in [5, 6]),
            'message_length': len(content_summary),
            'subject_length': len(subject),
            'comm_type': comm_data['comm_type'],
            'sender': comm_data['sender'],
            'recipient': comm_data['recipient'],
            'text_content': content_summary, # Pass original text for keyword detection
            'subject': subject
        }
        return features

    def calculate_anomaly_score(self, features: dict):
        """Calculates an anomaly score based on features and baselines."""
        anomaly_score = 0.0
        detected_anomalies = []

        sender_baseline = self.user_baselines.get(features['sender'])
        if sender_baseline:
            # Time of day anomaly
            if 'avg_hour_of_day' in sender_baseline and 'std_hour_of_day' in sender_baseline:
                if sender_baseline['std_hour_of_day'] > 0:
                    time_deviation = abs(features['hour_of_day'] - sender_baseline['avg_hour_of_day']) / sender_baseline['std_hour_of_day']
                    if time_deviation > 2.0: # More than 2 standard deviations from average
                        anomaly_score += 0.3
                        detected_anomalies.append("unusual_time_of_day")

            # Message length anomaly
            if 'avg_message_length' in sender_baseline and 'std_message_length' in sender_baseline:
                if sender_baseline['std_message_length'] > 0:
                    length_deviation = abs(features['message_length'] - sender_baseline['avg_message_length']) / sender_baseline['std_message_length']
                    if length_deviation > 2.0:
                        anomaly_score += 0.2
                        detected_anomalies.append("unusual_message_length")

            # Communication type anomaly
            if 'comm_type_distribution' in sender_baseline:
                current_comm_type_prob = sender_baseline['comm_type_distribution'].get(features['comm_type'], 0)
                if current_comm_type_prob < 0.1 and sender_baseline['comm_type_distribution']:
                    anomaly_score += 0.2
                    detected_anomalies.append(f"unusual_comm_type_{features['comm_type']}")

        # Check for "urgent" keywords (basic example)
        text_content_lower = features.get('text_content', '').lower()
        subject_lower = features.get('subject', '').lower()
        urgent_keywords = ["urgent", "immediate action", "wire transfer", "payment required", "invoice", "discrepancy", "click here", "approve"]
        if any(keyword in text_content_lower for keyword in urgent_keywords) or \
           any(keyword in subject_lower for keyword in urgent_keywords):
            if not sender_baseline or \
               (sender_baseline and "common_phrases" not in sender_baseline) or \
               ("urgent_keywords" not in sender_baseline.get("common_phrases", [])):
                 anomaly_score += 0.4
                 detected_anomalies.append("urgent_keywords_unusual")


        # Ensure score is between 0 and 1
        anomaly_score = min(1.0, anomaly_score)
        return anomaly_score, detected_anomalies

    async def process_communication(self, message: dict):
        """Callback function to process incoming communications asynchronously."""
        event_type = message.get("event_type")
        comm_data = message.get("data") or message
        comm_id = message.get("communication_id") or comm_data.get("communication_id")

        if event_type != "TEXT_FOR_ANALYSIS" or not comm_data:
            logger.warning(f"[{comm_id}] AnomalyDetector received unexpected event type or missing data: {message}. Skipping.")
            return

        logger.info(f"[{comm_id}] ContextAnomalyDetector processing communication.")

        try:
            features = self._extract_features(comm_data)
            contextual_anomaly_score, detected_anomalies = self.calculate_anomaly_score(features)

            # Update the database record with the anomaly score
            async for session in get_session():
                await update_ingested_message(session, comm_id, {
                    "contextual_anomaly_score": contextual_anomaly_score,
                    "contextual_anomalies_detected": json.dumps(detected_anomalies) # Store as JSON string
                })
            logger.info(f"[{comm_id}] Contextual anomaly score: {contextual_anomaly_score:.4f}, anomalies: {detected_anomalies}")

            # Publish result in the canonical analysis stream for fusion.
            await event_producer.publish(TOPIC_ANALYSIS_RESULTS, {
                "event_type": "CONTEXT_ANOMALY_RESULT",
                "communication_id": comm_id,
                "data": {
                    "communication_id": comm_id,
                    "contextual_anomaly_score": contextual_anomaly_score,
                    "detected_anomalies": detected_anomalies,
                },
                # Compatibility top-level fields retained for older consumers.
                "contextual_anomaly_score": contextual_anomaly_score,
                "detected_anomalies": detected_anomalies,
            }, key=comm_id)
            logger.debug(f"[{comm_id}] Published context anomaly results to '{TOPIC_ANALYSIS_RESULTS}'.")

        except ModelLoadingError as e:
            logger.error(f"[{comm_id}] Anomaly detection skipped due to missing/corrupted baselines: {e}")
            # Optionally publish a 'skipped' event or update DB status
        except DatabaseError as e:
            logger.error(f"[{comm_id}] Failed to update database with anomaly score: {e}", exc_info=True)
            raise AnomalyDetectionError(f"Database error during anomaly detection for {comm_id}", original_exception=e)
        except EventBusError as e:
            logger.error(f"[{comm_id}] Failed to publish anomaly detection results: {e}", exc_info=True)
            raise AnomalyDetectionError(f"Event bus error during anomaly detection for {comm_id}", original_exception=e)
        except Exception as e:
            logger.error(f"[{comm_id}] An unexpected error occurred during anomaly detection: {e}", exc_info=True)
            raise AnomalyDetectionError(f"Unexpected error during anomaly detection for {comm_id}", original_exception=e)

    async def handle_preprocessed_communication_for_context_anomaly(self, message: dict):
        """
        Handler function for preprocessed communication messages for context anomaly detection.
        """
        logger.info(f"Context anomaly detector received message: {message.get('event_type', 'unknown')}")
        # Placeholder implementation - would contain the actual anomaly detection logic
        pass

    async def start(self):
        """Starts the anomaly detector, connecting to the event bus and consuming messages."""
        logger.info("ContextAnomalyDetector starting...")
        self.consumer = KafkaConsumer()
        self.consumer_task = asyncio.create_task(
            self.consumer.consume(
                [TOPIC_PROCESSED_TEXT_COMMUNICATIONS, TOPIC_ANALYSIS_RESULTS],
                "context_anomaly_group",
                self.process_communication
            )
        )
        logger.info(
            "ContextAnomalyDetector started, listening for messages on topics "
            f"'{TOPIC_PROCESSED_TEXT_COMMUNICATIONS}' and '{TOPIC_ANALYSIS_RESULTS}'."
        )

    async def stop(self):
        """Stops the anomaly detector gracefully."""
        logger.info("ContextAnomalyDetector stopping...")
        if self.consumer_task:
            self.consumer_task.cancel()
            try:
                await self.consumer_task
            except asyncio.CancelledError:
                logger.info("ContextAnomalyDetector consumer task cancelled.")
            except Exception as e:
                logger.error(f"Error while stopping anomaly detector task: {e}", exc_info=True)

        if self.consumer:
            await self.consumer.disconnect()
        logger.info("ContextAnomalyDetector stopped.")

if __name__ == "__main__":
    async def main():
        detector = ContextAnomalyDetector()
        try:
            # Ensure producer is connected if it's used in standalone tests
            await event_producer.connect()
            await detector.start()

            logger.info("ContextAnomalyDetector running. Press Ctrl+C to stop.")
            while True:
                await asyncio.sleep(1) # Keep event loop alive
        except KeyboardInterrupt:
            logger.info("Ctrl+C detected. Initiating graceful shutdown.")
        except Exception as e:
            logger.error(f"ContextAnomalyDetector crashed: {e}", exc_info=True)
        finally:
            await detector.stop()
            await event_producer.disconnect() # Disconnect producer if it was connected

    asyncio.run(main())
