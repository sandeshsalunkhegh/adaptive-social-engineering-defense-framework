# src/module7_feedback_mlops/performance_monitor.py
import json
import asyncio
from datetime import datetime, timedelta

from src.utils.logger import get_logger
from src.event_bus.producer import kafka_producer # Use Kafka producer for metrics
from src.database.connection_manager import get_session
from src.database.models import CommunicationRecord
from sqlalchemy import func, desc, cast, Date # For aggregation and date casting
from sqlalchemy.future import select # For asynchronous queries
from src.utils.constants import TOPIC_SYSTEM_METRICS, STATUS_REVIEWED # New topic for metrics

logger = get_logger(__name__)

class PerformanceMonitor:
    def __init__(self):
        # This module will periodically query the database to calculate metrics
        # It doesn't consume events directly, but rather acts as a reporting agent.
        self.monitoring_task: asyncio.Task = None
        logger.info("PerformanceMonitor initialized.")

    async def calculate_metrics(self, days_back: int = 7):
        """Calculates and logs key performance metrics asynchronously."""
        logger.info(f"Calculating performance metrics for the last {days_back} days.")
        end_date = datetime.utcnow()
        start_date = end_date - timedelta(days=days_back)

        try:
            async for session in get_session():
                # Total communications processed
                total_processed_result = await session.execute(
                    select(func.count(CommunicationRecord.communication_id))
                    .filter(CommunicationRecord.processed_at >= start_date)
                )
                total_processed = total_processed_result.scalar_one()

                # Communications reviewed by humans
                total_reviewed_result = await session.execute(
                    select(func.count(CommunicationRecord.communication_id))
                    .filter(CommunicationRecord.reviewed_at >= start_date)
                )
                total_reviewed = total_reviewed_result.scalar_one()

                # True Positives (correctly flagged malicious by human)
                # This assumes human_review_status indicates the ground truth.
                # A "True Positive" means the system flagged it as high/critical, AND the human agreed it was malicious.
                true_positives_result = await session.execute(
                    select(func.count(CommunicationRecord.communication_id))
                    .filter(
                        CommunicationRecord.reviewed_at >= start_date,
                        CommunicationRecord.is_true_positive == True # Human confirmed it was a true positive
                    )
                )
                true_positives = true_positives_result.scalar_one()

                # False Positives (incorrectly flagged malicious by system)
                # A "False Positive" means the system flagged it as high/critical, BUT the human said it was not malicious (is_true_positive = False).
                false_positives_result = await session.execute(
                    select(func.count(CommunicationRecord.communication_id))
                    .filter(
                        CommunicationRecord.reviewed_at >= start_date,
                        CommunicationRecord.is_true_positive == False # Human confirmed it was NOT a true positive
                    )
                )
                false_positives = false_positives_result.scalar_one()

                # False Negatives (actual malicious but missed by system)
                # This is trickier. It implies:
                # 1. The human labeled it as "correct_risk_level" of HIGH/CRITICAL.
                # 2. But the system's "risk_level" was LOW/SAFE/MEDIUM (i.e., it missed it).
                # This calculation requires a specific human label for "actual maliciousness" for non-flagged items.
                # For simplicity, we'll calculate it based on reviewed items where human says it was high/critical,
                # but system said otherwise (assuming system prediction was initially low/safe leading to no alert,
                # but it eventually got reviewed for some reason, or it's a retroactive check).
                # A more robust system would involve sampling low-risk comms for review.
                false_negatives_result = await session.execute(
                    select(func.count(CommunicationRecord.communication_id))
                    .filter(
                        CommunicationRecord.reviewed_at >= start_date,
                        CommunicationRecord.correct_risk_level.in_(["HIGH", "CRITICAL"]), # Human says it was high risk
                        CommunicationRecord.risk_level.notin_(["HIGH", "CRITICAL"]) # System did NOT flag it as high risk
                    )
                )
                false_negatives = false_negatives_result.scalar_one()


                # Precision: TP / (TP + FP)
                precision = true_positives / (true_positives + false_positives) if (true_positives + false_positives) > 0 else 0.0
                # Recall: TP / (TP + FN)
                recall = true_positives / (true_positives + false_negatives) if (true_positives + false_negatives) > 0 else 0.0
                # F1 Score: 2 * (Precision * Recall) / (Precision + Recall)
                f1_score = 2 * (precision * recall) / (precision + recall) if (precision + recall) > 0 else 0.0


                logger.info(f"\n--- ASE Performance Metrics ({days_back} Days) ---")
                logger.info(f"Total Communications Processed: {total_processed}")
                logger.info(f"Total Communications Reviewed: {total_reviewed}")
                logger.info(f"True Positives (System Flagged, Human Confirmed Malicious): {true_positives}")
                logger.info(f"False Positives (System Flagged, Human Deemed Benign): {false_positives}")
                logger.info(f"False Negatives (System Missed, Human Deemed Malicious): {false_negatives}")
                logger.info(f"Precision: {precision:.4f}")
                logger.info(f"Recall: {recall:.4f}")
                logger.info(f"F1 Score: {f1_score:.4f}")
                logger.info("--------------------------------------------------")

                # Publish these metrics to a Kafka topic for further monitoring/alerting
                await kafka_producer.publish(TOPIC_SYSTEM_METRICS, {
                    "metric_type": "performance_summary",
                    "timestamp": datetime.utcnow().isoformat(),
                    "period_days": days_back,
                    "total_processed": total_processed,
                    "total_reviewed": total_reviewed,
                    "true_positives": true_positives,
                    "false_positives": false_positives,
                    "false_negatives": false_negatives,
                    "precision": precision,
                    "recall": recall,
                    "f1_score": f1_score
                }, key="performance_summary")

        except Exception as e:
            logger.error(f"Error calculating performance metrics: {e}", exc_info=True)

    async def start_monitoring(self, interval_seconds: int = 3600):
        """Starts a periodic asynchronous monitoring loop."""
        logger.info(f"PerformanceMonitor started. Calculating metrics every {interval_seconds} seconds.")
        self.monitoring_task = asyncio.create_task(self._monitoring_loop(interval_seconds))

    async def _monitoring_loop(self, interval_seconds: int):
        while True:
            await self.calculate_metrics()
            await asyncio.sleep(interval_seconds)

    async def stop(self):
        if self.monitoring_task:
            self.monitoring_task.cancel()
            try:
                await self.monitoring_task
            except asyncio.CancelledError:
                logger.info("PerformanceMonitor task cancelled.")
        logger.info("PerformanceMonitor stopped.")

if __name__ == "__main__":
    # To run this for testing:
    # 1. Start Kafka and PostgreSQL (docker-compose up -d)
    # 2. Ensure previous modules are populating the DB, and human_review_api is submitting reviews.
    # 3. Run this script:
    #    python -m src.module7_feedback_mlops.performance_monitor
    #    (It will run indefinitely, calculating metrics periodically)
    async def run_monitor():
        monitor = PerformanceMonitor()
        try:
            await monitor.start_monitoring(interval_seconds=60) # Calculate every minute for testing
        except Exception as e:
            logger.error(f"PerformanceMonitor crashed unexpectedly: {e}", exc_info=True)
        finally:
            await monitor.stop()

    asyncio.run(run_monitor())
