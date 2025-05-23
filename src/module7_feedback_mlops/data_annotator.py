# src/module7_feedback_mlops/data_annotator.py
import json
import os
import asyncio
from datetime import datetime
import pandas as pd # For potential DataFrame operations

from src.utils.logger import get_logger
from src.event_bus.consumer import KafkaConsumer
from src.database.connection_manager import get_session
from src.database.crud_operations import get_ingested_message
from src.database.models import CommunicationRecord # Import the model for type hinting
from src.utils.constants import TOPIC_HUMAN_FEEDBACK
from src.utils.exceptions import EventBusError, DatabaseError

logger = get_logger(__name__)

class DataAnnotator:
    def __init__(self, annotated_data_storage_path="data/annotated_data/"):
        self.annotated_data_storage_path = annotated_data_storage_path
        os.makedirs(self.annotated_data_storage_path, exist_ok=True)
        self.consumer = KafkaConsumer(
            topic=TOPIC_HUMAN_FEEDBACK,
            group_id="data_annotator_group",
            callback_func=self.process_feedback
        )
        self.consumer_task: asyncio.Task = None
        logger.info(f"DataAnnotator initialized, listening for {TOPIC_HUMAN_FEEDBACK}.")

    async def process_feedback(self, message: dict):
        """
        Asynchronous callback to process human feedback and update/store annotated data.
        """
        event_type = message.get("event_type")
        comm_id = message.get("communication_id")

        if event_type != "HUMAN_REVIEW_SUBMITTED" or not comm_id:
            logger.warning(f"DataAnnotator received unexpected event type or missing data: {message}. Skipping.")
            return

        logger.info(f"DataAnnotator processing human feedback for communication ID: {comm_id}")

        try:
            async for session in get_session(): # Use async session
                record = await get_ingested_message(session, comm_id) # Use async CRUD operation
                if not record:
                    logger.error(f"Communication record not found for {comm_id}. Cannot annotate data.")
                    return

                # Extract relevant data and human labels
                annotated_data = {
                    "communication_id": comm_id,
                    "comm_type": record.comm_type,
                    "sender_id": record.sender_id, # Updated from 'sender'
                    "recipient_id": record.recipient_id, # Updated from 'recipient'
                    "subject": record.subject,
                    "text_content": record.text_content,
                    "raw_data_path": record.raw_data_path, # Path to original media for deepfake retraining
                    "processed_data_path": record.processed_data_path, # New field

                    # Original model predictions
                    "predicted_risk_level": record.risk_level,
                    "predicted_intent": record.recognized_intent,
                    "predicted_deepfake_status_image": record.image_deepfake_score > 0.5 if record.image_deepfake_score is not None else None, # Example threshold
                    "predicted_deepfake_status_voice": record.voice_deepfake_score > 0.5 if record.voice_deepfake_score is not None else None,
                    "predicted_deepfake_status_video": record.video_deepfake_score > 0.5 if record.video_deepfake_score is not None else None,
                    "predicted_overall_deepfake": record.is_deepfake, # Use the fused deepfake status

                    # Human labels (ground truth)
                    "human_is_true_positive": message.get("is_true_positive"),
                    "human_correct_risk_level": message.get("correct_risk_level"),
                    "human_correct_intent": message.get("correct_intent"),
                    "human_correct_deepfake_status": message.get("correct_deepfake_status"),
                    "human_review_notes": message.get("review_notes"),
                    "reviewed_at": message.get("reviewed_at", datetime.utcnow().isoformat())
                }

                # Store this annotated data.
                output_file = os.path.join(self.annotated_data_storage_path, f"{comm_id}.json")
                
                # Run blocking file I/O in a thread pool executor
                loop = asyncio.get_running_loop()
                await loop.run_in_executor(
                    None,
                    lambda: json.dump(annotated_data, open(output_file, 'w'), indent=4)
                )
                
                logger.info(f"Annotated data for {comm_id} saved to {output_file}")

        except (DatabaseError, json.JSONDecodeError) as e:
            logger.error(f"Error processing feedback for {comm_id} (DB/JSON error): {e}", exc_info=True)
        except Exception as e:
            logger.error(f"Unexpected error processing feedback for {comm_id}: {e}", exc_info=True)

    async def start(self):
        logger.info("DataAnnotator started.")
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
                logger.info("DataAnnotator consumer task cancelled.")
        logger.info("DataAnnotator stopped.")

if __name__ == "__main__":
    # To run this for testing:
    # 1. Start Kafka and PostgreSQL (docker-compose up -d)
    # 2. Ensure human_review_api.py is running and submitting feedback to TOPIC_HUMAN_FEEDBACK.
    # 3. Run this script:
    #    python -m src.module7_feedback_mlops.data_annotator
    async def run_annotator():
        annotator = DataAnnotator()
        try:
            await annotator.start()
        except EventBusError as e:
            logger.critical(f"DataAnnotator could not start due to event bus error: {e}", exc_info=True)
            await annotator.stop()
        except Exception as e:
            logger.error(f"DataAnnotator crashed unexpectedly: {e}", exc_info=True)
            await annotator.stop()

    asyncio.run(run_annotator())
