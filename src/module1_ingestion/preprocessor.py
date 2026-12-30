# src/module1_ingestion/preprocessor.py
import asyncio
import json
import os
import shutil # For moving files (simulating S3 upload)

# Import custom modules
from src.utils.logger import get_logger
from src.event_bus.consumer import KafkaConsumer
from src.event_bus.producer import event_producer
from src.database.connection_manager import get_session
from src.database.crud_operations import get_ingested_message, update_ingested_message
from src.utils.constants import (
    TOPIC_RAW_COMMUNICATIONS, TOPIC_PROCESSED_MEDIA_COMMUNICATIONS,
    TOPIC_ANALYSIS_RESULTS,
    COMM_TYPE_VIDEO, COMM_TYPE_VOICE, COMM_TYPE_IMAGE, COMM_TYPE_EMAIL, COMM_TYPE_CHAT, COMM_TYPE_DOCUMENT,
    STATUS_PREPROCESSED, STATUS_ERROR
)
from src.utils.exceptions import MediaProcessingError, DatabaseError, EventBusError

logger = get_logger(__name__)

# Directory for simulated processed media storage
PROCESSED_MEDIA_DIR = "data/processed_media"
os.makedirs(PROCESSED_MEDIA_DIR, exist_ok=True)


class Preprocessor:
    def __init__(self):
        self.consumer: KafkaConsumer = None
        self.consumer_task: asyncio.Task = None
        logger.info("Preprocessor initialized.")

    async def _move_media_to_processed_storage(self, raw_media_path: str, comm_id: str) -> str:
        """
        Simulates moving/uploading media to a 'processed' storage location.
        In a real system, this would be an S3 or Blob storage upload.
        """
        if not os.path.exists(raw_media_path):
            logger.error(f"Raw media file not found for processing: {raw_media_path}")
            raise MediaProcessingError(f"Raw media file not found: {raw_media_path}")

        file_name = os.path.basename(raw_media_path)
        # Use comm_id to ensure unique path in processed storage
        destination_path = os.path.join(PROCESSED_MEDIA_DIR, f"{comm_id}_{file_name}")

        try:
            # Simulate moving the file (copy for demo, in real it's move or upload)
            await asyncio.to_thread(shutil.copy, raw_media_path, destination_path)
            logger.info(f"Simulated media processing: '{raw_media_path}' copied to '{destination_path}'")
            return destination_path
        except Exception as e:
            logger.error(f"Failed to simulate media movement for {raw_media_path}: {e}", exc_info=True)
            raise MediaProcessingError(f"Failed to move media to processed storage: {raw_media_path}", original_exception=e)


    async def preprocess_communication(self, message: dict):
        """
        Callback function to preprocess raw communication messages.
        This involves:
        1. Updating the DB record status.
        2. Simulating media processing/movement.
        3. Publishing to the next stage (e.g., Deepfake Authenticator).
        """
        event_type = message.get("event_type")
        comm_data = message.get("data")

        if event_type not in {"NEW_COMMUNICATION_INGESTED", "NEW_COMMUNICATION_RAW"} or not comm_data:
            logger.warning(f"Preprocessor skipped unexpected event type or missing data: {message}")
            return

        comm_id = comm_data.get("communication_id")
        raw_data_path = comm_data.get("raw_data_path")
        comm_type = comm_data.get("comm_type")
        metadata = comm_data.get("metadata", {}) # Include metadata for deepfake authenticator testing

        if not comm_id or not comm_type:
            logger.error(f"Missing essential fields in raw communication message: {message}. Skipping.")
            return

        logger.info(f"Preprocessor received communication ID: {comm_id}, Type: {comm_type}")

        processed_media_path = None
        update_status = STATUS_PREPROCESSED
        error_reason = None
        next_topic = None

        try:
            async for session in get_session():
                record = await get_ingested_message(session, comm_id)
                if not record:
                    logger.error(f"Communication record {comm_id} not found in DB for preprocessing. Skipping.")
                    raise DatabaseError(f"Record {comm_id} not found.")

                # Example of content-type specific preprocessing
                if comm_type in [COMM_TYPE_VIDEO, COMM_TYPE_VOICE, COMM_TYPE_IMAGE]:
                    if not raw_data_path:
                        raise MediaProcessingError(f"Media path missing for {comm_type} communication: {comm_id}")
                    processed_media_path = await self._move_media_to_processed_storage(raw_data_path, comm_id)
                    next_topic = TOPIC_PROCESSED_MEDIA_COMMUNICATIONS
                    # The actual processing for deepfake detection happens in Module 4
                    # Here, we just prepare the path and signal readiness.
                elif comm_type in [COMM_TYPE_EMAIL, COMM_TYPE_CHAT, COMM_TYPE_DOCUMENT]:
                    # For text-based communications, preprocessing might involve
                    # normalization, tokenization, language detection etc.
                    # For this demo, we just mark as preprocessed and potentially move to general analysis.
                    processed_media_path = raw_data_path # Text content processed in place or small files
                    next_topic = TOPIC_ANALYSIS_RESULTS # Or a specific text analysis topic
                    logger.info(f"Text-based communication {comm_id} (Type: {comm_type}) preprocessed. No media movement needed.")
                else:
                    logger.warning(f"Unsupported communication type '{comm_type}' for ID: {comm_id}. Marking as preprocessed but no further routing.")
                    # Fallback to no specific next topic if unsupported
                    next_topic = None

                # Update DB record with processed_data_path and new status
                await update_ingested_message(session, comm_id, {
                    "status": update_status,
                    "processed_data_path": processed_media_path
                })
                logger.info(f"Communication {comm_id} status updated to '{update_status}'.")

                # Publish to next stage if a topic is determined
                if next_topic:
                    await event_producer.publish(next_topic, {
                        "event_type": "MEDIA_FOR_ANALYSIS" if comm_type in [COMM_TYPE_VIDEO, COMM_TYPE_VOICE, COMM_TYPE_IMAGE] else "TEXT_FOR_ANALYSIS",
                        "communication_id": comm_id,
                        "comm_type": comm_type,
                        "media_path": processed_media_path, # This is the path the authenticators will use
                        "metadata": metadata # Pass along any relevant metadata, including test_deepfake_marker
                    }, key=comm_id)
                    logger.info(f"Published communication {comm_id} to '{next_topic}' for further analysis.")

        except (MediaProcessingError, DatabaseError, EventBusError) as e:
            error_reason = str(e)
            update_status = STATUS_ERROR
            logger.error(f"Error during preprocessing for communication {comm_id}: {e}", exc_info=True)
            # Attempt to update DB with error status
            try:
                async for session in get_session():
                    await update_ingested_message(session, comm_id, {
                        "status": STATUS_ERROR,
                        "deepfake_fusion_details": json.dumps({"error": error_reason, "stage": "preprocessor"})
                    })
            except Exception as db_e:
                logger.critical(f"Failed to update DB with ERROR status for {comm_id} after preprocessor failure: {db_e}", exc_info=True)
        except Exception as e:
            error_reason = f"Unhandled error: {type(e).__name__} - {e}"
            update_status = STATUS_ERROR
            logger.critical(f"Unhandled error in preprocessor for communication {comm_id}: {e}", exc_info=True)
            # Attempt to update DB with error status
            try:
                async for session in get_session():
                    await update_ingested_message(session, comm_id, {
                        "status": STATUS_ERROR,
                        "deepfake_fusion_details": json.dumps({"error": error_reason, "stage": "preprocessor"})
                    })
            except Exception as db_e:
                logger.critical(f"Failed to update DB with ERROR status for {comm_id} after unhandled preprocessor failure: {db_e}", exc_info=True)


    async def start(self):
        logger.info("Preprocessor started, listening for raw_communications...")
        self.consumer = KafkaConsumer(TOPIC_RAW_COMMUNICATIONS,
                                      group_id="preprocessor_group",
                                      callback_func=self.preprocess_communication)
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
                logger.info("Preprocessor consumer task cancelled.")
        logger.info("Preprocessor stopped.")


async def main():
    preprocessor = None
    try:
        preprocessor = Preprocessor()
        await preprocessor.start()
    except EventBusError as e:
        logger.critical(f"Preprocessor could not start due to event bus error: {e}", exc_info=True)
        if preprocessor:
            await preprocessor.stop()
    except Exception as e:
        logger.error(f"Preprocessor crashed unexpectedly: {e}", exc_info=True)
        if preprocessor:
            await preprocessor.stop()

async def handle_raw_communication(message: dict):
    """
    Handler function for raw communication messages from Kafka.
    This is the entry point for preprocessing raw communications.
    """
    event_type = message.get("event_type")
    comm_data = message.get("data")

    if event_type not in {"NEW_COMMUNICATION_INGESTED", "NEW_COMMUNICATION_RAW"} or not comm_data:
        logger.warning(f"Preprocessor skipped unexpected event type or missing data: {message}")
        return

    comm_id = comm_data.get("communication_id")
    raw_data_path = comm_data.get("raw_data_path")
    comm_type = comm_data.get("comm_type")
    metadata = comm_data.get("metadata", {})

    if not comm_id or not comm_type:
        logger.error(f"Missing essential fields in raw communication message: {message}. Skipping.")
        return

    logger.info(f"Preprocessor received communication ID: {comm_id}, Type: {comm_type}")

    processed_media_path = None
    update_status = STATUS_PREPROCESSED
    error_reason = None
    next_topic = None

    try:
        async for session in get_session():
            record = await get_ingested_message(session, comm_id)
            if not record:
                logger.error(f"Communication record {comm_id} not found in DB for preprocessing. Skipping.")
                raise DatabaseError(f"Record {comm_id} not found.")

            # Example of content-type specific preprocessing
            if comm_type in [COMM_TYPE_VIDEO, COMM_TYPE_VOICE, COMM_TYPE_IMAGE]:
                if not raw_data_path:
                    raise MediaProcessingError(f"Media path missing for {comm_type} communication: {comm_id}")
                processed_media_path = await Preprocessor()._move_media_to_processed_storage(raw_data_path, comm_id)
                next_topic = TOPIC_PROCESSED_MEDIA_COMMUNICATIONS
            elif comm_type in [COMM_TYPE_EMAIL, COMM_TYPE_CHAT, COMM_TYPE_DOCUMENT]:
                processed_media_path = raw_data_path
                next_topic = TOPIC_ANALYSIS_RESULTS
                logger.info(f"Text-based communication {comm_id} (Type: {comm_type}) preprocessed. No media movement needed.")
            else:
                logger.warning(f"Unsupported communication type '{comm_type}' for ID: {comm_id}. Marking as preprocessed but no further routing.")
                next_topic = None

            # Update DB record with processed_data_path and new status
            await update_ingested_message(session, comm_id, {
                "status": update_status,
                "processed_data_path": processed_media_path
            })
            logger.info(f"Communication {comm_id} status updated to '{update_status}'.")

            # Publish to next stage if a topic is determined
            if next_topic:
                await event_producer.publish(next_topic, {
                    "event_type": "MEDIA_FOR_ANALYSIS" if comm_type in [COMM_TYPE_VIDEO, COMM_TYPE_VOICE, COMM_TYPE_IMAGE] else "TEXT_FOR_ANALYSIS",
                    "communication_id": comm_id,
                    "comm_type": comm_type,
                    "media_path": processed_media_path,
                    "metadata": metadata
                }, key=comm_id.encode())
                logger.info(f"Published communication {comm_id} to '{next_topic}' for further analysis.")

    except (MediaProcessingError, DatabaseError, EventBusError) as e:
        error_reason = str(e)
        update_status = STATUS_ERROR
        logger.error(f"Error during preprocessing for communication {comm_id}: {e}", exc_info=True)
        try:
            async for session in get_session():
                await update_ingested_message(session, comm_id, {
                    "status": STATUS_ERROR,
                    "fusion_details": json.dumps({"error": error_reason, "stage": "preprocessor"})
                })
        except Exception as db_e:
            logger.critical(f"Failed to update DB with ERROR status for {comm_id} after preprocessor failure: {db_e}", exc_info=True)
    except Exception as e:
        error_reason = f"Unhandled error: {type(e).__name__} - {e}"
        update_status = STATUS_ERROR
        logger.critical(f"Unhandled error in preprocessor for communication {comm_id}: {e}", exc_info=True)
        try:
            async for session in get_session():
                await update_ingested_message(session, comm_id, {
                    "status": STATUS_ERROR,
                    "fusion_details": json.dumps({"error": error_reason, "stage": "preprocessor"})
                })
        except Exception as db_e:
            logger.critical(f"Failed to update DB with ERROR status for {comm_id} after unhandled preprocessor failure: {db_e}", exc_info=True)

if __name__ == "__main__":
    # To run this for testing:
    # 1. Start Kafka and PostgreSQL (docker-compose up -d)
    # 2. Run src/database/connection_manager.py (e.g., `python -c "import asyncio; from src.database.connection_manager import init_db; asyncio.run(init_db())"`)
    #    to ensure tables are created/updated.
    # 3. Create dummy raw files in `data/raw_media` (e.g., `data/raw_media/test_image.jpg`).
    # 4. Use `src/module1_ingestion/voice_video_ingestor.py` to push messages to `raw_communications` topic.
    #    (e.g., from an interactive python session or by running its `if __name__ == "__main__":` block).
    # 5. Then run this script:
    #    python -m src.module1_ingestion.preprocessor
    asyncio.run(main())
