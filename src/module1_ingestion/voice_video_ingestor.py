# src/module1_ingestion/voice_video_ingestor.py
from src.utils.logger import get_logger
from src.event_bus.producer import event_producer # Import the instance
from src.utils.constants import TOPIC_INGESTION
from src.utils.exceptions import EventBusError, IngestionError
from datetime import datetime
import base64
import hashlib
import os
import asyncio

logger = get_logger(__name__)

class VoiceVideoIngestor:
    def __init__(self):
        logger.info("VoiceVideoIngestor initialized. (File ingestion placeholder)")

    def _generate_communication_id(self, comm_type, sender, recipient, file_name, timestamp):
        hash_input = f"{comm_type}-{sender}-{recipient}-{file_name}-{timestamp}"
        return hashlib.sha256(hash_input.encode()).hexdigest()

    async def ingest_file(self, file_path: str, comm_type: str, sender: str, recipient: str):
        """Ingests a local voice/video file and publishes metadata to event bus asynchronously."""
        if not os.path.exists(file_path):
            error_msg = f"File not found: {file_path}"
            logger.error(error_msg)
            raise IngestionError(message=error_msg, source_type=comm_type)

        file_name = os.path.basename(file_path)
        timestamp = datetime.utcnow().isoformat()
        comm_id = self._generate_communication_id(comm_type, sender, recipient, file_name, timestamp)

        # In a real system, you'd upload this to an object storage (S3, Blob Storage)
        # and store the path. For now, we'll simulate the path.
        # Ensure your Docker environment or local system has access to this path if used downstream.
        simulated_storage_path = f"s3://ase-defense-raw/{comm_type}/{comm_id}/{file_name}"

        file_data = {
            "communication_id": comm_id,
            "comm_type": comm_type, # 'voice' or 'video'
            "sender": sender,
            "sender_id": sender,
            "recipient": recipient,
            "recipient_id": recipient,
            "timestamp": timestamp,
            "file_name": file_name,
            "file_size": os.path.getsize(file_path),
            "file_type": os.path.splitext(file_name)[1].lstrip('.'),
            "raw_data_path": simulated_storage_path, # Path where the actual file is stored
            # For a real-time stream, you'd buffer chunks and publish
            # references to those chunks or process them directly.
        }

        try:
            await event_producer.publish(TOPIC_INGESTION, {
                "event_type": "NEW_COMMUNICATION_RAW",
                "data": file_data
            }, key=comm_id) # Add a key for message ordering/partitioning
            logger.info(f"Published simulated {comm_type} file '{file_name}' (ID: {comm_id}) to '{TOPIC_INGESTION}' queue.")
        except EventBusError as e:
            logger.error(f"Failed to publish {comm_type} file {file_name} to event bus: {e}")
            raise IngestionError(message=f"Event bus failure for {comm_type} ingestion.", original_exception=e)
        except Exception as e:
            logger.error(f"An unexpected error occurred while publishing {comm_type} file {file_name}: {e}", exc_info=True)
            raise IngestionError(message=f"Unexpected error during {comm_type} ingestion.", original_exception=e)

    async def process_realtime_stream(self, stream_data_chunk: bytes, comm_type: str, sender: str, recipient: str):
        """
        Placeholder for real-time stream processing.
        This would involve buffering, potentially immediate basic checks,
        and then passing chunks to a real-time preprocessor/analyzer via event bus.
        """
        logger.warning(f"Real-time stream processing is a complex feature. Chunk received ({len(stream_data_chunk)} bytes).")
        # Example: Generate a temp ID and publish chunk
        temp_comm_id = hashlib.sha256(os.urandom(16)).hexdigest() # Simple random ID
        stream_data = {
            "communication_id": temp_comm_id,
            "comm_type": comm_type,
            "sender": sender,
            "recipient": recipient,
            "timestamp": datetime.utcnow().isoformat(),
            "chunk_size": len(stream_data_chunk),
            "chunk_data_base64": base64.b64encode(stream_data_chunk).decode('utf-8') # Or store to temp storage
        }
        try:
            await event_producer.publish(TOPIC_INGESTION, {
                "event_type": "NEW_COMMUNICATION_STREAM_CHUNK",
                "data": stream_data
            }, key=temp_comm_id)
            logger.debug(f"Published real-time {comm_type} stream chunk (ID: {temp_comm_id}).")
        except EventBusError as e:
            logger.error(f"Failed to publish stream chunk to event bus: {e}")
            raise IngestionError(message=f"Event bus failure for {comm_type} stream ingestion.", original_exception=e)

if __name__ == "__main__":
    # Example usage for testing voice_video_ingestor
    async def main():
        ingestor = VoiceVideoIngestor()
        # Ensure the producer is connected if you run this standalone
        await event_producer.connect()

        # Create a dummy file for testing
        dummy_file_path = "test_audio.wav"
        with open(dummy_file_path, "wb") as f:
            f.write(b"RIFF\x00\x00\x00\x00WAVEfmt \x10\x00\x00\x00\x01\x00\x01\x00\x44\xac\x00\x00\x88\x58\x01\x00\x02\x00\x10\x00data\x00\x00\x00\x00") # A very small valid WAV header

        try:
            logger.info(f"Ingesting dummy file: {dummy_file_path}")
            await ingestor.ingest_file(dummy_file_path, "voice", "caller@example.com", "receiver@example.com")
            logger.info("Dummy file ingestion complete.")

            # Simulate a stream chunk
            await ingestor.process_realtime_stream(b"audio_chunk_data", "voice", "streamer@example.com", "listener@example.com")
            logger.info("Simulated stream chunk processed.")

        except IngestionError as e:
            logger.error(f"Ingestion error: {e}")
        except Exception as e:
            logger.error(f"An unexpected error occurred during test: {e}", exc_info=True)
        finally:
            await event_producer.disconnect()
            if os.path.exists(dummy_file_path):
                os.remove(dummy_file_path)
                logger.info(f"Cleaned up dummy file: {dummy_file_path}")

    asyncio.run(main())
