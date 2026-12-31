import os
import librosa # For audio feature extraction
import soundfile as sf # To read and write audio files
import numpy as np
import json
import asyncio # For async operations
from typing import Optional

# Import custom modules
from src.utils.logger import get_logger
from src.event_bus.consumer import KafkaConsumer
from src.event_bus.producer import event_producer
from src.database.connection_manager import get_session
from src.database.crud_operations import update_ingested_message
from src.utils.constants import (
    TOPIC_PROCESSED_MEDIA_COMMUNICATIONS,
    TOPIC_DEEPFAKE_AUTH_RESULTS,
    COMM_TYPE_VOICE,
    COMM_TYPE_VIDEO,
)
from src.utils.exceptions import MediaProcessingError, DatabaseError, EventBusError, ModelLoadingError

logger = get_logger(__name__)

class VoiceAuthenticator:
    def __init__(self, model_path: str = "models/deepfake_detectors/voice_detector.pth"):
        self.model_path = model_path
        self.deepfake_voice_model = None # Placeholder for actual deepfake voice model

        # --- Placeholder for Deepfake Voice Detection Model ---
        # This would be a specialized model trained on datasets for voice anti-spoofing (e.g., ASVspoof challenges).
        # It typically analyzes acoustic features for unnatural patterns or digital artifacts.
        # Example:
        # try:
        #     import torch
        #     self.deepfake_voice_model = torch.load(self.model_path)
        #     self.deepfake_voice_model.eval()
        #     logger.info(f"Deepfake voice detection model loaded from {self.model_path}")
        # except ImportError:
        #     logger.warning("PyTorch not installed. Voice model loading skipped. Using dummy logic.")
        # except Exception as e:
        #     logger.error(f"Failed to load deepfake voice model from {self.model_path}: {e}")
        #     # In a real scenario, you might want to raise ModelLoadingError here
        #     # raise ModelLoadingError(f"Failed to load deepfake voice model: {self.model_path}", original_exception=e)

        self.consumer: KafkaConsumer = None
        self.consumer_task: asyncio.Task = None
        logger.info("VoiceAuthenticator initialized.")

    async def _load_audio_from_path(self, media_path: str):
        """
        Loads audio from a given path (simulated S3/Blob storage download).
        Supports various formats that librosa can handle.
        """
        if not os.path.exists(media_path):
            logger.error(f"Audio file not found at simulated path: {media_path}")
            raise MediaProcessingError(f"Audio file not found: {media_path}")
        try:
            # librosa.load returns audio time series and sampling rate
            # Running in a thread pool to avoid blocking the event loop
            audio_data, sr = await asyncio.to_thread(librosa.load, media_path, sr=None)
            if audio_data is None or sr == 0 or audio_data.size == 0:
                raise MediaProcessingError(f"Librosa could not read audio file or it's empty: {media_path}")
            return audio_data, sr
        except Exception as e:
            logger.error(f"Error loading audio from {media_path}: {e}", exc_info=True)
            raise MediaProcessingError(f"Failed to load audio from {media_path}", original_exception=e)

    async def _extract_voice_features(self, audio_data: np.array, sr: int):
        """
        Extracts relevant acoustic features for deepfake voice detection.
        Common features include MFCCs, pitch, energy, zero-crossing rate.
        """
        if audio_data is None or sr == 0 or audio_data.size == 0:
            logger.warning("No audio data or sample rate to extract features.")
            return {}

        features = {}
        try:
            # Running computationally intensive parts in a thread pool
            mfccs = await asyncio.to_thread(librosa.feature.mfcc, y=audio_data, sr=sr, n_mfcc=40)
            features['mfcc_mean'] = np.mean(mfccs, axis=1).tolist()
            features['mfcc_std'] = np.std(mfccs, axis=1).tolist()

            pitches, magnitudes = await asyncio.to_thread(librosa.piptrack, y=audio_data, sr=sr)
            if pitches.size > 0:
                features['pitch_mean'] = np.mean(pitches[pitches > 0]).item() if np.any(pitches > 0) else 0.0
                features['pitch_std'] = np.std(pitches[pitches > 0]).item() if np.any(pitches > 0) else 0.0
            else:
                features['pitch_mean'] = 0.0
                features['pitch_std'] = 0.0

            rms = await asyncio.to_thread(librosa.feature.rms, y=audio_data)
            features['energy_mean'] = np.mean(rms).item()
            features['energy_std'] = np.std(rms).item()
        except Exception as e:
            logger.error(f"Error extracting voice features: {e}", exc_info=True)
            raise MediaProcessingError("Failed to extract voice features", original_exception=e)

        return features

    async def _analyze_for_deepfake_voice(self, features: dict):
        """
        Placeholder for actual deepfake voice detection logic.
        This is where your trained deep learning model would analyze the features.
        """
        fake_score = 0.0
        detected_artifacts = []

        if not features:
            return 0.0, ["no_audio_features"]

        # --- Integrate Actual Deepfake Voice Model Here ---
        # if self.deepfake_voice_model:
        #     # Preprocess features (e.g., standardize, convert to tensor)
        #     # input_tensor = preprocess_features(features)
        #     # with torch.no_grad():
        #     #     output = self.deepfake_voice_model(input_tensor)
        #     #     fake_score = torch.sigmoid(output).item() # Assuming binary classification output
        #     # if fake_score > 0.5:
        #     #     detected_artifacts.append("model_detected_deepfake_voice")
        #     pass # Replace with actual model inference

        # --- Dummy/Heuristic-based Simulation for Demonstration ---
        # Simulate detection based on statistical properties or random chance
        # e.g., unnaturally perfect pitch or constant energy might be a red flag
        if 'pitch_std' in features and features['pitch_std'] is not None and features['pitch_std'] < 5.0 and features['pitch_mean'] > 0: # Very low pitch variation
            fake_score += 0.3
            detected_artifacts.append("unnaturally_stable_pitch")

        if 'mfcc_std' in features and features['mfcc_std'] is not None and np.mean(features['mfcc_std']) < 0.01: # Very low MFCC variation
            fake_score += 0.2
            detected_artifacts.append("lack_of_natural_mfcc_variation")

        if np.random.rand() > 0.8: # 20% chance of random artifact detection
            fake_score += 0.15
            detected_artifacts.append("subtle_digital_artifact_noise")

        # Example of a hardcoded "fake" marker for testing specific inputs
        if hasattr(self, 'test_deepfake_marker') and self.test_deepfake_marker:
             fake_score = 0.97
             detected_artifacts.append("simulated_perfect_deepfake_voice_match")

        fake_score = min(1.0, fake_score)
        return fake_score, detected_artifacts

    async def authenticate_voice(self, message: dict):
        """Main method to authenticate a voice communication."""
        event_type = message.get("event_type")
        comm_data = message.get("data")

        # Process voice communications and video communications that may contain an audio track.
        comm_type = comm_data.get("comm_type") if comm_data else None
        if event_type != "MEDIA_FOR_ANALYSIS" or not comm_data or comm_type not in {COMM_TYPE_VOICE, COMM_TYPE_VIDEO}:
            logger.debug(f"VoiceAuthenticator skipped event (unsupported type): {event_type}")
            return

        comm_id = comm_data.get("communication_id")
        media_path = comm_data.get("media_path")
        self.test_deepfake_marker = comm_data.get("metadata", {}).get("test_deepfake_marker", False)


        if not media_path:
            logger.error(f"Missing 'media_path' for voice communication ID: {comm_id}. Skipping.")
            await self._publish_results(comm_id, None, ["missing_media_path"], {
                "reason": "no_media_path",
                "available": False
            })
            return

        logger.info(f"VoiceAuthenticator processing voice from: {media_path} (ID: {comm_id})")

        audio_data = None
        sr = 0
        features = {}
        voice_fake_score = None
        detected_artifacts = []
        audio_duration_sec = 0.0
        processing_details = {"processed_audio_path": media_path, "available": True}

        try:
            audio_data, sr = await self._load_audio_from_path(media_path)
            processing_details["audio_sampling_rate"] = sr
            audio_duration_sec = await asyncio.to_thread(librosa.get_duration, y=audio_data, sr=sr)
            processing_details["audio_duration_sec"] = audio_duration_sec

            features = await self._extract_voice_features(audio_data, sr)
            voice_fake_score, detected_artifacts = await self._analyze_for_deepfake_voice(features)

        except MediaProcessingError as e:
            logger.error(f"Media processing failed for voice {comm_id}: {e}", exc_info=True)
            detected_artifacts = ["audio_processing_failed"]
            processing_details["reason"] = str(e)
            processing_details["available"] = False
        except Exception as e:
            logger.error(f"An unexpected error occurred during voice authentication for {comm_id}: {e}", exc_info=True)
            detected_artifacts = ["unexpected_error"]
            processing_details["reason"] = str(e)
            processing_details["available"] = False
        finally:
            await self._publish_results(
                comm_id,
                voice_fake_score,
                detected_artifacts,
                processing_details
            )

    async def _publish_results(self, comm_id: str, score: Optional[float], artifacts: list, details: dict):
        """Helper to update DB and publish results to event bus."""
        try:
            async for session in get_session():
                await update_ingested_message(
                    session,
                    comm_id,
                    {
                        "voice_deepfake_score": score,
                        "voice_deepfake_artifacts": json.dumps(artifacts),
                        "voice_deepfake_details": json.dumps(details)
                    }
                )
                logger.info(f"Communication {comm_id} - Voice Deepfake Score: {score}, Artifacts: {artifacts} (DB updated)")
        except Exception as e:
            logger.error(f"Database update failed for voice deepfake results for {comm_id}: {e}", exc_info=True)
            raise DatabaseError(f"Failed to update DB for voice deepfake results: {comm_id}", original_exception=e)

        try:
            await event_producer.publish(TOPIC_DEEPFAKE_AUTH_RESULTS, {
                "event_type": "DEEPFAKE_AUTHENTICATION_COMPLETED",
                "communication_id": comm_id,
                "media_type": "voice",
                "voice_deepfake_score": score,
                "detected_artifacts": artifacts,
                "details": details,
                "modality_available": details.get("available", True)
            }, key=comm_id)
            logger.info(f"Published voice deepfake results for {comm_id} to {TOPIC_DEEPFAKE_AUTH_RESULTS}")
        except Exception as e:
            logger.error(f"Failed to publish voice deepfake results for {comm_id} to Kafka: {e}", exc_info=True)
            raise EventBusError(f"Failed to publish voice deepfake results: {comm_id}", original_exception=e)


    async def start(self):
        logger.info("VoiceAuthenticator started, listening for processed_media_communications...")
        self.consumer = KafkaConsumer(TOPIC_PROCESSED_MEDIA_COMMUNICATIONS,
                                      group_id="voice_authenticator_group",
                                      callback_func=self.authenticate_voice)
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
                logger.info("VoiceAuthenticator consumer task cancelled.")
        logger.info("VoiceAuthenticator stopped.")

async def main():
    authenticator = None
    try:
        authenticator = VoiceAuthenticator()
        await authenticator.start()
    except ModelLoadingError as e:
        logger.critical(f"VoiceAuthenticator could not start due to model loading error: {e}")
        if authenticator:
            await authenticator.stop()
    except Exception as e:
        logger.error(f"VoiceAuthenticator crashed unexpectedly: {e}", exc_info=True)
        if authenticator:
            await authenticator.stop()

if __name__ == "__main__":
    # To run this for testing:
    # 1. Start Kafka and PostgreSQL (docker-compose up -d)
    # 2. Ensure DB schema is updated with voice_deepfake_score etc. (from src/database/models.py)
    # 3. Create a dummy audio file, e.g., 'data/test_voice.wav'.
    #    (You can record a short audio using your phone or online tools.)
    # 4. Modify src/module1_ingestion/voice_video_ingestor.py to ingest this audio.
    #    (e.g., call ingestor.ingest_file("data/test_voice.wav", "voice", "sender@example.com", "recipient@example.com"))
    # 5. Run src/module1_ingestion/preprocessor.py
    # 6. Then run this script:
    #    python -m src.module4_deepfake_auth.voice_authenticator
    asyncio.run(main())
