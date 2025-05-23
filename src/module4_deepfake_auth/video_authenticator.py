import os
import cv2 # OpenCV for video processing
import numpy as np
import json
import asyncio # For async operations

# Import custom modules
from src.utils.logger import get_logger
from src.event_bus.consumer import KafkaConsumer
from src.event_bus.producer import kafka_producer
from src.database.connection_manager import get_session
from src.database.crud_operations import update_ingested_message
from src.utils.constants import TOPIC_PROCESSED_MEDIA_COMMUNICATIONS, TOPIC_DEEPFAKE_AUTH_RESULTS
from src.utils.exceptions import MediaProcessingError, DatabaseError, EventBusError, ModelLoadingError

logger = get_logger(__name__)

class VideoAuthenticator:
    # Constants for OpenCV face detector models
    OPENCV_FACE_DETECTOR_PROTOTXT = "models/opencv_face_detector/deploy.prototxt"
    OPENCV_FACE_DETECTOR_CAFFEMODEL = "models/opencv_face_detector/res10_300x300_ssd_iter_140000.caffemodel"

    def __init__(self, model_path: str = "models/deepfake_detectors/video_detector.pth"):
        self.model_path = model_path
        self.deepfake_video_model = None # Placeholder for deepfake video model

        # --- Placeholder for Deepfake Video Detection Model ---
        # This is highly complex. It would involve models that analyze temporal consistency
        # and facial dynamics across frames (e.g., LSTMs, Transformers, or specialized 3D CNNs).
        # Models from FaceForensics++, DFDC challenges are examples.
        # Example:
        # try:
        #     import torch
        #     self.deepfake_video_model = torch.load(self.model_path)
        #     self.deepfake_video_model.eval()
        #     logger.info(f"Deepfake video detection model loaded from {self.model_path}")
        # except ImportError:
        #     logger.warning("PyTorch not installed. Video model loading skipped. Using dummy logic.")
        # except Exception as e:
        #     logger.error(f"Failed to load deepfake video model from {self.model_path}: {e}")
        #     # raise ModelLoadingError(f"Failed to load deepfake video model: {self.model_path}", original_exception=e)

        # For face detection in video frames (reusing from image_authenticator concept)
        if not os.path.exists(self.OPENCV_FACE_DETECTOR_PROTOTXT) or not os.path.exists(self.OPENCV_FACE_DETECTOR_CAFFEMODEL):
            logger.error(f"OpenCV face detector models not found for video processing. Please download '{self.OPENCV_FACE_DETECTOR_PROTOTXT}' and '{self.OPENCV_FACE_DETECTOR_CAFFEMODEL}' into 'models/opencv_face_detector/'.")
            self.face_detector = None
            raise ModelLoadingError("OpenCV face detector models missing for video.")
        else:
            try:
                self.face_detector = cv2.dnn.readNetFromCaffe(self.OPENCV_FACE_DETECTOR_PROTOTXT, self.OPENCV_FACE_DETECTOR_CAFFEMODEL)
                logger.info("OpenCV face detector loaded for video frames.")
            except Exception as e:
                logger.error(f"Failed to load OpenCV face detector for video: {e}", exc_info=True)
                self.face_detector = None
                raise ModelLoadingError("Failed to load OpenCV face detector for video.", original_exception=e)

        self.consumer: KafkaConsumer = None
        self.consumer_task: asyncio.Task = None
        logger.info("VideoAuthenticator initialized.")

    async def _load_video_from_path(self, media_path: str):
        """
        Loads video from a given path. Returns an OpenCV VideoCapture object.
        """
        if not os.path.exists(media_path):
            logger.error(f"Video file not found at simulated path: {media_path}")
            raise MediaProcessingError(f"Video file not found: {media_path}")
        try:
            # VideoCapture can block, run in a thread pool
            cap = await asyncio.to_thread(cv2.VideoCapture, media_path)
            if not cap.isOpened():
                raise MediaProcessingError(f"Could not open video file {media_path}")
            return cap
        except Exception as e:
            logger.error(f"Failed to load video from {media_path}: {e}", exc_info=True)
            raise MediaProcessingError(f"Failed to load video from {media_path}", original_exception=e)

    async def _extract_frames_and_features(self, video_path: str, max_frames: int = 30):
        """
        Extracts frames and performs basic feature extraction (e.g., faces, motion).
        For deepfake detection, you'd feed these into a specialized model.
        """
        cap = None
        frames = []
        face_detections_per_frame = []
        try:
            cap = await self._load_video_from_path(video_path)
            if cap is None:
                return [], [] # No frames, no features

            frame_count = 0
            while True:
                # read() can block, so run in a thread pool
                ret, frame = await asyncio.to_thread(cap.read)
                if not ret or frame_count >= max_frames:
                    break
                # Resize frame for faster processing if needed, but keep aspect ratio
                # frame = cv2.resize(frame, (width, height))

                # Detect faces in the current frame
                faces_in_frame = []
                if self.face_detector:
                    (h, w) = frame.shape[:2]
                    blob = await asyncio.to_thread(cv2.dnn.blobFromImage, cv2.resize(frame, (300, 300)), 1.0, (300, 300), (104.0, 177.0, 123.0))
                    self.face_detector.setInput(blob)
                    detections = await asyncio.to_thread(self.face_detector.forward)
                    for i in range(0, detections.shape[2]):
                        confidence = detections[0, 0, i, 2]
                        if confidence > 0.5:
                            box = detections[0, 0, i, 3:7] * np.array([w, h, w, h])
                            faces_in_frame.append(box.astype("int").tolist()) # Store bounding box
                face_detections_per_frame.append(faces_in_frame)
                frames.append(frame) # Keep frames if needed for model input

                frame_count += 1
            logger.info(f"Extracted {len(frames)} frames from video {video_path}.")
            return frames, face_detections_per_frame
        except Exception as e:
            logger.error(f"Error extracting frames and features from video {video_path}: {e}", exc_info=True)
            raise MediaProcessingError(f"Failed to extract frames from {video_path}", original_exception=e)
        finally:
            if cap:
                await asyncio.to_thread(cap.release)

    async def _analyze_for_deepfake_video(self, frames: list, face_detections: list):
        """
        Placeholder for actual deepfake video detection logic.
        This is where your trained deep learning model analyzes temporal patterns.
        """
        fake_score = 0.0
        detected_artifacts = []

        if not frames:
            return 0.0, ["no_video_frames"]

        # --- Integrate Actual Deepfake Video Model Here ---
        # if self.deepfake_video_model:
        #     # Preprocess frames (e.g., optical flow, normalize, convert to tensor)
        #     # input_tensor = preprocess_video(frames)
        #     # with torch.no_grad():
        #     #     output = self.deepfake_video_model(input_tensor)
        #     #     fake_score = torch.sigmoid(output).item() # Assuming binary classification output
        #     # if fake_score > 0.5:
        #     #     detected_artifacts.append("model_detected_deepfake_video")
        #     pass # Replace with actual model inference

        # --- Dummy/Heuristic-based Simulation for Demonstration ---
        try:
            # Simulate detection based on simple heuristics or random chance
            num_frames = len(frames)
            num_frames_with_faces = sum(1 for f_list in face_detections if f_list)

            if num_frames > 0 and num_frames_with_faces / num_frames < 0.5:
                fake_score += 0.2
                detected_artifacts.append("inconsistent_face_presence")

            # Simulate detecting lack of natural blinking (very simplified)
            # In a real model, this would be a sophisticated eye-blink detector.
            if np.random.rand() < 0.2: # 20% chance of "perfect" blinking (or lack thereof)
                fake_score += 0.3
                detected_artifacts.append("unnatural_blinking_pattern")

            # Simulate detecting light/shadow inconsistencies (random for now)
            if np.random.rand() > 0.85: # 15% chance
                fake_score += 0.25
                detected_artifacts.append("light_shadow_inconsistencies")

            # Example of a hardcoded "fake" marker for testing specific inputs
            if hasattr(self, 'test_deepfake_marker') and self.test_deepfake_marker:
                 fake_score = 0.99
                 detected_artifacts.append("simulated_perfect_deepfake_video_match")

            fake_score = min(1.0, fake_score)
        except Exception as e:
            logger.error(f"Error during video deepfake analysis: {e}", exc_info=True)
            detected_artifacts.append("video_analysis_failed")
            fake_score = 0.0
        return fake_score, detected_artifacts

    async def authenticate_video(self, message: dict):
        """Main method to authenticate a video communication."""
        event_type = message.get("event_type")
        comm_data = message.get("data")

        # Only process messages that are specifically for video analysis
        if event_type != "MEDIA_FOR_ANALYSIS" or not comm_data or comm_data.get("comm_type") != "video":
            logger.debug(f"VideoAuthenticator skipped event (not video or wrong type): {event_type}")
            return

        comm_id = comm_data.get("communication_id")
        media_path = comm_data.get("media_path")
        self.test_deepfake_marker = comm_data.get("metadata", {}).get("test_deepfake_marker", False)

        if not media_path:
            logger.error(f"Missing 'media_path' for video communication ID: {comm_id}. Skipping.")
            await self._publish_results(comm_id, 0.0, ["missing_media_path"], {"reason": "no_media_path"})
            return

        logger.info(f"VideoAuthenticator processing video from: {media_path} (ID: {comm_id})")

        frames = []
        face_detections = []
        video_fake_score = 0.0
        detected_artifacts = []
        processing_details = {"processed_video_path": media_path}

        try:
            frames, face_detections = await self._extract_frames_and_features(media_path)
            processing_details["num_frames_analyzed"] = len(frames)

            if not frames:
                detected_artifacts.append("no_frames_extracted")
            else:
                video_fake_score, detected_artifacts = await self._analyze_for_deepfake_video(frames, face_detections)

        except MediaProcessingError as e:
            logger.error(f"Media processing failed for video {comm_id}: {e}", exc_info=True)
            detected_artifacts = ["video_processing_failed"]
            processing_details["reason"] = str(e)
        except Exception as e:
            logger.error(f"An unexpected error occurred during video authentication for {comm_id}: {e}", exc_info=True)
            detected_artifacts = ["unexpected_error"]
            processing_details["reason"] = str(e)
        finally:
            await self._publish_results(
                comm_id,
                video_fake_score,
                detected_artifacts,
                processing_details
            )

    async def _publish_results(self, comm_id: str, score: float, artifacts: list, details: dict):
        """Helper to update DB and publish results to event bus."""
        try:
            async for session in get_session():
                await update_ingested_message(
                    session,
                    comm_id,
                    {
                        "video_deepfake_score": score,
                        "video_deepfake_artifacts": json.dumps(artifacts),
                        "video_deepfake_details": json.dumps(details)
                    }
                )
                logger.info(f"Communication {comm_id} - Video Deepfake Score: {score:.4f}, Artifacts: {artifacts} (DB updated)")
        except Exception as e:
            logger.error(f"Database update failed for video deepfake results for {comm_id}: {e}", exc_info=True)
            raise DatabaseError(f"Failed to update DB for video deepfake results: {comm_id}", original_exception=e)

        try:
            await kafka_producer.publish(TOPIC_DEEPFAKE_AUTH_RESULTS, {
                "event_type": "DEEPFAKE_AUTHENTICATION_COMPLETED",
                "communication_id": comm_id,
                "media_type": "video",
                "video_deepfake_score": score,
                "detected_artifacts": artifacts
            }, key=comm_id)
            logger.info(f"Published video deepfake results for {comm_id} to {TOPIC_DEEPFAKE_AUTH_RESULTS}")
        except Exception as e:
            logger.error(f"Failed to publish video deepfake results for {comm_id} to Kafka: {e}", exc_info=True)
            raise EventBusError(f"Failed to publish video deepfake results: {comm_id}", original_exception=e)

    async def start(self):
        logger.info("VideoAuthenticator started, listening for processed_media_communications...")
        self.consumer = KafkaConsumer(TOPIC_PROCESSED_MEDIA_COMMUNICATIONS,
                                      group_id="video_authenticator_group",
                                      callback_func=self.authenticate_video)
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
                logger.info("VideoAuthenticator consumer task cancelled.")
        logger.info("VideoAuthenticator stopped.")

async def main():
    authenticator = None
    try:
        authenticator = VideoAuthenticator()
        await authenticator.start()
    except ModelLoadingError as e:
        logger.critical(f"VideoAuthenticator could not start due to model loading error: {e}")
        if authenticator:
            await authenticator.stop()
    except Exception as e:
        logger.error(f"VideoAuthenticator crashed unexpectedly: {e}", exc_info=True)
        if authenticator:
            await authenticator.stop()

if __name__ == "__main__":
    # To run this for testing:
    # 1. Start Kafka and PostgreSQL (docker-compose up -d)
    # 2. Ensure DB schema is updated with video_deepfake_score etc.
    # 3. Create a dummy video file, e.g., 'data/test_video.mp4'.
    #    (A short clip from YouTube or a personal video)
    # 4. Modify src/module1_ingestion/voice_video_ingestor.py to ingest this video.
    #    (e.g., call ingestor.ingest_file("data/test_video.mp4", "video", "sender@example.com", "recipient@example.com"))
    # 5. Run src/module1_ingestion/preprocessor.py
    # 6. Then run this script:
    #    python -m src.module4_deepfake_auth.video_authenticator
    asyncio.run(main())
