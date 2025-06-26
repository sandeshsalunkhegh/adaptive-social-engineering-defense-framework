import os
import cv2 # OpenCV for image processing
import numpy as np
import json
import asyncio # For async operations

# Import custom modules
from src.utils.logger import get_logger
from src.event_bus.consumer import KafkaConsumer
from src.event_bus.producer import event_producer
from src.database.connection_manager import get_session
from src.database.crud_operations import update_ingested_message
from src.utils.constants import TOPIC_PROCESSED_MEDIA_COMMUNICATIONS, TOPIC_DEEPFAKE_AUTH_RESULTS
from src.utils.exceptions import MediaProcessingError, DatabaseError, EventBusError, ModelLoadingError

logger = get_logger(__name__)

class ImageAuthenticator:
    # Constants for OpenCV face detector models
    OPENCV_FACE_DETECTOR_PROTOTXT = "models/opencv_face_detector/deploy.prototxt"
    OPENCV_FACE_DETECTOR_CAFFEMODEL = "models/opencv_face_detector/res10_300x300_ssd_iter_140000.caffemodel"

    def __init__(self, model_path: str = "models/deepfake_detectors/image_detector.pth"):
        self.model_path = model_path
        self.deepfake_model = None # Placeholder for actual deepfake image detection model

        # --- Placeholder for Deepfake Image Detection Model ---
        # In a real scenario, you'd load your trained PyTorch/TensorFlow deepfake detection model here.
        # Example:
        # try:
        #     import torch
        #     self.deepfake_model = torch.load(self.model_path)
        #     self.deepfake_model.eval()
        #     logger.info(f"Deepfake image detection model loaded from {self.model_path}")
        # except ImportError:
        #     logger.warning("PyTorch not installed. Deepfake model loading skipped. Using dummy logic.")
        # except Exception as e:
        #     logger.error(f"Failed to load deepfake image model from {self.model_path}: {e}")
        #     # raise ModelLoadingError(f"Failed to load deepfake image model: {self.model_path}", original_exception=e)

        # OpenCV's DNN Face Detector (required for extracting faces for analysis)
        if not os.path.exists(self.OPENCV_FACE_DETECTOR_PROTOTXT) or not os.path.exists(self.OPENCV_FACE_DETECTOR_CAFFEMODEL):
            logger.error(f"OpenCV face detector models not found. Please download '{self.OPENCV_FACE_DETECTOR_PROTOTXT}' and '{self.OPENCV_FACE_DETECTOR_CAFFEMODEL}' into 'models/opencv_face_detector/'.")
            self.face_detector = None
            raise ModelLoadingError("OpenCV face detector models missing.")
        else:
            try:
                self.face_detector = cv2.dnn.readNetFromCaffe(self.OPENCV_FACE_DETECTOR_PROTOTXT, self.OPENCV_FACE_DETECTOR_CAFFEMODEL)
                logger.info("OpenCV face detector loaded.")
            except Exception as e:
                logger.error(f"Failed to load OpenCV face detector: {e}", exc_info=True)
                self.face_detector = None
                raise ModelLoadingError("Failed to load OpenCV face detector.", original_exception=e)

        self.consumer: KafkaConsumer = None
        self.consumer_task: asyncio.Task = None
        logger.info("ImageAuthenticator initialized.")

    async def _load_image_from_path(self, media_path: str):
        """
        Loads image from a given path (simulated S3/Blob storage download).
        In a real scenario, this would involve downloading from object storage.
        """
        if not os.path.exists(media_path):
            logger.error(f"Image file not found at simulated path: {media_path}")
            raise MediaProcessingError(f"Image file not found: {media_path}")
        try:
            # cv2.imread can block, so run in a thread pool
            image = await asyncio.to_thread(cv2.imread, media_path)
            if image is None:
                raise MediaProcessingError(f"OpenCV could not read image file: {media_path}")
            return image
        except Exception as e:
            logger.error(f"Failed to load image from {media_path}: {e}", exc_info=True)
            raise MediaProcessingError(f"Failed to load image from {media_path}", original_exception=e)

    async def _detect_faces(self, image):
        """Detects faces in an image using OpenCV's DNN face detector."""
        if self.face_detector is None:
            logger.warning("Face detector not loaded. Cannot detect faces.")
            return []

        faces = []
        try:
            # Face detection can be computationally intensive, run in a thread pool
            (h, w) = image.shape[:2]
            blob = await asyncio.to_thread(cv2.dnn.blobFromImage, cv2.resize(image, (300, 300)), 1.0, (300, 300), (104.0, 177.0, 123.0))
            self.face_detector.setInput(blob)
            detections = await asyncio.to_thread(self.face_detector.forward)

            for i in range(0, detections.shape[2]):
                confidence = detections[0, 0, i, 2]
                if confidence > 0.5: # Filter out weak detections
                    box = detections[0, 0, i, 3:7] * np.array([w, h, w, h])
                    (startX, startY, endX, endY) = box.astype("int")
                    faces.append({
                        "box": (startX, startY, endX, endY),
                        "confidence": confidence
                    })
        except Exception as e:
            logger.error(f"Error during face detection: {e}", exc_info=True)
            raise MediaProcessingError("Face detection failed", original_exception=e)
        return faces

    async def _analyze_face_for_deepfake_artifacts(self, face_image: np.array):
        """
        Placeholder for actual deepfake artifact detection logic.
        This is where your trained CNN model would analyze the face.
        """
        fake_score = 0.0
        detected_artifacts = []

        if face_image is None or face_image.size == 0:
            logger.warning("Invalid face image provided for deepfake analysis.")
            return 0.0, ["invalid_face_image"]

        # --- Integrate Actual Deepfake Model Here ---
        # if self.deepfake_model:
        #     # Preprocess face_image (e.g., resize, normalize, convert to tensor)
        #     # input_tensor = preprocess_face(face_image)
        #     # with torch.no_grad():
        #     #     output = self.deepfake_model(input_tensor)
        #     #     fake_score = torch.sigmoid(output).item() # Assuming binary classification output
        #     # if fake_score > 0.5:
        #     #     detected_artifacts.append("model_detected_deepfake")
        #     pass # Replace with actual model inference

        # --- Dummy/Heuristic-based Simulation for Demonstration ---
        try:
            # Simulate a score based on a simple heuristic (e.g., unnatural smoothness, random chance)
            gray_face = await asyncio.to_thread(cv2.cvtColor, face_image, cv2.COLOR_BGR2GRAY)
            laplacian_var = await asyncio.to_thread(cv2.Laplacian, gray_face, cv2.CV_64F)
            laplacian_var = laplacian_var.var()

            # Deepfakes sometimes have unnaturally smooth skin (low variance of pixel intensity)
            if laplacian_var < 100: # Arbitrary threshold
                fake_score += 0.4
                detected_artifacts.append("unnaturally_smooth_skin")

            # Simulate detecting subtle pixel artifacts (random chance for testing)
            if np.random.rand() > 0.75: # 25% chance of this specific artifact
                fake_score += 0.2
                detected_artifacts.append("subtle_pixel_artifacts")

            # Example of a hardcoded "fake" marker for testing specific inputs
            # This would come from actual deepfake detection results
            if hasattr(self, 'test_deepfake_marker') and self.test_deepfake_marker:
                 fake_score = 0.98
                 detected_artifacts.append("simulated_perfect_deepfake_match")

            fake_score = min(1.0, fake_score) # Cap score at 1.0
        except Exception as e:
            logger.error(f"Error during deepfake artifact analysis: {e}", exc_info=True)
            detected_artifacts.append("deepfake_analysis_failed")
            fake_score = 0.0 # Reset score on failure
        return fake_score, detected_artifacts

    async def authenticate_image(self, message: dict):
        """Main method to authenticate an image communication."""
        event_type = message.get("event_type")
        comm_data = message.get("data")

        # Only process messages that are specifically for image analysis
        if event_type != "MEDIA_FOR_ANALYSIS" or not comm_data or comm_data.get("comm_type") != "image":
            logger.debug(f"ImageAuthenticator skipped event (not an image or wrong type): {event_type}")
            return

        comm_id = comm_data.get("communication_id")
        media_path = comm_data.get("media_path")
        # For testing, you can set a flag that makes the next image detected as fake
        # Example: message["data"]["metadata"]["test_deepfake_marker"] = True
        self.test_deepfake_marker = comm_data.get("metadata", {}).get("test_deepfake_marker", False)


        if not media_path:
            logger.error(f"Missing 'media_path' for image communication ID: {comm_id}. Skipping.")
            await self._publish_results(comm_id, 0.0, ["missing_media_path"], {"reason": "no_media_path"})
            return

        logger.info(f"ImageAuthenticator processing image from: {media_path} (ID: {comm_id})")

        image = None
        faces = []
        overall_fake_score = 0.0
        all_detected_artifacts = []
        num_faces_detected = 0
        processing_details = {"processed_image_path": media_path}

        try:
            image = await self._load_image_from_path(media_path)
            faces = await self._detect_faces(image)
            num_faces_detected = len(faces)
            processing_details["num_faces_detected"] = num_faces_detected

            if not faces:
                logger.info(f"No faces detected in image for communication ID: {comm_id}.")
                all_detected_artifacts.append("no_faces_detected")
                # Even if no faces, an image could still be a deepfake (e.g., object manipulation).
                # Here, we set score to 0 for face-specific detection. If we had general image deepfake
                # detection, it would run here.
            else:
                for face in faces:
                    (startX, startY, endX, endY) = face["box"]
                    # Ensure coordinates are within image bounds
                    startX, startY = max(0, startX), max(0, startY)
                    endX, endY = min(image.shape[1], endX), min(image.shape[0], endY)

                    face_image = image[startY:endY, startX:endX]

                    if face_image.shape[0] == 0 or face_image.shape[1] == 0:
                        logger.warning(f"Detected face region was invalid/empty for {comm_id}. Skipping this face.")
                        all_detected_artifacts.append("invalid_face_region")
                        continue

                    face_fake_score, face_artifacts = await self._analyze_face_for_deepfake_artifacts(face_image)
                    # Take the maximum score among all detected faces
                    overall_fake_score = max(overall_fake_score, face_fake_score)
                    all_detected_artifacts.extend(face_artifacts)

            # Remove duplicate artifact names
            all_detected_artifacts = list(set(all_detected_artifacts))

        except MediaProcessingError as e:
            logger.error(f"Media processing failed for image {comm_id}: {e}", exc_info=True)
            all_detected_artifacts = ["image_processing_failed"]
            processing_details["reason"] = str(e)
        except Exception as e:
            logger.error(f"An unexpected error occurred during image authentication for {comm_id}: {e}", exc_info=True)
            all_detected_artifacts = ["unexpected_error"]
            processing_details["reason"] = str(e)
        finally:
            await self._publish_results(
                comm_id,
                overall_fake_score,
                all_detected_artifacts,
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
                        "image_deepfake_score": score,
                        "image_deepfake_artifacts": json.dumps(artifacts),
                        "image_deepfake_details": json.dumps(details)
                    }
                )
                logger.info(f"Communication {comm_id} - Image Deepfake Score: {score:.4f}, Artifacts: {artifacts} (DB updated)")
        except Exception as e:
            logger.error(f"Database update failed for image deepfake results for {comm_id}: {e}", exc_info=True)
            raise DatabaseError(f"Failed to update DB for image deepfake results: {comm_id}", original_exception=e)

        try:
            await event_producer.publish(TOPIC_DEEPFAKE_AUTH_RESULTS, {
                "event_type": "DEEPFAKE_AUTHENTICATION_COMPLETED",
                "communication_id": comm_id,
                "media_type": "image",
                "image_deepfake_score": score,
                "detected_artifacts": artifacts
            }, key=comm_id)
            logger.info(f"Published image deepfake results for {comm_id} to {TOPIC_DEEPFAKE_AUTH_RESULTS}")
        except Exception as e:
            logger.error(f"Failed to publish image deepfake results for {comm_id} to Kafka: {e}", exc_info=True)
            raise EventBusError(f"Failed to publish image deepfake results: {comm_id}", original_exception=e)

    async def start(self):
        logger.info("ImageAuthenticator started, listening for processed_media_communications...")
        self.consumer = KafkaConsumer(TOPIC_PROCESSED_MEDIA_COMMUNICATIONS,
                                      group_id="image_authenticator_group",
                                      callback_func=self.authenticate_image)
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
                logger.info("ImageAuthenticator consumer task cancelled.")
        logger.info("ImageAuthenticator stopped.")

async def main():
    authenticator = None
    try:
        authenticator = ImageAuthenticator()
        await authenticator.start()
    except ModelLoadingError as e:
        logger.critical(f"ImageAuthenticator could not start due to model loading error: {e}")
        if authenticator:
            await authenticator.stop()
    except Exception as e:
        logger.error(f"ImageAuthenticator crashed unexpectedly: {e}", exc_info=True)
        if authenticator:
            await authenticator.stop()

if __name__ == "__main__":
    # Ensure models/opencv_face_detector exists and contains the necessary files.
    # To run this for testing:
    # 1. Start Kafka and PostgreSQL (docker-compose up -d)
    # 2. Run src/module0_core/db_manager.py to ensure table creation if needed.
    # 3. Create a dummy image file, e.g., 'data/test_image.jpg'.
    # 4. Modify src/module1_ingestion/voice_video_ingestor.py to ingest this image.
    #    (e.g., call ingestor.ingest_file("data/test_image.jpg", "image", "sender@example.com", "recipient@example.com"))
    # 5. Run src/module1_ingestion/preprocessor.py (it will push to processed_media_communications)
    # 6. Then run this script:
    #    python -m src.module4_deepfake_auth.image_authenticator
    #
    # To simulate a deepfake, you can manually modify the message published by the preprocessor
    # or the ingestor to include a flag like:
    # "metadata": {"test_deepfake_marker": True}
    asyncio.run(main())
