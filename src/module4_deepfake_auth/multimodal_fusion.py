import json
import asyncio # For async operations

# Import custom modules
from src.utils.logger import get_logger
from src.event_bus.consumer import KafkaConsumer
from src.event_bus.producer import event_producer
from src.database.connection_manager import get_session
from src.database.crud_operations import update_ingested_message, get_ingested_message
from src.utils.constants import TOPIC_DEEPFAKE_AUTH_RESULTS, TOPIC_FUSED_DEEPFAKE_RESULTS, STATUS_ERROR
from src.utils.exceptions import DatabaseError, EventBusError

logger = get_logger(__name__)

class MultimodalFusion:
    def __init__(self):
        # This module will subscribe to the TOPIC_DEEPFAKE_AUTH_RESULTS
        # It needs to collect results for a given comm_id before performing fusion.
        # This will be managed by checking the DB record for completion.
        self.consumer: KafkaConsumer = None
        self.consumer_task: asyncio.Task = None
        logger.info("MultimodalFusion initialized.")

    async def process_deepfake_result(self, message: dict):
        """
        Callback to process results from individual deepfake authenticators.
        Collects results for a given communication ID and performs fusion when complete.
        """
        event_type = message.get("event_type")
        comm_id = message.get("communication_id")
        media_type = message.get("media_type") # 'image', 'voice', or 'video'

        if event_type != "DEEPFAKE_AUTHENTICATION_COMPLETED" or not comm_id or not media_type:
            logger.warning(f"MultimodalFusion skipped unexpected event: {message}")
            return

        logger.info(f"MultimodalFusion received deepfake result for {media_type} (ID: {comm_id})")

        try:
            async for session in get_session():
                record = await get_ingested_message(session, comm_id)
                if not record:
                    logger.error(f"Communication record not found for ID: {comm_id}. Cannot fuse.")
                    return

                # Store the incoming score and artifacts
                update_fields = {}
                if media_type == "image":
                    update_fields["image_deepfake_score"] = message.get("image_deepfake_score", 0.0)
                    update_fields["image_deepfake_artifacts"] = json.dumps(message.get("detected_artifacts", []))
                elif media_type == "voice":
                    voice_available = message.get("modality_available", True)
                    update_fields["voice_deepfake_score"] = (
                        message.get("voice_deepfake_score", 0.0) if voice_available else None
                    )
                    update_fields["voice_deepfake_artifacts"] = json.dumps(message.get("detected_artifacts", []))
                    voice_details = dict(message.get("details") or {})
                    voice_details["available"] = voice_available
                    update_fields["voice_deepfake_details"] = json.dumps(voice_details)
                elif media_type == "video":
                    update_fields["video_deepfake_score"] = message.get("video_deepfake_score", 0.0)
                    update_fields["video_deepfake_artifacts"] = json.dumps(message.get("detected_artifacts", []))

                await update_ingested_message(session, comm_id, update_fields)
                logger.debug(f"Partial deepfake scores updated for {comm_id} ({media_type})")

                # Re-fetch the record to get the most up-to-date state including the just-committed changes
                record = await get_ingested_message(session, comm_id)
                if not record: # Should not happen if it was just found
                    logger.error(f"Communication record disappeared after partial update for ID: {comm_id}.")
                    return

                # Determine which modalities are expected for this communication type
                expected_modalities = set()
                if record.comm_type == "image":
                    expected_modalities.add("image")
                elif record.comm_type == "voice":
                    expected_modalities.add("voice")
                elif record.comm_type == "video":
                    expected_modalities.add("video")
                    # Assuming video communications also have an audio track that would be processed by voice authenticator
                    expected_modalities.add("voice")
                # Add more complex logic if, for example, text communication also has attachments that are images.

                # Check if all relevant modalities have reported their scores
                all_modalities_processed = True
                fusion_ready_details = {}

                if "image" in expected_modalities:
                    if record.image_deepfake_score is None:
                        all_modalities_processed = False
                    else:
                        fusion_ready_details["image_score"] = record.image_deepfake_score
                        fusion_ready_details["image_artifacts"] = json.loads(record.image_deepfake_artifacts or "[]")

                if "voice" in expected_modalities:
                    voice_details = json.loads(record.voice_deepfake_details or "{}")
                    voice_available = voice_details.get("available", True)
                    if not voice_available:
                        logger.info(f"Excluding unavailable voice modality for {comm_id} from fusion")
                    elif record.voice_deepfake_score is None:
                        all_modalities_processed = False
                    else:
                        fusion_ready_details["voice_score"] = record.voice_deepfake_score
                        fusion_ready_details["voice_artifacts"] = json.loads(record.voice_deepfake_artifacts or "[]")

                if "video" in expected_modalities:
                    if record.video_deepfake_score is None:
                        all_modalities_processed = False
                    else:
                        fusion_ready_details["video_score"] = record.video_deepfake_score
                        fusion_ready_details["video_artifacts"] = json.loads(record.video_deepfake_artifacts or "[]")

                if all_modalities_processed:
                    if not fusion_ready_details:
                        await update_ingested_message(session, comm_id, {
                            "status": STATUS_ERROR,
                            "last_error": "No deepfake modality could be analyzed",
                        })
                    else:
                        await self._perform_fusion(record, fusion_ready_details, session)
                else:
                    logger.debug(f"Still waiting for all modalities for {comm_id} (Expected: {expected_modalities}, Received: {fusion_ready_details.keys()})")

        except DatabaseError as e:
            logger.error(f"Database error during multimodal fusion for {comm_id}: {e}", exc_info=True)
        except Exception as e:
            logger.error(f"An unexpected error occurred during multimodal fusion for {comm_id}: {e}", exc_info=True)


    async def _perform_fusion(self, record, scores_and_artifacts: dict, session):
        """
        Fuses individual modality scores into a single overall deepfake score.
        Also identifies cross-modal inconsistencies.
        """
        comm_id = record.communication_id
        logger.info(f"Performing multimodal fusion for communication: {comm_id}")

        overall_deepfake_score = 0.0
        fused_artifacts = []
        fusion_details = {}

        # Weighted average example (weights can be tuned)
        # Assuming higher scores indicate higher likelihood of deepfake
        active_scores = []
        total_weight = 0.0
        if "image_score" in scores_and_artifacts and scores_and_artifacts["image_score"] is not None:
            active_scores.append(scores_and_artifacts["image_score"] * 0.4) # Weight for image
            total_weight += 0.4
            fused_artifacts.extend(scores_and_artifacts["image_artifacts"])

        if "voice_score" in scores_and_artifacts and scores_and_artifacts["voice_score"] is not None:
            active_scores.append(scores_and_artifacts["voice_score"] * 0.4) # Weight for voice
            total_weight += 0.4
            fused_artifacts.extend(scores_and_artifacts["voice_artifacts"])

        if "video_score" in scores_and_artifacts and scores_and_artifacts["video_score"] is not None:
            active_scores.append(scores_and_artifacts["video_score"] * 0.2) # Weight for video (less impactful if image/voice are strong)
            total_weight += 0.2
            fused_artifacts.extend(scores_and_artifacts["video_artifacts"])

        if active_scores and total_weight > 0:
            overall_deepfake_score = sum(active_scores) / total_weight
        
        # --- Cross-modal Consistency Checks (Placeholder) ---
        # Example: if voice score is high but no facial deepfake detected in video
        cross_modal_inconsistencies = []
        if ("voice_score" in scores_and_artifacts and "video_score" in scores_and_artifacts and
            scores_and_artifacts["voice_score"] is not None and scores_and_artifacts["video_score"] is not None and
            scores_and_artifacts["voice_score"] > 0.7 and scores_and_artifacts["video_score"] < 0.3):
            cross_modal_inconsistencies.append("voice_high_video_low_discrepancy")
            overall_deepfake_score = min(1.0, overall_deepfake_score + 0.1) # Boost score due to inconsistency

        fusion_details["fused_modalities"] = list(scores_and_artifacts.keys())
        fusion_details["cross_modal_inconsistencies"] = cross_modal_inconsistencies
        fusion_details["individual_scores"] = scores_and_artifacts

        # Update the communication record with the final fused score
        try:
            await update_ingested_message(session, comm_id, {
                "deepfake_score": overall_deepfake_score,
                "deepfake_fusion_artifacts": json.dumps(list(set(fused_artifacts))), # Remove duplicates
                "deepfake_diagnostics": json.dumps(fusion_details)
            })
            logger.info(f"Communication {comm_id} - Overall Deepfake Score: {overall_deepfake_score:.4f}, Fused Artifacts: {list(set(fused_artifacts))} (DB updated)")
        except Exception as e:
            logger.error(f"Database update failed for final fused deepfake results for {comm_id}: {e}", exc_info=True)
            raise DatabaseError(f"Failed to update DB for fused deepfake results: {comm_id}", original_exception=e)

        # Publish the final fused result to the next queue (e.g., Fusion & Decision Engine)
        try:
            await event_producer.publish(TOPIC_FUSED_DEEPFAKE_RESULTS, {
                "event_type": "FINAL_DEEPFAKE_FUSION_RESULT",
                "communication_id": comm_id,
                "data": {
                    "communication_id": comm_id,
                    "overall_deepfake_score": overall_deepfake_score,
                    "fused_artifacts": list(set(fused_artifacts)),
                    "cross_modal_inconsistencies": cross_modal_inconsistencies,
                },
                # Compatibility top-level fields retained for older consumers.
                "overall_deepfake_score": overall_deepfake_score,
                "fused_artifacts": list(set(fused_artifacts)),
                "cross_modal_inconsistencies": cross_modal_inconsistencies,
            }, key=comm_id)
            logger.info(f"Published fused deepfake results for {comm_id} to {TOPIC_FUSED_DEEPFAKE_RESULTS}")
        except Exception as e:
            logger.error(f"Failed to publish fused deepfake results for {comm_id} to Kafka: {e}", exc_info=True)
            raise EventBusError(f"Failed to publish fused deepfake results: {comm_id}", original_exception=e)

    async def start(self):
        logger.info("MultimodalFusion started, listening for deepfake_auth_results...")
        self.consumer = KafkaConsumer(TOPIC_DEEPFAKE_AUTH_RESULTS,
                                      group_id="multimodal_fusion_group",
                                      callback_func=self.process_deepfake_result)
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
                logger.info("MultimodalFusion consumer task cancelled.")
        logger.info("MultimodalFusion stopped.")

async def main():
    fusion_engine = None
    try:
        fusion_engine = MultimodalFusion()
        await fusion_engine.start()
    except Exception as e:
        logger.error(f"MultimodalFusion crashed unexpectedly: {e}", exc_info=True)
        if fusion_engine:
            await fusion_engine.stop()

if __name__ == "__main__":
    # To run this for testing:
    # 1. Start Kafka and PostgreSQL (docker-compose up -d)
    # 2. Ensure DB schema is updated with all deepfake score columns (from src/database/models.py).
    # 3. Create dummy image, voice, or video files (e.g., data/test_image.jpg, data/test_voice.wav, data/test_video.mp4).
    # 4. Modify src/module1_ingestion/voice_video_ingestor.py to ingest these.
    # 5. Run src/module1_ingestion/preprocessor.py
    # 6. Run src/module4_deepfake_auth.image_authenticator.py (if applicable)
    # 7. Run src/module4_deepfake_auth.voice_authenticator.py (if applicable)
    # 8. Run src/module4_deepfake_auth.video_authenticator.py (if applicable)
    # 9. Then run this script. It will wait for results from other authenticators.
    #    python -m src.module4_deepfake_auth.multimodal_fusion
    asyncio.run(main())
