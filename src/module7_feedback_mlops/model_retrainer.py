# src/module7_feedback_mlops/model_retrainer.py
import os
import json
import time
import glob # For finding annotated data files
import asyncio
from datetime import datetime
import pandas as pd # For loading data (e.g., for Pandas operations if needed)

from src.utils.logger import get_logger
from src.event_bus.consumer import KafkaConsumer
from src.event_bus.producer import kafka_producer # Use Kafka producer
from src.database.connection_manager import get_session # For fetching raw data paths if needed
from src.database.crud_operations import get_ingested_message # For fetching raw data paths
from src.utils.constants import TOPIC_RETRAINING_TRIGGERS, TOPIC_MODEL_UPDATES # New topic for triggers

# Import specific model training functions from respective modules (placeholders)
# from src.module2_context_anomaly.baseline_generator import BaselineGenerator # For retraining context models
# from src.module3_content_analysis.llm_analyzer import LLMAnalyzer # For fine-tuning LLMs
# from src.module4_deepfake_auth.image_authenticator import ImageAuthenticator # For retraining deepfake models

logger = get_logger(__name__)

class ModelRetrainer:
    def __init__(self, annotated_data_path="data/annotated_data/", retrained_model_path="models/"):
        self.annotated_data_path = annotated_data_path
        self.retrained_model_path = retrained_model_path
        os.makedirs(self.retrained_model_path, exist_ok=True) # Ensure models directory exists

        # This consumer is primarily for triggering retraining, not for continuous processing
        self.consumer = KafkaConsumer(
            topic=TOPIC_RETRAINING_TRIGGERS,
            group_id="model_retrainer_group",
            callback_func=self.handle_retraining_trigger
        )
        self.consumer_task: asyncio.Task = None
        logger.info(f"ModelRetrainer initialized, listening for {TOPIC_RETRAINING_TRIGGERS}.")

    async def _load_annotated_data(self) -> list:
        """Loads all annotated data from the storage path asynchronously."""
        annotated_records = []
        loop = asyncio.get_running_loop()
        
        filepaths = glob.glob(os.path.join(self.annotated_data_path, "*.json"))
        
        for filepath in filepaths:
            try:
                # Read file in a thread pool executor to avoid blocking the event loop
                data_str = await loop.run_in_executor(
                    None, lambda: open(filepath, 'r').read()
                )
                data = json.loads(data_str)
                annotated_records.append(data)
            except (json.JSONDecodeError, IOError) as e:
                logger.error(f"Failed to load or parse annotated data from {filepath}: {e}")
            except Exception as e:
                logger.error(f"Unexpected error loading annotated data from {filepath}: {e}")
        logger.info(f"Loaded {len(annotated_records)} annotated records for retraining.")
        return annotated_records

    async def _retrain_context_models(self, data: list):
        """
        Placeholder for retraining contextual anomaly models asynchronously.
        This would involve calling BaselineGenerator or a similar function.
        Actual model training could be a CPU-bound operation, typically offloaded.
        """
        logger.info("Retraining contextual anomaly models (simulated)...")
        await asyncio.sleep(2) # Simulate async work
        # Example: Re-run the baseline generator with updated historical data
        # from src.module2_context_anomaly.baseline_generator import BaselineGenerator
        # generator = BaselineGenerator()
        # await generator.generate_baselines(days_for_history=90) # Use all available data asynchronously
        logger.info("Contextual anomaly models retraining complete (simulated).")

    async def _retrain_llm_models(self, data: list):
        """
        Placeholder for fine-tuning LLMs for content analysis and intent recognition asynchronously.
        Requires preparing specific datasets for each.
        Actual model training could be a CPU-bound operation, typically offloaded.
        """
        logger.info("Retraining LLM models for content analysis and intent recognition (simulated)...")
        await asyncio.sleep(5) # Simulate async work
        # Example:
        # texts = [record['text_content'] for record in data if record['text_content']]
        # labels = [record['human_correct_intent'] for record in data if record['text_content']]
        #
        # if texts and labels:
        #     # Prepare dataset for fine-tuning (e.g., in Hugging Face Dataset format)
        #     # await trainer.train_async()
        #     logger.info("LLM models retraining complete (simulated).")
        # else:
        #     logger.warning("No sufficient data for LLM retraining.")
        logger.info("LLM models retraining complete (simulated).")

    async def _retrain_deepfake_models(self, data: list):
        """
        Placeholder for retraining deepfake detection models (image, voice, video) asynchronously.
        Requires access to original raw media files.
        Actual model training could be a CPU-bound operation, typically offloaded.
        """
        logger.info("Retraining deepfake detection models (simulated)...")
        await asyncio.sleep(8) # Simulate async work
        # Example:
        # image_data = [record for record in data if record['comm_type'] == 'image' and record['raw_data_path']]
        # voice_data = [record for record in data if record['comm_type'] == 'voice' and record['raw_data_path']]
        # video_data = [record for record in data if record['comm_type'] == 'video' and record['raw_data_path']]
        #
        # # For each type, load raw media, apply human labels, and retrain respective models.
        # # This is highly complex and involves significant data management and compute.
        logger.info("Deepfake detection models retraining complete (simulated).")

    async def handle_retraining_trigger(self, message: dict):
        """
        Asynchronous callback to trigger model retraining based on an event.
        """
        event_type = message.get("event_type")
        if event_type != "TRIGGER_MODEL_RETRAINING":
            logger.warning(f"ModelRetrainer received unexpected event type: {message}. Skipping.")
            return

        logger.info("Model retraining process initiated.")
        annotated_data = await self._load_annotated_data()

        if not annotated_data:
            logger.warning("No annotated data available for retraining. Skipping.")
            return

        try:
            # Trigger retraining for each relevant model type concurrently
            await asyncio.gather(
                self._retrain_context_models(annotated_data),
                self._retrain_llm_models(annotated_data),
                self._retrain_deepfake_models(annotated_data)
            )

            # After successful retraining, publish an event to update models in running services
            current_time = datetime.utcnow().isoformat()
            new_model_version = f"v{int(time.time())}" # Simple versioning
            await kafka_producer.publish(TOPIC_MODEL_UPDATES, {
                "event_type": "MODELS_RETRAINED",
                "timestamp": current_time,
                "new_model_version": new_model_version,
                "retraining_successful": True
            }, key=new_model_version)
            logger.info("Model retraining process completed and model_update_events published.")
        except Exception as e:
            logger.error(f"Error during model retraining: {e}", exc_info=True)
            # Publish a failure event if retraining fails
            await kafka_producer.publish(TOPIC_MODEL_UPDATES, {
                "event_type": "MODELS_RETRAINED_FAILED",
                "timestamp": datetime.utcnow().isoformat(),
                "error": str(e),
                "retraining_successful": False
            }, key="retraining_failure")


    async def start(self):
        logger.info("ModelRetrainer started, listening for retraining_trigger_events.")
        self.consumer_task = asyncio.create_task(self.consumer.start_consuming())
        await self.consumer_task

    async def stop(self):
        if self.consumer:
            await self.consumer.close()
        if self.consumer_task:
            self.consumer_task.cancel()
            try:
                await self.consumer_task
            except asyncio.CancelledError:
                logger.info("ModelRetrainer consumer task cancelled.")
        logger.info("ModelRetrainer stopped.")

if __name__ == "__main__":
    # To run this for testing:
    # 1. Start Kafka and PostgreSQL (docker-compose up -d)
    # 2. Ensure human_review_api.py and data_annotator.py are running and generating annotated data.
    # 3. Manually publish a trigger event to the 'retraining_trigger_events' queue:
    #    from src.event_bus.producer import kafka_producer
    #    import asyncio
    #    asyncio.run(kafka_producer.publish("retraining_trigger_events", {"event_type": "TRIGGER_MODEL_RETRAINING"}, key="manual_trigger"))
    # 4. Run this script:
    #    python -m src.module7_feedback_mlops.model_retrainer
    async def run_retrainer():
        retrainer = ModelRetrainer()
        try:
            await retrainer.start()
        except EventBusError as e:
            logger.critical(f"ModelRetrainer could not start due to event bus error: {e}", exc_info=True)
            await retrainer.stop()
        except Exception as e:
            logger.error(f"ModelRetrainer crashed unexpectedly: {e}", exc_info=True)
            await retrainer.stop()

    asyncio.run(run_retrainer())
