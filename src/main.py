import asyncio
from contextlib import asynccontextmanager
from typing import Any, Awaitable, Callable, Dict, List

from fastapi import FastAPI

from src.config.settings import settings
from src.dashboard_app.api import app as dashboard_fastapi_app
from src.database.connection_manager import create_db_and_tables
from src.event_bus.consumer import KafkaConsumer
from src.event_bus.producer import event_producer
from src.handlers import (
    _fusion_engine,
    _performance_monitor,
    handle_all_analysis_results_for_fusion,
    handle_context_anomaly_results_for_llm,
    handle_deepfake_module_results_for_fusion,
    handle_feedback_for_retraining,
    handle_fusion_decisions_for_alerting,
    handle_fusion_decisions_for_annotation,
    handle_fusion_decisions_for_blocking,
    handle_fusion_decisions_for_final_action,
    handle_preprocessed_communication_for_context_anomaly,
    handle_preprocessed_communication_for_image_deepfake,
    handle_preprocessed_communication_for_topic_drift,
    handle_preprocessed_communication_for_video_deepfake,
    handle_preprocessed_communication_for_voice_deepfake,
    handle_raw_communication,
    handle_soar_alerts_for_counter_engagement,
    handle_soar_alerts_for_integration,
    handle_soar_alerts_for_user_notification,
    handle_content_analysis_for_intent,
    handle_content_analysis_for_sentiment,
)
from src.module2_context_anomaly.baseline_generator import BaselineGenerator
from src.utils.constants import (
    TOPIC_ALERTS,
    TOPIC_ANALYSIS_RESULTS,
    TOPIC_DEEPFAKE_AUTH_RESULTS,
    TOPIC_FUSED_DEEPFAKE_RESULTS,
    TOPIC_HUMAN_FEEDBACK,
    TOPIC_PROCESSED_MEDIA_COMMUNICATIONS,
    TOPIC_RAW_COMMUNICATIONS,
    TOPIC_RETRAINING_TRIGGERS,
)
from src.utils.logger import get_logger

logger = get_logger("ASE_Orchestrator")

Handler = Callable[[dict], Awaitable[None]]


CONSUMER_SPECS: List[Dict[str, Any]] = [
    {
        "name": "preprocessor",
        "topics": [TOPIC_RAW_COMMUNICATIONS],
        "group_id": "preprocessor_group",
        "handler": handle_raw_communication,
    },
    {
        "name": "context_anomaly_detector",
        "topics": [TOPIC_ANALYSIS_RESULTS],
        "group_id": "context_anomaly_group",
        "handler": handle_preprocessed_communication_for_context_anomaly,
    },
    {
        "name": "topic_drift_detector",
        "topics": [TOPIC_ANALYSIS_RESULTS],
        "group_id": "topic_drift_group",
        "handler": handle_preprocessed_communication_for_topic_drift,
    },
    {
        "name": "llm_analyzer",
        "topics": [TOPIC_ANALYSIS_RESULTS],
        "group_id": "llm_analysis_group",
        "handler": handle_context_anomaly_results_for_llm,
    },
    {
        "name": "sentiment_analyzer",
        "topics": [TOPIC_ANALYSIS_RESULTS],
        "group_id": "sentiment_analysis_group",
        "handler": handle_content_analysis_for_sentiment,
    },
    {
        "name": "intent_recognizer",
        "topics": [TOPIC_ANALYSIS_RESULTS],
        "group_id": "intent_recognition_group",
        "handler": handle_content_analysis_for_intent,
    },
    {
        "name": "image_authenticator",
        "topics": [TOPIC_PROCESSED_MEDIA_COMMUNICATIONS],
        "group_id": "image_authenticator_group",
        "handler": handle_preprocessed_communication_for_image_deepfake,
    },
    {
        "name": "voice_authenticator",
        "topics": [TOPIC_PROCESSED_MEDIA_COMMUNICATIONS],
        "group_id": "voice_authenticator_group",
        "handler": handle_preprocessed_communication_for_voice_deepfake,
    },
    {
        "name": "video_authenticator",
        "topics": [TOPIC_PROCESSED_MEDIA_COMMUNICATIONS],
        "group_id": "video_authenticator_group",
        "handler": handle_preprocessed_communication_for_video_deepfake,
    },
    {
        "name": "multimodal_fusion",
        "topics": [TOPIC_DEEPFAKE_AUTH_RESULTS],
        "group_id": "multimodal_fusion_group",
        "handler": handle_deepfake_module_results_for_fusion,
    },
    {
        "name": "fusion_engine",
        "topics": [TOPIC_ANALYSIS_RESULTS, TOPIC_FUSED_DEEPFAKE_RESULTS],
        "group_id": "fusion_engine_group",
        "handler": handle_all_analysis_results_for_fusion,
    },
    {
        "name": "decision_maker",
        "topics": [TOPIC_FUSED_DEEPFAKE_RESULTS],
        "group_id": "decision_maker_group",
        "handler": handle_fusion_decisions_for_final_action,
    },
    {
        "name": "alert_manager",
        "topics": [TOPIC_ALERTS],
        "group_id": "alert_manager_group",
        "handler": handle_fusion_decisions_for_alerting,
    },
    {
        "name": "communication_blocker",
        "topics": [TOPIC_ALERTS],
        "group_id": "communication_blocker_group",
        "handler": handle_fusion_decisions_for_blocking,
    },
    {
        "name": "user_notifier",
        "topics": [TOPIC_ALERTS],
        "group_id": "user_notifier_group",
        "handler": handle_soar_alerts_for_user_notification,
    },
    {
        "name": "soar_integrator",
        "topics": [TOPIC_ALERTS],
        "group_id": "soar_integrator_group",
        "handler": handle_soar_alerts_for_integration,
    },
    {
        "name": "counter_engagement",
        "topics": [TOPIC_ALERTS],
        "group_id": "counter_engagement_agent_group",
        "handler": handle_soar_alerts_for_counter_engagement,
    },
    {
        "name": "data_annotator",
        "topics": [TOPIC_HUMAN_FEEDBACK],
        "group_id": "data_annotator_group",
        "handler": handle_fusion_decisions_for_annotation,
    },
    {
        "name": "model_retrainer",
        "topics": [TOPIC_RETRAINING_TRIGGERS],
        "group_id": "model_retrainer_group",
        "handler": handle_feedback_for_retraining,
    },
]

_consumer_instances: List[KafkaConsumer] = []
_consumer_tasks: List[asyncio.Task] = []


async def _start_consumers() -> None:
    for spec in CONSUMER_SPECS:
        consumer = KafkaConsumer(group_id=spec["group_id"], callback_func=spec["handler"])
        _consumer_instances.append(consumer)
        task = asyncio.create_task(consumer.consume(topics=spec["topics"]))
        _consumer_tasks.append(task)
        logger.info(
            "Started consumer '%s' on topics=%s group_id=%s",
            spec["name"],
            spec["topics"],
            spec["group_id"],
        )


async def _stop_consumers() -> None:
    for task in _consumer_tasks:
        task.cancel()
    if _consumer_tasks:
        await asyncio.gather(*_consumer_tasks, return_exceptions=True)
    for consumer in _consumer_instances:
        try:
            await consumer.disconnect()
        except Exception:
            logger.exception("Failed to disconnect consumer cleanly.")
    _consumer_tasks.clear()
    _consumer_instances.clear()


@asynccontextmanager
async def lifespan(_: FastAPI):
    logger.info("Starting Adaptive Social Engineering Defense Framework orchestrator")
    await create_db_and_tables()
    await event_producer.connect()

    try:
        baseline_generator = BaselineGenerator()
        await baseline_generator.generate_baselines(days_for_history=settings.BASELINE_HISTORY_DAYS)
        logger.info("Initial baselines generated.")
    except Exception:
        logger.exception("Baseline generation failed at startup. Continuing with existing baselines.")

    monitor_tasks = []
    try:
        monitor_tasks.append(asyncio.create_task(_fusion_engine()._timeout_monitor()))
        monitor_tasks.append(asyncio.create_task(_performance_monitor()._monitoring_loop(3600)))
        await _start_consumers()
        yield
    finally:
        logger.info("Shutting down Adaptive Social Engineering Defense Framework orchestrator")
        await _stop_consumers()
        for task in monitor_tasks:
            task.cancel()
        if monitor_tasks:
            await asyncio.gather(*monitor_tasks, return_exceptions=True)
        await event_producer.disconnect()


orchestrator_app = FastAPI(
    title="Adaptive Social Engineering Defense Framework",
    description="Main orchestrator runtime for the ASE defense pipeline.",
    version="1.0.0",
    lifespan=lifespan,
)

orchestrator_app.mount("/dashboard", dashboard_fastapi_app)


@orchestrator_app.get("/health", summary="Orchestrator health")
async def health_check():
    producer_connected = getattr(event_producer, "_connected", False)
    active_consumers = sum(
        bool(
            getattr(consumer, "_connected", False)
            and getattr(consumer, "_running", False)
            and getattr(consumer, "_consumer_task", None)
            and not consumer._consumer_task.done()
        )
        for consumer in _consumer_instances
    )
    return {
        "status": "operational" if producer_connected and active_consumers == len(CONSUMER_SPECS) else "degraded",
        "producer_connected": producer_connected,
        "registered_consumers": len(CONSUMER_SPECS),
        "active_consumer_instances": active_consumers,
    }

