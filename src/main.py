# src/main.py
import asyncio
from contextlib import asynccontextmanager
from typing import List, Dict, Any, Callable, Awaitable

# FastAPI for the Dashboard API
from fastapi import FastAPI
from uvicorn import Config, Server

# Internal Imports
from src.utils.logger import get_logger
from src.config.settings import settings
from src.database.connection_manager import create_db_and_tables, get_session
from src.database.crud_operations import update_communication_record # For updating message status
from src.event_bus.producer import event_producer as kafka_producer
from src.event_bus.consumer import event_consumer as kafka_consumer
from src.event_bus.topics import ( # Import Kafka topics from a dedicated file (see below)
    KAFKA_TOPIC_RAW_COMMUNICATIONS,
    KAFKA_TOPIC_PREPROCESSED_COMMUNICATIONS,
    KAFKA_TOPIC_CONTEXTUAL_ANOMALY_RESULTS,
    KAFKA_TOPIC_CONTENT_ANALYSIS_RESULTS,
    KAFKA_TOPIC_DEEPFAKE_AUTH_RESULTS,
    KAFKA_TOPIC_FUSION_DECISIONS,
    KAFKA_TOPIC_SOAR_ALERTS,
    KAFKA_TOPIC_HUMAN_REVIEW_REQUESTS,
    KAFKA_TOPIC_MODEL_FEEDBACK
)

# Import the FastAPI application for the dashboard
from src.dashboard_app.api import app as dashboard_fastapi_app

# Import handlers for each module's consumer
# These handlers will be async functions that process messages from Kafka
from src.module1_ingestion.preprocessor import handle_raw_communication
from src.module2_context_anomaly.anomaly_detector import handle_preprocessed_communication_for_context_anomaly
from src.module2_context_anomaly.topic_drift_detector import handle_preprocessed_communication_for_topic_drift
from src.module3_content_analysis.llm_analyzer import handle_context_anomaly_results_for_llm
from src.module3_content_analysis.sentiment_analyzer import handle_content_analysis_for_sentiment
from src.module3_content_analysis.intent_recognizer import handle_content_analysis_for_intent
from src.module4_deepfake_auth.image_authenticator import handle_preprocessed_communication_for_image_deepfake
from src.module4_deepfake_auth.voice_authenticator import handle_preprocessed_communication_for_voice_deepfake
from src.module4_deepfake_auth.video_authenticator import handle_preprocessed_communication_for_video_deepfake
from src.module4_deepfake_auth.multimodal_fusion import handle_deepfake_module_results_for_fusion
from src.module5_decision_engine.fusion_engine import handle_all_analysis_results_for_fusion
from src.module5_decision_engine.decision_maker import handle_fusion_decisions_for_final_action
from src.module6_response_soar.alert_manager import handle_fusion_decisions_for_alerting
from src.module6_response_soar.communication_blocker import handle_fusion_decisions_for_blocking
from src.module6_response_soar.user_notifier import handle_soar_alerts_for_user_notification
from src.module6_response_soar.soar_integrator import handle_soar_alerts_for_integration
from src.module6_response_soar.counter_engagement_agent import handle_soar_alerts_for_counter_engagement
from src.module7_feedback_mlops.data_annotator import handle_fusion_decisions_for_annotation
from src.module7_feedback_mlops.model_retrainer import handle_feedback_for_retraining # triggered by human review
from src.module7_feedback_mlops.performance_monitor import handle_fusion_decisions_for_monitoring # triggered by final decision

# Add BaselineGenerator directly here, as it's not a continuous consumer.
from src.module2_context_anomaly.baseline_generator import BaselineGenerator

logger = get_logger("ASE_Orchestrator")

# FastAPI application for the overall orchestration health/status (optional, but good practice)
# This will be separate from the dashboard_app
orchestrator_app = FastAPI(
    title="ASE Orchestrator Health API",
    description="Provides health status and control for the main orchestration service.",
    version="1.0.0"
)

# Global list to hold consumer tasks for graceful shutdown
consumer_tasks: List[asyncio.Task] = []
dashboard_server: Optional[Server] = None

@asynccontextmanager
async def lifespan(app: FastAPI):
    """
    Handles startup and shutdown events for the FastAPI application.
    This context manager will encapsulate all startup and shutdown logic.
    """
    logger.info("Starting Adaptive Social Engineering Defense Framework Orchestrator...")

    # --- Startup Logic ---
    try:
        # 1. Initialize Database
        logger.info("Initializing database tables...")
        await create_db_and_tables()
        logger.info("Database tables initialized.")

        # 2. Connect Kafka Producer
        logger.info("Connecting Kafka producer...")
        await kafka_producer.connect()
        logger.info("Kafka producer connected.")

        # 3. Generate Baselines (as a one-off or scheduled task)
        # This typically runs periodically, but for initial operational, run once.
        logger.info("Generating initial baselines (this might take a moment)...")
        baseline_generator = BaselineGenerator()
        await baseline_generator.generate_baselines(days_for_history=settings.BASELINE_HISTORY_DAYS) # Add to settings
        logger.info("Initial baselines generated.")

        # 4. Start all Kafka Consumers
        # Each consumer subscribes to one or more topics and calls its specific handler
        logger.info("Starting Kafka consumers for all processing modules...")

        # Module 1: Preprocessor
        consumer_tasks.append(asyncio.create_task(
            kafka_consumer.consume(topics=[KAFKA_TOPIC_RAW_COMMUNICATIONS], handler=handle_raw_communication)
        ))

        # Module 2: Contextual Anomaly Detection
        consumer_tasks.append(asyncio.create_task(
            kafka_consumer.consume(topics=[KAFKA_TOPIC_PREPROCESSED_COMMUNICATIONS], handler=handle_preprocessed_communication_for_context_anomaly)
        ))
        consumer_tasks.append(asyncio.create_task(
            kafka_consumer.consume(topics=[KAFKA_TOPIC_PREPROCESSED_COMMUNICATIONS], handler=handle_preprocessed_communication_for_topic_drift)
        ))

        # Module 3: Content Analysis
        consumer_tasks.append(asyncio.create_task(
            kafka_consumer.consume(topics=[KAFKA_TOPIC_CONTEXTUAL_ANOMALY_RESULTS], handler=handle_context_anomaly_results_for_llm)
        ))
        consumer_tasks.append(asyncio.create_task(
            kafka_consumer.consume(topics=[KAFKA_TOPIC_CONTENT_ANALYSIS_RESULTS], handler=handle_content_analysis_for_sentiment)
        ))
        consumer_tasks.append(asyncio.create_task(
            kafka_consumer.consume(topics=[KAFKA_TOPIC_CONTENT_ANALYSIS_RESULTS], handler=handle_content_analysis_for_intent)
        ))

        # Module 4: Deepfake Authentication
        consumer_tasks.append(asyncio.create_task(
            kafka_consumer.consume(topics=[KAFKA_TOPIC_PREPROCESSED_COMMUNICATIONS], handler=handle_preprocessed_communication_for_image_deepfake)
        ))
        consumer_tasks.append(asyncio.create_task(
            kafka_consumer.consume(topics=[KAFKA_TOPIC_PREPROCESSED_COMMUNICATIONS], handler=handle_preprocessed_communication_for_voice_deepfake)
        ))
        consumer_tasks.append(asyncio.create_task(
            kafka_consumer.consume(topics=[KAFKA_TOPIC_PREPROCESSED_COMMUNICATIONS], handler=handle_preprocessed_communication_for_video_deepfake)
        ))
        # This one handles results from all deepfake authenticators
        consumer_tasks.append(asyncio.create_task(
            kafka_consumer.consume(topics=[KAFKA_TOPIC_DEEPFAKE_AUTH_RESULTS], handler=handle_deepfake_module_results_for_fusion)
        ))

        # Module 5: Fusion and Decision Engine
        # This one handles results from all previous analysis modules
        consumer_tasks.append(asyncio.create_task(
            kafka_consumer.consume(topics=[
                KAFKA_TOPIC_CONTEXTUAL_ANOMALY_RESULTS,
                KAFKA_TOPIC_CONTENT_ANALYSIS_RESULTS,
                KAFKA_TOPIC_DEEPFAKE_AUTH_RESULTS # Fusion engine will need to combine
            ], handler=handle_all_analysis_results_for_fusion)
        ))
        consumer_tasks.append(asyncio.create_task(
            kafka_consumer.consume(topics=[KAFKA_TOPIC_FUSION_DECISIONS], handler=handle_fusion_decisions_for_final_action)
        ))

        # Module 6: Response & SOAR
        consumer_tasks.append(asyncio.create_task(
            kafka_consumer.consume(topics=[KAFKA_TOPIC_FUSION_DECISIONS], handler=handle_fusion_decisions_for_alerting)
        ))
        consumer_tasks.append(asyncio.create_task(
            kafka_consumer.consume(topics=[KAFKA_TOPIC_FUSION_DECISIONS], handler=handle_fusion_decisions_for_blocking)
        ))
        consumer_tasks.append(asyncio.create_task(
            kafka_consumer.consume(topics=[KAFKA_TOPIC_SOAR_ALERTS], handler=handle_soar_alerts_for_user_notification)
        ))
        consumer_tasks.append(asyncio.create_task(
            kafka_consumer.consume(topics=[KAFKA_TOPIC_SOAR_ALERTS], handler=handle_soar_alerts_for_integration)
        ))
        consumer_tasks.append(asyncio.create_task(
            kafka_consumer.consume(topics=[KAFKA_TOPIC_SOAR_ALERTS], handler=handle_soar_alerts_for_counter_engagement)
        ))

        # Module 7: Feedback & MLOps
        consumer_tasks.append(asyncio.create_task(
            kafka_consumer.consume(topics=[KAFKA_TOPIC_FUSION_DECISIONS], handler=handle_fusion_decisions_for_annotation)
        ))
        consumer_tasks.append(asyncio.create_task(
            kafka_consumer.consume(topics=[KAFKA_TOPIC_MODEL_FEEDBACK], handler=handle_feedback_for_retraining)
        ))
        consumer_tasks.append(asyncio.create_task(
            kafka_consumer.consume(topics=[KAFKA_TOPIC_FUSION_DECISIONS], handler=handle_fusion_decisions_for_monitoring)
        ))

        logger.info("All Kafka consumers started in background tasks.")

        # 5. Start Dashboard API
        # This will run as part of this main application process using uvicorn's Server
        dashboard_api_config = Config(
            dashboard_fastapi_app,
            host=settings.DASHBOARD_API_HOST, # Add this to settings.py
            port=settings.DASHBOARD_API_PORT, # Add this to settings.py
            log_level="info",
            loop="asyncio",
            reload=settings.DEBUG_MODE # Reload only in debug mode
        )
        global dashboard_server # Make it accessible for shutdown
        dashboard_server = Server(dashboard_api_config)
        
        # Run the server in a separate task
        asyncio.create_task(dashboard_server.serve())
        logger.info(f"Dashboard API starting on http://{settings.DASHBOARD_API_HOST}:{settings.DASHBOARD_API_PORT}")

        logger.info("Adaptive Social Engineering Defense Framework Orchestrator is fully operational.")

        yield # This is where the application runs

    except Exception as e:
        logger.critical(f"Critical error during startup: {e}", exc_info=True)
        # Attempt to shut down gracefully if startup failed
        await _shutdown_all_components()
        raise # Re-raise to indicate startup failure

    # --- Shutdown Logic (after 'yield') ---
    logger.info("Shutting down Adaptive Social Engineering Defense Framework Orchestrator...")
    await _shutdown_all_components()
    logger.info("ASE Framework stopped.")

orchestrator_app.add_event_handler("startup", lifespan(orchestrator_app))
orchestrator_app.add_event_handler("shutdown", lifespan(orchestrator_app))

async def _shutdown_all_components():
    """Helper function to perform graceful shutdown of all components."""
    # 1. Stop Kafka Consumers
    logger.info("Stopping Kafka consumers...")
    for task in consumer_tasks:
        task.cancel()
    # Wait for all tasks to complete their cancellation
    await asyncio.gather(*consumer_tasks, return_exceptions=True) # Collect exceptions if any
    await kafka_consumer.disconnect()
    logger.info("Kafka consumers stopped.")

    # 2. Disconnect Kafka Producer
    logger.info("Disconnecting Kafka producer...")
    await kafka_producer.disconnect()
    logger.info("Kafka producer disconnected.")

    # 3. Stop Dashboard API Server
    if dashboard_server:
        logger.info("Stopping Dashboard API server...")
        # Uvicorn's server.serve() is typically awaited; its shutdown is handled
        # by the main loop ending or explicit Server.shutdown().
        # In this context, the lifespan manager handles it implicitly when the app exits.
        # If running independently, you might call server.shutdown() here if it's not bound to `app.run`
        logger.info("Dashboard API server stopped.")

@orchestrator_app.get("/health", summary="Orchestrator Health Check")
async def health_check():
    """Provides a basic health check for the orchestrator."""
    producer_status = "connected" if kafka_producer._connected else "disconnected"
    consumer_status = "running" if kafka_consumer._running else "stopped"
    
    # Check if a session can be obtained from the database
    db_status = "connected"
    try:
        async for session in get_session():
            await session.execute("SELECT 1") # A simple query
            break # Exit after successful check
    except Exception as e:
        db_status = f"disconnected: {e}"

    return {
        "status": "operational",
        "kafka_producer": producer_status,
        "kafka_consumer_loop": consumer_status,
        "database": db_status,
        "dashboard_api": f"http://{settings.DASHBOARD_API_HOST}:{settings.DASHBOARD_API_PORT}/docs"
    }


# To run this main orchestration service:
# uvicorn src.main:orchestrator_app --host 0.0.0.0 --port 8000 --reload
# (Port 8000 for the orchestrator's own health checks, 5000 for the dashboard API)

# Make sure to add BASELINE_HISTORY_DAYS, DASHBOARD_API_HOST, DASHBOARD_API_PORT
# to your src/config/settings.py and .env file.
# Also, create src/event_bus/topics.py (see below)
