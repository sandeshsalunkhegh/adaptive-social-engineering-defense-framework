# src/dashboard_app/api.py
from fastapi import FastAPI, Depends, HTTPException, status, Query
from fastapi.responses import JSONResponse
from datetime import datetime, timedelta
from collections import defaultdict
import json

from src.utils.logger import get_logger
from src.config.settings import settings
from src.database.connection_manager import get_session
from src.database.crud_operations import get_ingested_message
from src.database.models import CommunicationRecord # Import the model
from sqlalchemy import func, desc, cast, Date # For aggregation and date casting
from sqlalchemy.future import select # For asynchronous queries

logger = get_logger(__name__)

app = FastAPI(
    title="Deepfake Detection Dashboard API",
    description="API for monitoring, insights, and control of the deepfake detection system.",
    version="1.0.0",
    # Add CORS middleware for frontend interaction
    # For production, restrict origins to your frontend URL
    middleware=[] # CORS will be added if needed, typically in main.py or by a proxy
)

# Dummy dependency for API key authentication (replace with actual auth like OAuth2)
async def get_api_key(api_key: str = Query(..., description="Your API key")):
    # In a real application, fetch DASHBOARD_API_KEY from settings
    # For now, let's use a dummy check or remove if not strictly needed for local dev
    # if api_key != settings.DASHBOARD_API_KEY: # You'd need to add DASHBOARD_API_KEY to settings
    #     raise HTTPException(
    #         status_code=status.HTTP_401_UNAUTHORIZED,
    #         detail="Invalid API Key",
    #     )
    return api_key

@app.on_event("startup")
async def startup_event():
    logger.info("Dashboard API startup...")
    # Potentially add database connection pool validation here if needed,
    # though get_session handles it dynamically.
    logger.info(f"Dashboard API running in {'DEBUG' if settings.DEBUG_MODE else 'PRODUCTION'} mode.")

@app.on_event("shutdown")
async def shutdown_event():
    logger.info("Dashboard API shutting down...")
    # Any necessary cleanup, though asyncpg handles connection closure per session.

@app.get("/", summary="Root endpoint for API status")
async def root():
    return {"message": "Deepfake Detection Dashboard API is running!"}

@app.get("/api/dashboard/summary", tags=["Dashboard"], summary="Get overall system summary")
async def get_dashboard_summary():
    """Provides a summary of communication risk levels, counts, and top threats."""
    logger.info("API: Fetching dashboard summary.")
    try:
        async for session in get_session():
            # Total communications processed
            total_communications_result = await session.execute(
                select(func.count(CommunicationRecord.communication_id))
            )
            total_communications = total_communications_result.scalar_one()

            # Risk level counts
            risk_level_counts_result = await session.execute(
                select(
                    CommunicationRecord.risk_level,
                    func.count(CommunicationRecord.communication_id)
                ).group_by(CommunicationRecord.risk_level)
            )
            risk_level_counts = {level: count for level, count in risk_level_counts_result.all()}

            # Average risk score
            avg_risk_score_result = await session.execute(
                select(func.avg(CommunicationRecord.overall_risk_score))
            )
            avg_risk_score_all = avg_risk_score_result.scalar_one()

            # Top 5 most frequent detected threats
            top_threats_raw_result = await session.execute(
                select(CommunicationRecord.detected_threats).filter(CommunicationRecord.detected_threats.isnot(None))
            )
            top_threats_raw = top_threats_raw_result.scalars().all()

            threat_counts = defaultdict(int)
            for threats_json in top_threats_raw:
                try:
                    threats_list = json.loads(threats_json)
                    for threat in threats_list:
                        threat_counts[threat] += 1
                except json.JSONDecodeError:
                    logger.warning(f"Failed to decode detected_threats: {threats_json}")
                    continue
            
            sorted_threats = sorted(threat_counts.items(), key=lambda item: item[1], reverse=True)[:5]

            summary = {
                "total_communications": total_communications,
                "risk_level_counts": risk_level_counts,
                "average_risk_score": round(avg_risk_score_all, 4) if avg_risk_score_all else 0.0,
                "top_detected_threats": [{"threat": t, "count": c} for t, c in sorted_threats]
            }
            return JSONResponse(content=summary)
    except Exception as e:
        logger.error(f"Error fetching dashboard summary: {e}", exc_info=True)
        raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail="Internal server error")

@app.get("/api/dashboard/communications", tags=["Dashboard"], summary="Get paginated list of communications")
async def get_communications_list(
    page: int = Query(1, ge=1),
    per_page: int = Query(20, ge=1, le=100),
    risk_level: str = Query(None, description="Filter by risk level (e.g., HIGH, CRITICAL)")
):
    """Fetches a paginated list of communications with basic details, with optional risk level filter."""
    logger.info("API: Fetching communications list.")
    try:
        async for session in get_session():
            stmt = select(CommunicationRecord).order_by(desc(CommunicationRecord.processed_at))
            
            if risk_level:
                stmt = stmt.filter(CommunicationRecord.risk_level == risk_level.upper())

            # Count total items for pagination
            total_items_query = select(func.count(CommunicationRecord.communication_id))
            if risk_level:
                total_items_query = total_items_query.filter(CommunicationRecord.risk_level == risk_level.upper())
            total_items_result = await session.execute(total_items_query)
            total_items = total_items_result.scalar_one()

            offset = (page - 1) * per_page
            stmt = stmt.offset(offset).limit(per_page)

            communications_result = await session.execute(stmt)
            communications = communications_result.scalars().all()

            communications_data = []
            for comm in communications:
                communications_data.append({
                    "communication_id": comm.communication_id,
                    "sender_id": comm.sender_id, # Use sender_id/recipient_id
                    "recipient_id": comm.recipient_id,
                    "comm_type": comm.comm_type,
                    "timestamp": comm.timestamp.isoformat() if comm.timestamp else None,
                    "subject": comm.subject,
                    "risk_level": comm.risk_level,
                    "overall_risk_score": round(comm.overall_risk_score, 4),
                    "processed_at": comm.processed_at.isoformat() if comm.processed_at else None,
                    "content_summary": comm.content_summary[:100] + "..." if comm.content_summary and len(comm.content_summary) > 100 else comm.content_summary,
                    "raw_data_path": comm.raw_data_path,
                    "status": comm.status # Include current status
                })
            
            total_pages = (total_items + per_page - 1) // per_page

            return JSONResponse(content={
                "communications": communications_data,
                "total_items": total_items,
                "total_pages": total_pages,
                "current_page": page,
                "has_next": (page * per_page) < total_items,
                "has_prev": page > 1
            })
    except Exception as e:
        logger.error(f"Error fetching communications list: {e}", exc_info=True)
        raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail="Internal server error")

@app.get("/api/dashboard/communication/{comm_id}", tags=["Dashboard"], summary="Get full details of a communication")
async def get_communication_details(comm_id: str):
    """Retrieves full details for a specific communication by ID."""
    logger.info(f"API: Fetching details for communication ID: {comm_id}.")
    try:
        async for session in get_session():
            record = await get_ingested_message(session, comm_id) # Use async CRUD operation
            if not record:
                raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Communication not found")
            
            details = {
                "communication_id": record.communication_id,
                "sender_id": record.sender_id,
                "recipient_id": record.recipient_id,
                "comm_type": record.comm_type,
                "timestamp": record.timestamp.isoformat() if record.timestamp else None,
                "subject": record.subject,
                "content_summary": record.text_content, # Provide full text content
                "raw_data_path": record.raw_data_path,
                "processed_data_path": record.processed_data_path, # New field
                "status": record.status,

                # Module 2 (Contextual Anomaly)
                "contextual_anomaly_score": round(record.contextual_anomaly_score, 4) if record.contextual_anomaly_score is not None else None,
                "contextual_anomalies_detected": json.loads(record.contextual_anomalies_detected) if record.contextual_anomalies_detected else [],
                "topic_drift_score": round(record.topic_drift_score, 4) if record.topic_drift_score is not None else None,
                "topic_drift_anomalies": json.loads(record.topic_drift_anomalies) if record.topic_drift_anomalies else [],

                # Module 3 (Content Analysis)
                "content_analysis_score": round(record.content_analysis_score, 4) if record.content_analysis_score is not None else None,
                "content_anomalies_detected": json.loads(record.content_anomalies_detected) if record.content_anomalies_detected else [],
                "recognized_intent": record.recognized_intent,
                "intent_confidence": round(record.intent_confidence, 4) if record.intent_confidence is not None else None,
                "extracted_entities": json.loads(record.extracted_entities) if record.extracted_entities else [],
                "sentiment_label": record.sentiment_label,
                "sentiment_score": round(record.sentiment_score, 4) if record.sentiment_score is not None else None,

                # Module 4 (Deepfake Authentication)
                "image_deepfake_score": round(record.image_deepfake_score, 4) if record.image_deepfake_score is not None else None,
                "image_deepfake_artifacts": json.loads(record.image_deepfake_artifacts) if record.image_deepfake_artifacts else [],
                "voice_deepfake_score": round(record.voice_deepfake_score, 4) if record.voice_deepfake_score is not None else None,
                "voice_deepfake_artifacts": json.loads(record.voice_deepfake_artifacts) if record.voice_deepfake_artifacts else [],
                "video_deepfake_score": round(record.video_deepfake_score, 4) if record.video_deepfake_score is not None else None,
                "video_deepfake_artifacts": json.loads(record.video_deepfake_artifacts) if record.video_deepfake_artifacts else [],
                "is_deepfake": record.is_deepfake, # Fused deepfake status
                "overall_deepfake_score": round(record.overall_deepfake_score, 4) if record.overall_deepfake_score is not None else None,
                "deepfake_fusion_artifacts": json.loads(record.deepfake_fusion_artifacts) if record.deepfake_fusion_artifacts else [],

                # Module 5 (Fusion and Decision)
                "overall_risk_score": round(record.overall_risk_score, 4) if record.overall_risk_score is not None else None,
                "risk_level": record.risk_level,
                "detected_threats": json.loads(record.detected_threats) if record.detected_threats else [],
                "fusion_details": json.loads(record.fusion_details) if record.fusion_details else {},
                "decision": record.decision,
                "processed_at": record.processed_at.isoformat() if record.processed_at else None,

                # Module 6 (Response/SOAR)
                "soar_incident_id": record.soar_incident_id,
                "counter_response": record.counter_response,

                # Module 7 (Human Review Feedback)
                "human_review_status": record.human_review_status,
                "is_true_positive": record.is_true_positive,
                "correct_risk_level": record.correct_risk_level,
                "correct_intent": record.correct_intent,
                "correct_deepfake_status": record.correct_deepfake_status,
                "review_notes": record.review_notes,
                "reviewed_at": record.reviewed_at.isoformat() if record.reviewed_at else None,
            }
            return JSONResponse(content=details)
    except HTTPException: # Re-raise HTTPExceptions from get_ingested_message
        raise
    except Exception as e:
        logger.error(f"Error fetching communication details for {comm_id}: {e}", exc_info=True)
        raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail="Internal server error")

@app.get("/api/dashboard/metrics/time-series", tags=["Dashboard"], summary="Get time-series performance metrics")
async def get_time_series_metrics(
    days_back: int = Query(7, ge=1, le=365)
):
    """Provides data for time-series charts (e.g., communications processed per day, avg risk per day)."""
    logger.info(f"API: Fetching time-series metrics for last {days_back} days.")
    end_date = datetime.utcnow()
    start_date = end_date - timedelta(days=days_back)

    try:
        async for session in get_session():
            # Daily counts of communications processed
            daily_counts_result = await session.execute(
                select(
                    cast(CommunicationRecord.processed_at, Date).label('date'),
                    func.count(CommunicationRecord.communication_id).label('count')
                ).filter(
                    CommunicationRecord.processed_at >= start_date,
                    CommunicationRecord.processed_at.isnot(None) # Ensure processed_at is not null
                ).group_by('date').order_by('date')
            )
            daily_counts = daily_counts_result.all()

            # Daily average risk score
            daily_avg_risk_result = await session.execute(
                select(
                    cast(CommunicationRecord.processed_at, Date).label('date'),
                    func.avg(CommunicationRecord.overall_risk_score).label('avg_score')
                ).filter(
                    CommunicationRecord.processed_at >= start_date,
                    CommunicationRecord.overall_risk_score.isnot(None) # Ensure score is not null
                ).group_by('date').order_by('date')
            )
            daily_avg_risk = daily_avg_risk_result.all()

            counts_data = [{"date": row.date.isoformat(), "count": row.count} for row in daily_counts]
            avg_risk_data = [{"date": row.date.isoformat(), "avg_score": round(row.avg_score, 4)} for row in daily_avg_risk]

            return JSONResponse(content={
                "communications_per_day": counts_data,
                "average_risk_per_day": avg_risk_data
            })
    except Exception as e:
        logger.error(f"Error fetching time-series metrics: {e}", exc_info=True)
        raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail="Internal server error")

@app.get("/api/dashboard/system-status", tags=["Monitoring"], summary="Get real-time system health status")
async def get_system_status():
    """Provides a high-level status of the system components (DB, Kafka, etc.)."""
    logger.info("API: Checking system status.")
    db_status = "Unknown"
    kafka_status = "Unknown"

    try:
        async for session in get_session():
            await session.execute(select(1)) # Simple query to check DB connectivity
            db_status = "Connected"
    except Exception as e:
        db_status = f"Disconnected: {e}"
        logger.error(f"Database health check failed: {e}")

    # For Kafka, a direct synchronous check might not be ideal in an async API.
    # In a real-world scenario, you might have a background task or Kafka AdminClient
    # checking connectivity and pushing status to a health endpoint.
    # For now, we'll assume it's connected if the services consuming from it are running.
    # A more robust check would involve trying to list topics or similar.
    # Given the consumer/producer are instantiated, if they fail, logs will show.
    kafka_status = "Assumed Operational (check logs for real-time issues)" 

    return JSONResponse(content={
        "status": "operational",
        "database_connection": db_status,
        "event_bus_kafka": kafka_status,
        "service_health_notes": "Individual service health should be monitored via their logs or dedicated health checks."
    })


# You might add more API endpoints here for:
# - User management (if dashboard has user roles)
# - Configuration updates (e.g., updating threat thresholds)
# - Triggering retraining (though ModelRetrainer already has a Kafka trigger)
# - Alert acknowledgements
