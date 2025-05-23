# src/module6_monitoring_alerting/dashboard_api.py
from flask import Flask, jsonify, request
from flask_cors import CORS # For allowing cross-origin requests from a frontend
import json
from datetime import datetime, timedelta
import asyncio
from collections import defaultdict

from src.utils.logger import get_logger
from src.database.connection_manager import get_session
from src.database.models import CommunicationRecord
from sqlalchemy import func, desc, cast, Date # For aggregation and date casting
from sqlalchemy.future import select # For asynchronous queries
from sqlalchemy.sql import text # For raw SQL if needed, but select is preferred

logger = get_logger(__name__)

app = Flask(__name__)
CORS(app) # Enable CORS for all routes, adjust in production for specific origins

# Asyncio integration for Flask (using Flask-Executor or similar pattern in production)
# For simple operationalization, we'll wrap blocking calls or ensure DB calls are async
# directly within routes. A proper async Flask setup (e.g., Quart or Flask-Aiohttp)
# would be better for high-performance.

@app.route('/')
async def home(): # Make route handler async
    return "ASE Dashboard API is running!"

@app.route('/api/dashboard/summary', methods=['GET'])
async def get_dashboard_summary():
    """Provides a summary of communication risk levels and counts asynchronously."""
    logger.info("API: Fetching dashboard summary.")
    try:
        async for session in get_session(): # Use async session context manager
            # Total communications
            total_communications_result = await session.execute(select(func.count(CommunicationRecord.communication_id)))
            total_communications = total_communications_result.scalar_one()

            # Risk level counts
            risk_level_counts_result = await session.execute(
                select(
                    CommunicationRecord.risk_level,
                    func.count(CommunicationRecord.communication_id)
                )
                .group_by(CommunicationRecord.risk_level)
            )
            risk_level_counts = {level: count for level, count in risk_level_counts_result.all()}

            # Average risk score
            avg_risk_score_result = await session.execute(select(func.avg(CommunicationRecord.overall_risk_score)))
            avg_risk_score_all = avg_risk_score_result.scalar_one_or_none()

            # Top 5 most frequent detected threats
            top_threats_raw_result = await session.execute(
                select(CommunicationRecord.detected_threats)
                .filter(CommunicationRecord.detected_threats.isnot(None))
            )
            threat_counts = defaultdict(int)
            for row in top_threats_raw_result.scalars(): # Use .scalars() to get values directly
                try:
                    threats_list = json.loads(row) # row is already the string from DB
                    for threat in threats_list:
                        threat_counts[threat] += 1
                except json.JSONDecodeError:
                    logger.warning(f"Failed to decode detected_threats: {row}")
                    continue

            sorted_threats = sorted(threat_counts.items(), key=lambda item: item[1], reverse=True)[:5]

            summary = {
                "total_communications": total_communications,
                "risk_level_counts": risk_level_counts,
                "average_risk_score": round(avg_risk_score_all, 4) if avg_risk_score_all is not None else 0.0,
                "top_detected_threats": [{"threat": t, "count": c} for t, c in sorted_threats]
            }
            return jsonify(summary)
    except Exception as e:
        logger.error(f"Error fetching dashboard summary: {e}", exc_info=True)
        return jsonify({"error": "Internal server error"}), 500

@app.route('/api/dashboard/communications', methods=['GET'])
async def get_communications_list():
    """Fetches a paginated list of communications with basic details asynchronously."""
    logger.info("API: Fetching communications list.")
    page = request.args.get('page', 1, type=int)
    per_page = request.args.get('per_page', 20, type=int)
    risk_filter = request.args.get('risk_level', None, type=str)

    try:
        async for session in get_session():
            stmt = select(CommunicationRecord).order_by(desc(CommunicationRecord.processed_at))

            if risk_filter:
                stmt = stmt.filter(CommunicationRecord.risk_level == risk_filter.upper())

            # For pagination with SQLAlchemy 2.0 async, you typically apply limit/offset
            # and then fetch total count separately for total_pages.
            total_items_result = await session.execute(select(func.count(CommunicationRecord.communication_id)).select_from(CommunicationRecord))
            total_items = total_items_result.scalar_one()

            offset = (page - 1) * per_page
            stmt = stmt.offset(offset).limit(per_page)

            communications_result = await session.execute(stmt)
            communications = communications_result.scalars().all()

            communications_data = []
            for comm in communications:
                communications_data.append({
                    "communication_id": comm.communication_id,
                    "sender_id": comm.sender_id, # Updated from 'sender'
                    "recipient_id": comm.recipient_id, # Updated from 'recipient'
                    "comm_type": comm.comm_type,
                    "timestamp": comm.timestamp.isoformat() if comm.timestamp else None,
                    "subject": comm.subject,
                    "risk_level": comm.risk_level,
                    "overall_risk_score": round(comm.overall_risk_score, 4),
                    "processed_at": comm.processed_at.isoformat() if comm.processed_at else None,
                    "content_summary": comm.content_summary[:100] + "..." if comm.content_summary and len(comm.content_summary) > 100 else comm.content_summary,
                    "raw_data_path": comm.raw_data_path
                })

            total_pages = (total_items + per_page - 1) // per_page

            return jsonify({
                "communications": communications_data,
                "total_items": total_items,
                "total_pages": total_pages,
                "current_page": page,
                "has_next": page < total_pages,
                "has_prev": page > 1
            })
    except Exception as e:
        logger.error(f"Error fetching communications list: {e}", exc_info=True)
        return jsonify({"error": "Internal server error"}), 500

@app.route('/api/dashboard/communication/<string:comm_id>', methods=['GET'])
async def get_communication_details(comm_id: str):
    """Retrieves full details for a specific communication asynchronously."""
    logger.info(f"API: Fetching details for communication ID: {comm_id}.")
    try:
        async for session in get_session():
            result = await session.execute(select(CommunicationRecord).filter_by(communication_id=comm_id))
            record = result.scalar_one_or_none()
            if not record:
                return jsonify({"error": "Communication not found"}), 404

            details = {
                "communication_id": record.communication_id,
                "sender_id": record.sender_id,
                "recipient_id": record.recipient_id,
                "comm_type": record.comm_type,
                "timestamp": record.timestamp.isoformat() if record.timestamp else None,
                "subject": record.subject,
                "text_content": record.text_content,
                "raw_data_path": record.raw_data_path,
                "processed_data_path": record.processed_data_path, # New field
                "metadata": json.loads(record.metadata) if record.metadata else {},

                # Module 2
                "contextual_anomaly_score": round(record.contextual_anomaly_score, 4) if record.contextual_anomaly_score is not None else None,
                "contextual_anomalies_detected": json.loads(record.contextual_anomalies_detected) if record.contextual_anomalies_detected else [],

                # Module 3
                "content_analysis_score": round(record.content_analysis_score, 4) if record.content_analysis_score is not None else None,
                "content_anomalies_detected": json.loads(record.content_anomalies_detected) if record.content_anomalies_detected else [],
                "recognized_intent": record.recognized_intent,
                "intent_confidence": round(record.intent_confidence, 4) if record.intent_confidence is not None else None,
                "extracted_entities": json.loads(record.extracted_entities) if record.extracted_entities else [],

                # Module 4
                "image_deepfake_score": round(record.image_deepfake_score, 4) if record.image_deepfake_score is not None else None,
                "image_deepfake_artifacts": json.loads(record.image_deepfake_artifacts) if record.image_deepfake_artifacts else [],
                "voice_deepfake_score": round(record.voice_deepfake_score, 4) if record.voice_deepfake_score is not None else None,
                "voice_deepfake_artifacts": json.loads(record.voice_deepfake_artifacts) if record.voice_deepfake_artifacts else [],
                "video_deepfake_score": round(record.video_deepfake_score, 4) if record.video_deepfake_score is not None else None,
                "video_deepfake_artifacts": json.loads(record.video_deepfake_artifacts) if record.video_deepfake_artifacts else [],
                "overall_deepfake_score": round(record.overall_deepfake_score, 4) if record.overall_deepfake_score is not None else None,
                "deepfake_fusion_details": json.loads(record.deepfake_fusion_details) if record.deepfake_fusion_details else {}, # Changed from _artifacts

                # Module 5
                "overall_risk_score": round(record.overall_risk_score, 4) if record.overall_risk_score is not None else None,
                "risk_level": record.risk_level,
                "detected_threats": json.loads(record.detected_threats) if record.detected_threats else [],
                "fusion_details": json.loads(record.fusion_details) if record.fusion_details else {},
                "processed_at": record.processed_at.isoformat() if record.processed_at else None,
                "status": record.status, # New field
                "is_deepfake": record.is_deepfake, # New field
                "soar_incident_id": record.soar_incident_id, # New field
                "counter_response": record.counter_response # New field
            }
            return jsonify(details)
    except Exception as e:
        logger.error(f"Error fetching communication details for {comm_id}: {e}", exc_info=True)
        return jsonify({"error": "Internal server error"}), 500

@app.route('/api/dashboard/metrics/time-series', methods=['GET'])
async def get_time_series_metrics():
    """Provides data for time-series charts (e.g., communications per day, avg risk per day) asynchronously."""
    logger.info("API: Fetching time-series metrics.")
    days_back = request.args.get('days_back', 7, type=int)
    end_date = datetime.utcnow()
    start_date = end_date - timedelta(days=days_back)

    try:
        async for session in get_session():
            # Daily counts
            daily_counts_result = await session.execute(
                select(
                    cast(CommunicationRecord.processed_at, Date).label('date'),
                    func.count(CommunicationRecord.communication_id).label('count')
                )
                .filter(CommunicationRecord.processed_at >= start_date)
                .group_by(cast(CommunicationRecord.processed_at, Date)) # Group by the casted date
                .order_by('date')
            )
            daily_counts = daily_counts_result.all()

            # Daily average risk
            daily_avg_risk_result = await session.execute(
                select(
                    cast(CommunicationRecord.processed_at, Date).label('date'),
                    func.avg(CommunicationRecord.overall_risk_score).label('avg_score')
                )
                .filter(CommunicationRecord.processed_at >= start_date)
                .group_by(cast(CommunicationRecord.processed_at, Date)) # Group by the casted date
                .order_by('date')
            )
            daily_avg_risk = daily_avg_risk_result.all()

            counts_data = [{"date": row.date.isoformat(), "count": row.count} for row in daily_counts]
            avg_risk_data = [{"date": row.date.isoformat(), "avg_score": round(row.avg_score, 4)} for row in daily_avg_risk]

            return jsonify({
                "communications_per_day": counts_data,
                "average_risk_per_day": avg_risk_data
            })
    except Exception as e:
        logger.error(f"Error fetching time-series metrics: {e}", exc_info=True)
        return jsonify({"error": "Internal server error"}), 500

# This is Flask's standard way to run. For async functions in Flask,
# Flask 2.x+ supports `async def` routes natively without extra libraries,
# but the `run` method itself is still synchronous.
# For truly async serving (e.g., for high-concurrency), a WSGI server like Gunicorn
# with an ASGI worker (e.g., Uvicorn) would be used.
if __name__ == '__main__':
    # To run this Flask API:
    # 1. Ensure Kafka and PostgreSQL are running (docker-compose up -d)
    # 2. Ensure DB tables are created/updated via init_db.
    # 3. Ensure all previous modules are running and populating the DB.
    # 4. Run this script:
    #    python -m src.module6_monitoring_alerting.dashboard_api
    #    (Flask will start on http://127.0.0.1:5000 by default)

    # For development, run in debug mode for auto-reloading
    # Flask's built-in server is synchronous. For async routes to work,
    # Flask runs them in a separate thread pool. This is fine for development
    # but for production, use an ASGI server like Uvicorn:
    # uvicorn src.module6_monitoring_alerting.dashboard_api:app --host 0.0.0.0 --port 5000 --reload
    app.run(debug=True, host='0.0.0.0', port=5000)
