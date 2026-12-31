# src/module7_feedback_mlops/human_review_api.py
from flask import Flask, jsonify, request
from flask_cors import CORS
import json
from datetime import datetime
import asyncio

from src.utils.logger import get_logger
from src.database.connection_manager import get_session
from src.database.crud_operations import get_ingested_message, update_ingested_message
from src.database.models import CommunicationRecord
from sqlalchemy import desc, func
from sqlalchemy.future import select # For asynchronous queries

from src.event_bus.producer import kafka_producer # Use Kafka producer
from src.utils.constants import TOPIC_HUMAN_FEEDBACK, STATUS_REVIEWED # Import topic and status

logger = get_logger(__name__)

app = Flask(__name__)
CORS(app) # Enable CORS for frontend interaction

@app.route('/api/review/pending', methods=['GET'])
async def get_pending_reviews():
    """Fetches communications that need human review (e.g., HIGH/CRITICAL risk) asynchronously."""
    logger.info("API: Fetching communications for human review.")
    page = request.args.get('page', 1, type=int)
    per_page = request.args.get('per_page', 20, type=int)
    
    try:
        async for session in get_session(): # Use async session
            # Fetch communications that are HIGH or CRITICAL and not yet reviewed
            stmt = select(CommunicationRecord).filter(
                CommunicationRecord.risk_level.in_(["HIGH", "CRITICAL"]),
                CommunicationRecord.status != STATUS_REVIEWED # Filter by the new REVIEWED status
            ).order_by(desc(CommunicationRecord.processed_at))

            # For pagination with SQLAlchemy 2.0 async, you typically apply limit/offset
            total_items_result = await session.execute(
                select(func.count(CommunicationRecord.communication_id))
                .filter(
                    CommunicationRecord.risk_level.in_(["HIGH", "CRITICAL"]),
                    CommunicationRecord.status != STATUS_REVIEWED
                )
            )
            total_items = total_items_result.scalar_one()

            offset = (page - 1) * per_page
            stmt = stmt.offset(offset).limit(per_page)

            communications_result = await session.execute(stmt)
            communications = communications_result.scalars().all()

            review_items = []
            for comm in communications:
                review_items.append({
                    "communication_id": comm.communication_id,
                    "sender_id": comm.sender_id, # Updated from 'sender'
                    "recipient_id": comm.recipient_id, # Updated from 'recipient'
                    "comm_type": comm.comm_type,
                    "subject": comm.subject,
                    "content_summary": comm.content_summary[:150] + "..." if comm.content_summary and len(comm.content_summary) > 150 else comm.content_summary,
                    "risk_level": comm.risk_level,
                    "overall_risk_score": round(comm.overall_risk_score, 4),
                    "detected_threats": json.loads(comm.detected_threats) if comm.detected_threats else [],
                    "processed_at": comm.processed_at.isoformat() if comm.processed_at else None,
                    "raw_data_path": comm.raw_data_path, # For accessing original content
                    "processed_data_path": comm.processed_data_path # New field
                })
            
            total_pages = (total_items + per_page - 1) // per_page

            return jsonify({
                "review_items": review_items,
                "total_items": total_items,
                "total_pages": total_pages,
                "current_page": page
            })
    except Exception as e:
        logger.error(f"Error fetching pending reviews: {e}", exc_info=True)
        return jsonify({"error": "Internal server error"}), 500

@app.route('/api/review/submit/<string:comm_id>', methods=['POST'])
async def submit_review(comm_id: str):
    """Allows a human analyst to submit feedback for a communication asynchronously."""
    logger.info(f"API: Submitting review for communication ID: {comm_id}.")
    data = request.get_json()
    if not data:
        return jsonify({"error": "No data provided"}), 400

    is_true_positive = data.get('is_true_positive') # boolean: was it correctly flagged as malicious?
    correct_risk_level = data.get('correct_risk_level') # e.g., "SAFE", "HIGH"
    correct_intent = data.get('correct_intent') # e.g., "legitimate_inquiry", "phishing_credential_harvesting"
    correct_deepfake_status = data.get('correct_deepfake_status') # boolean: was it truly a deepfake?
    notes = data.get('notes')

    if is_true_positive is None or correct_risk_level is None:
        return jsonify({"error": "is_true_positive and correct_risk_level are required"}), 400

    try:
        async for session in get_session(): # Use async session
            record = await get_ingested_message(session, comm_id) # Use async CRUD operation
            if not record:
                return jsonify({"error": "Communication not found"}), 404
            
            # Prepare update data for the record
            update_data = {
                "human_review_status": STATUS_REVIEWED, # Use constant
                "is_true_positive": is_true_positive,
                "correct_risk_level": correct_risk_level,
                "correct_intent": correct_intent,
                "correct_deepfake_status": correct_deepfake_status,
                "review_notes": notes,
                "reviewed_at": datetime.utcnow(),
                "status": STATUS_REVIEWED # Mark the communication as reviewed
            }
            await update_ingested_message(session, comm_id, update_data) # Use async CRUD operation
            
            logger.info(f"Review submitted for {comm_id}. True positive: {is_true_positive}")

            # Publish an event for the data annotator/model retrainer via Kafka
            await kafka_producer.publish(TOPIC_HUMAN_FEEDBACK, {
                "event_type": "HUMAN_REVIEW_SUBMITTED",
                "communication_id": comm_id,
                "is_true_positive": is_true_positive,
                "correct_risk_level": correct_risk_level,
                "correct_intent": correct_intent,
                "correct_deepfake_status": correct_deepfake_status,
                "review_notes": notes,
                "reviewed_at": datetime.utcnow().isoformat()
            }, key=comm_id)

            return jsonify({"message": "Review submitted successfully", "communication_id": comm_id}), 200
    except Exception as e:
        logger.error(f"Error submitting review for {comm_id}: {e}", exc_info=True)
        return jsonify({"error": "Internal server error"}), 500

if __name__ == '__main__':
    # To run this Flask API:
    # 1. Ensure Kafka and PostgreSQL are running (docker-compose up -d)
    # 2. Ensure DB tables are created/updated via init_db.
    # 3. Ensure all previous modules are running and populating the DB.
    # 4. Run this script:
    #    python -m src.module7_feedback_mlops.human_review_api
    #    (Flask will start on http://127.0.0.1:5001 by default)
    # For production, use an ASGI server like Uvicorn:
    # uvicorn src.module7_feedback_mlops.human_review_api:app --host 0.0.0.0 --port 5001 --reload
    app.run(debug=True, host='0.0.0.0', port=5001) # Use a different port than dashboard_api
