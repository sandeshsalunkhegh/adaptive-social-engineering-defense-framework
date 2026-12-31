# src/database/crud_operations.py
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.future import select
from typing import List, Optional, Dict, Any
from datetime import datetime
import json # For JSON string conversion

from src.database.models import CommunicationRecord, ThreatEvent # Import the consolidated model
from src.utils.logger import get_logger

logger = get_logger(__name__)

# --- CRUD Operations for CommunicationRecord ---

async def create_communication_record(session: AsyncSession, record_data: Dict[str, Any]) -> CommunicationRecord:
    """
    Creates a new communication record.
    Expects record_data to be a dictionary compatible with CommunicationRecord fields.
    Handles JSON string conversion for list/dict fields automatically if passed as Python objects.
    """
    if "metadata" in record_data and "message_metadata" not in record_data:
        record_data["message_metadata"] = record_data.pop("metadata")

    # Convert Python lists/dicts to JSON strings for relevant fields
    for field in ['message_metadata', 'contextual_anomalies_detected', 'topic_drift_anomalies', 'topic_drift_details',
                  'content_anomalies_detected', 'sentiment_details', 'intent_recognition_details',
                  'extracted_entities', 'llm_analysis_anomalies', 'image_deepfake_artifacts',
                  'image_deepfake_details', 'voice_deepfake_artifacts', 'voice_deepfake_details',
                  'video_deepfake_artifacts', 'video_deepfake_details', 'deepfake_fusion_artifacts',
                  'deepfake_fusion_details', 'deepfake_diagnostics', 'detected_threats', 'fusion_details']:
        if field in record_data and record_data[field] is not None:
            if isinstance(record_data[field], (list, dict)):
                record_data[field] = json.dumps(record_data[field])

    communication_record = CommunicationRecord(**record_data)
    session.add(communication_record)
    await session.commit()
    await session.refresh(communication_record)
    logger.info(f"Created communication record: {communication_record.communication_id}")
    return communication_record

# Backward-compatible alias used by older handlers/tests
add_communication_record = create_communication_record

async def get_communication_record(session: AsyncSession, communication_id: str) -> Optional[CommunicationRecord]:
    """Retrieves a communication record by its unique communication_id."""
    statement = select(CommunicationRecord).where(CommunicationRecord.communication_id == communication_id)
    result = await session.execute(statement)
    return result.scalar_one_or_none()

# Alias for backward compatibility
get_ingested_message = get_communication_record

async def update_communication_record(session: AsyncSession, communication_id: str, updates: Dict[str, Any]) -> Optional[CommunicationRecord]:
    """
    Updates specific fields of an existing communication record.
    """
    record = await get_communication_record(session, communication_id)
    if not record:
        logger.warning(f"Communication record with communication_id {communication_id} not found for update.")
        return None

    normalized_updates = {}
    for key, value in updates.items():
        normalized_updates["message_metadata" if key == "metadata" else key] = value

    for key, value in normalized_updates.items():
        if hasattr(record, key):
            # Convert Python lists/dicts to JSON strings for relevant fields
            if key in ['message_metadata', 'contextual_anomalies_detected', 'topic_drift_anomalies', 'topic_drift_details',
                       'content_anomalies_detected', 'sentiment_details', 'intent_recognition_details',
                       'extracted_entities', 'llm_analysis_anomalies', 'image_deepfake_artifacts',
                       'image_deepfake_details', 'voice_deepfake_artifacts', 'voice_deepfake_details',
                       'video_deepfake_artifacts', 'video_deepfake_details', 'deepfake_fusion_artifacts',
                       'deepfake_fusion_details', 'deepfake_diagnostics', 'detected_threats', 'fusion_details'] and value is not None:
                if isinstance(value, (list, dict)):
                    setattr(record, key, json.dumps(value))
                else: # Assume it's already a string if not list/dict
                    setattr(record, key, value)
            else:
                setattr(record, key, value)
        else:
            logger.warning(f"Attempted to update non-existent field '{key}' on CommunicationRecord.")

    session.add(record) # Mark the object as dirty for update
    await session.commit()
    await session.refresh(record)
    logger.info(f"Updated communication record {communication_id} with: {normalized_updates.keys()}")
    return record

# Alias for backward compatibility
update_ingested_message = update_communication_record

async def update_communication_record_status(session: AsyncSession, communication_id: str, status: str) -> Optional[CommunicationRecord]:
    """Compatibility helper for legacy callers that only update status."""
    return await update_communication_record(session, communication_id, {"status": status})

async def delete_communication_record(session: AsyncSession, communication_id: str) -> bool:
    """Deletes a communication record by its communication_id."""
    record = await get_communication_record(session, communication_id)
    if record:
        await session.delete(record)
        await session.commit()
        logger.info(f"Deleted communication record: {communication_id}")
        return True
    logger.warning(f"Communication record with communication_id {communication_id} not found for deletion.")
    return False

async def get_all_communication_records(session: AsyncSession, skip: int = 0, limit: int = 100,
                                         status: Optional[str] = None, risk_level: Optional[str] = None,
                                         start_date: Optional[datetime] = None, end_date: Optional[datetime] = None) -> List[CommunicationRecord]:
    """
    Retrieves all communication records with pagination and optional filtering.
    """
    statement = select(CommunicationRecord).offset(skip).limit(limit)
    if status:
        statement = statement.where(CommunicationRecord.status == status)
    if risk_level:
        statement = statement.where(CommunicationRecord.risk_level == risk_level)
    if start_date:
        statement = statement.where(CommunicationRecord.ingested_at >= start_date)
    if end_date:
        statement = statement.where(CommunicationRecord.ingested_at <= end_date)
    
    result = await session.execute(statement)
    return result.scalars().all()

# Alias retained for older module names
get_all_ingested_messages = get_all_communication_records

# --- CRUD Operations for ThreatEvent ---

async def create_threat_event(session: AsyncSession, event_data: Dict[str, Any]) -> ThreatEvent:
    """Creates a new threat event record."""
    if 'details' in event_data and event_data['details'] is not None:
        if isinstance(event_data['details'], (list, dict)):
            event_data['details'] = json.dumps(event_data['details'])
    
    threat_event = ThreatEvent(**event_data)
    session.add(threat_event)
    await session.commit()
    await session.refresh(threat_event)
    logger.info(f"Created threat event: {threat_event.id}")
    return threat_event

async def get_threat_event_by_id(session: AsyncSession, event_id: int) -> Optional[ThreatEvent]:
    """Retrieves a threat event by its ID."""
    statement = select(ThreatEvent).where(ThreatEvent.id == event_id)
    result = await session.execute(statement)
    return result.scalar_one_or_none()

async def get_all_threat_events(session: AsyncSession, skip: int = 0, limit: int = 100,
                                 event_type: Optional[str] = None, threat_level: Optional[str] = None) -> List[ThreatEvent]:
    """Retrieves all threat events with pagination and optional filtering."""
    statement = select(ThreatEvent).offset(skip).limit(limit)
    if event_type:
        statement = statement.where(ThreatEvent.event_type == event_type)
    if threat_level:
        statement = statement.where(ThreatEvent.threat_level == threat_level)
    
    result = await session.execute(statement)
    return result.scalars().all()
