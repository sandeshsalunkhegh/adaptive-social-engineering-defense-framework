# src/database/models.py
from sqlmodel import SQLModel, Field
from typing import Optional
from datetime import datetime

# Note: We're using SQLModel which internally uses SQLAlchemy and Pydantic.
# It automatically provides `Base` for SQLAlchemy declarative models.

class ThreatEvent(SQLModel, table=True):
    """
    Represents a specific threat event detected by the system.
    This could be linked to a CommunicationRecord or stand alone for system-level alerts.
    """
    id: Optional[int] = Field(default=None, primary_key=True)
    communication_id: Optional[str] = Field(default=None, index=True) # Link to communication if applicable
    event_type: str = Field(index=True) # e.g., 'deepfake_voice', 'topic_drift', 'malicious_intent'
    source_module: str # e.g., 'deepfake_auth', 'content_analysis', 'fusion_decision'
    detected_at: datetime = Field(default_factory=datetime.utcnow)
    severity_score: float = Field(default=0.0) # A specific score for this threat event
    threat_level: str # e.g., 'CRITICAL', 'HIGH', 'MEDIUM', 'LOW', 'BENIGN'
    description: Optional[str] = None
    details: Optional[str] = Field(default=None) # Store JSON string of additional info

    class Config:
        json_encoders = {datetime: lambda dt: dt.isoformat()} # For Pydantic serialization

class CommunicationRecord(SQLModel, table=True):
    """
    Centralized model for all communication data and its analysis results
    across the entire Deepfake Detection Framework.
    This replaces both previous CommunicationRecord and IngestedMessage.
    """
    id: Optional[int] = Field(default=None, primary_key=True)
    communication_id: str = Field(index=True, unique=True, nullable=False) # Unique ID for each communication
    
    # Ingestion & Preprocessing
    source_type: str = Field(nullable=False) # 'chat', 'email', 'voice_transcript', 'video_transcript'
    sender_id: str = Field(nullable=False) # Normalized sender identifier
    recipient_id: str = Field(nullable=False) # Normalized recipient identifier
    timestamp: Optional[datetime] = None # Original timestamp of the communication
    subject: Optional[str] = None # For email/chat
    text_content: Optional[str] = Field(default=None) # Full text content of the communication
    message_metadata: Optional[str] = Field(default=None) # JSON string of communication metadata
    raw_data_path: Optional[str] = None # Path to stored raw media/data (e.g., S3 URL)
    processed_data_path: Optional[str] = None # Path to preprocessed media/data (e.g., S3 URL for transcripts, normalized audio/video)
    ingested_at: datetime = Field(default_factory=datetime.utcnow)
    status: str = Field(default="INGESTED") # E.g., INGESTED, PREPROCESSED, ANOMALY_DETECTED, CONTENT_ANALYZED, DEEPFAKE_AUTHENTICATED, FUSION_COMPLETED, THREAT_ALERTED, BLOCKED, REVIEWED

    # Module 2: Contextual Anomaly Detection
    contextual_anomaly_score: Optional[float] = None
    contextual_anomalies_detected: Optional[str] = Field(default=None) # JSON string of list of anomalies
    topic_drift_score: Optional[float] = None
    topic_drift_anomalies: Optional[str] = Field(default=None) # JSON string of list of anomalies
    topic_drift_details: Optional[str] = Field(default=None) # JSON string of topic drift diagnostics
    
    # Module 3: Content Analysis
    content_analysis_score: Optional[float] = None
    content_anomalies_detected: Optional[str] = Field(default=None) # JSON string of content anomalies
    sentiment_score: Optional[float] = None
    sentiment_label: Optional[str] = None # e.g., POSITIVE, NEGATIVE, NEUTRAL
    sentiment_details: Optional[str] = Field(default=None) # JSON string of sentiment diagnostics
    recognized_intent: Optional[str] = None
    intent_confidence: Optional[float] = None
    intent_recognition_details: Optional[str] = Field(default=None) # JSON string of intent diagnostics
    extracted_entities: Optional[str] = Field(default=None) # JSON string of list of entities
    llm_analysis_score: Optional[float] = None # Score for LLM's assessment (e.g., probability of AI generation, content risk)
    llm_analysis_anomalies: Optional[str] = Field(default=None) # JSON string of LLM anomalies
    llm_analysis_summary: Optional[str] = Field(default=None) # LLM's summary or key findings

    # Module 4: Deepfake Authentication
    image_deepfake_score: Optional[float] = None
    image_deepfake_artifacts: Optional[str] = Field(default=None) # JSON string of detected image artifacts
    image_deepfake_details: Optional[str] = Field(default=None) # JSON string of image model diagnostics
    voice_deepfake_score: Optional[float] = None
    voice_deepfake_artifacts: Optional[str] = Field(default=None) # JSON string of detected voice artifacts
    voice_deepfake_details: Optional[str] = Field(default=None) # JSON string of voice model diagnostics
    video_deepfake_score: Optional[float] = None
    video_deepfake_artifacts: Optional[str] = Field(default=None) # JSON string of detected video artifacts
    video_deepfake_details: Optional[str] = Field(default=None) # JSON string of video model diagnostics
    is_deepfake: Optional[bool] = None # Overall fused deepfake status (True/False)
    overall_deepfake_score: Optional[float] = None # Fused deepfake score
    deepfake_fusion_artifacts: Optional[str] = Field(default=None) # JSON string of fused deepfake indicators
    deepfake_diagnostics: Optional[str] = Field(default=None) # JSON string of Module 4 fusion diagnostics

    # Module 5: Fusion and Decision
    overall_risk_score: Optional[float] = None
    risk_level: str = Field(default="BENIGN") # e.g., BENIGN, LOW, MEDIUM, HIGH, CRITICAL (using constants)
    detected_threats: Optional[str] = Field(default=None) # JSON string of all specific threats found (e.g., ["PHISHING", "DEEPFAKE_VOICE"])
    decision: str = Field(default="NO_ACTION") # e.g., BLOCK_COMMUNICATION, GENERATE_ALERT, MONITOR_COMMUNICATION, NO_ACTION (using constants)
    fusion_details: Optional[str] = Field(default=None) # JSON string of detailed fusion logic/scores
    processed_at: datetime = Field(default_factory=datetime.utcnow) # When final decision was made

    # Module 6: Response and SOAR Integration
    soar_incident_id: Optional[str] = None # ID from SOAR system if integrated
    counter_response: Optional[str] = None # Text of the counter-engagement response, if any
    last_error: Optional[str] = None # Last operational error observed while handling this communication

    # Module 7: Human Review and Feedback
    human_review_status: str = Field(default="PENDING_REVIEW") # e.g., PENDING_REVIEW, REVIEWED
    is_true_positive: Optional[bool] = None # True if correctly flagged by system, False if false positive
    correct_risk_level: Optional[str] = None # Human-assigned correct risk level
    correct_intent: Optional[str] = None # Human-assigned correct intent
    correct_deepfake_status: Optional[bool] = None # Human-assigned correct deepfake status
    review_notes: Optional[str] = None
    reviewed_at: Optional[datetime] = None

    # Audit timestamps
    created_at: datetime = Field(default_factory=datetime.utcnow)
    updated_at: datetime = Field(default_factory=datetime.utcnow, sa_column_kwargs={"onupdate": datetime.utcnow})

    class Config:
        json_encoders = {datetime: lambda dt: dt.isoformat()} # For Pydantic serialization

    @property
    def comm_type(self) -> str:
        return self.source_type

    @comm_type.setter
    def comm_type(self, value: str):
        self.source_type = value

    @property
    def sender(self) -> str:
        return self.sender_id

    @sender.setter
    def sender(self, value: str):
        self.sender_id = value

    @property
    def recipient(self) -> str:
        return self.recipient_id

    @recipient.setter
    def recipient(self, value: str):
        self.recipient_id = value

    @property
    def content_summary(self) -> Optional[str]:
        return self.text_content

    @content_summary.setter
    def content_summary(self, value: Optional[str]):
        self.text_content = value

    @property
    def deepfake_score(self) -> Optional[float]:
        return self.overall_deepfake_score

    @deepfake_score.setter
    def deepfake_score(self, value: Optional[float]):
        self.overall_deepfake_score = value

    @property
    def deepfake_fusion_details(self) -> Optional[str]:
        return self.deepfake_fusion_artifacts

    @deepfake_fusion_details.setter
    def deepfake_fusion_details(self, value: Optional[str]):
        self.deepfake_fusion_artifacts = value

    def __repr__(self):
        return f"<CommunicationRecord(id={self.id}, communication_id='{self.communication_id}', type='{self.source_type}', status='{self.status}', risk='{self.risk_level}')>"

# Backward-compatible model alias used in older modules
IngestedMessage = CommunicationRecord
