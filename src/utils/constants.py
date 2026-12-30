# src/utils/constants.py

# Event Bus Topics
# Canonical runtime topics used by ingest/preprocess modules
TOPIC_INGESTION = "raw-communications"
TOPIC_PREPROCESSED = "preprocessed-communications"
TOPIC_ANOMALY_DETECTED = "anomaly_detected_events"
TOPIC_CONTENT_ANALYSIS = "content_analysis_results"
TOPIC_DEEPFAKE_AUTH_RESULTS = "deepfake_auth_results"
TOPIC_FUSION_DECISION = "fusion_decision_events"
TOPIC_THREAT_ALERTS = "threat_alerts"

# New Topics for MLOps Feedback Loop
TOPIC_HUMAN_FEEDBACK = "human_feedback_events" # For human review submissions
TOPIC_RETRAINING_TRIGGERS = "retraining_trigger_events" # To initiate model retraining
TOPIC_MODEL_UPDATES = "model_update_events" # To notify services of new model versions
TOPIC_SYSTEM_METRICS = "system_metrics_events" # For publishing performance and health metrics

# Additional topics referenced in the codebase
TOPIC_RAW_COMMUNICATIONS = "raw-communications"
TOPIC_PREPROCESSED_COMMUNICATIONS = "preprocessed-communications"
TOPIC_PROCESSED_MEDIA_COMMUNICATIONS = "processed-media-communications"
TOPIC_PROCESSED_TEXT_COMMUNICATIONS = "processed-text-communications"
TOPIC_ANALYSIS_RESULTS = "analysis-results"
TOPIC_FUSED_DEEPFAKE_RESULTS = "fused-deepfake-results"
TOPIC_ALERTS = "alerts"
TOPIC_RESPONSE_ACTIONS = "response-actions"
# Compatibility alias used by content-analysis modules
TOPIC_CONTENT_ANALYSIS_RESULTS = TOPIC_ANALYSIS_RESULTS

# Message Types (for internal message structure)
MESSAGE_TYPE_CHAT = "chat_message"
MESSAGE_TYPE_EMAIL = "email_message"
MESSAGE_TYPE_VOICE = "voice_data"
MESSAGE_TYPE_VIDEO = "video_data"

# Communication Types
COMM_TYPE_VIDEO = "video"
COMM_TYPE_VOICE = "voice"
COMM_TYPE_IMAGE = "image"
COMM_TYPE_EMAIL = "email"
COMM_TYPE_CHAT = "chat"
COMM_TYPE_DOCUMENT = "document"

# Anomaly Types
ANOMALY_TYPE_BASELINE_DEVIATION = "baseline_deviation"
ANOMALY_TYPE_TOPIC_DRIFT = "topic_drift"
ANOMALY_TYPE_BEHAVIORAL = "behavioral_anomaly" # Added for potential future use

# Threat Levels
THREAT_LEVEL_CRITICAL = "CRITICAL"
THREAT_LEVEL_HIGH = "HIGH"
THREAT_LEVEL_MEDIUM = "MEDIUM"
THREAT_LEVEL_LOW = "LOW"
THREAT_LEVEL_BENIGN = "BENIGN"
THREAT_LEVEL_UNKNOWN = "UNKNOWN" # Added for initial or undecided states

# Decision Outcomes
DECISION_BLOCK = "block_communication"
DECISION_ALERT = "generate_alert"
DECISION_MONITOR = "monitor_communication" # Clarified name
DECISION_NONE = "no_action"

# System Statuses
STATUS_OPERATIONAL = "operational"
STATUS_DEGRADED = "degraded"
STATUS_OFFLINE = "offline"
STATUS_REVIEWED = "REVIEWED" # For human review status of a communication
STATUS_PENDING = "PENDING" # For items awaiting processing or review

# Processing Statuses
STATUS_INGESTED = "INGESTED"
STATUS_PREPROCESSED = "PREPROCESSED"
STATUS_ANALYZING = "ANALYZING"
STATUS_ANALYZED = "ANALYZED"
STATUS_ERROR = "ERROR"
STATUS_ALERTED = "ALERTED"
STATUS_SOAR_INTEGRATED = "SOAR_INTEGRATED"
STATUS_COUNTER_ENGAGED = "COUNTER_ENGAGED"
STATUS_BLOCKED_EMAIL = "BLOCKED_EMAIL"
STATUS_BLOCKED_CHAT = "BLOCKED_CHAT"
STATUS_TERMINATED_CALL = "TERMINATED_CALL"
STATUS_USER_NOTIFIED = "USER_NOTIFIED"

# File extensions
EXT_AUDIO = [".mp3", ".wav", ".flac", ".aac"] # Added .aac
EXT_VIDEO = [".mp4", ".avi", ".mov", ".mkv"] # Added .mkv
EXT_IMAGE = [".jpg", ".png", ".jpeg", ".gif", ".bmp"] # Added .gif, .bmp
