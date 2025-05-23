# src/event_bus/topics.py
# Define Kafka topic names here

KAFKA_TOPIC_RAW_COMMUNICATIONS = "raw-communications"
KAFKA_TOPIC_PREPROCESSED_COMMUNICATIONS = "preprocessed-communications"
KAFKA_TOPIC_CONTEXTUAL_ANOMALY_RESULTS = "contextual-anomaly-results"
KAFKA_TOPIC_CONTENT_ANALYSIS_RESULTS = "content-analysis-results"
KAFKA_TOPIC_DEEPFAKE_AUTH_RESULTS = "deepfake-auth-results"
KAFKA_TOPIC_FUSION_DECISIONS = "fusion-decisions"
KAFKA_TOPIC_SOAR_ALERTS = "soar-alerts"
KAFKA_TOPIC_HUMAN_REVIEW_REQUESTS = "human-review-requests"
KAFKA_TOPIC_MODEL_FEEDBACK = "model-feedback"
# Add more topics as needed for inter-module communication
