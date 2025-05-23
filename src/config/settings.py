# src/config/settings.py
from pydantic_settings import BaseSettings, SettingsConfigDict
import os

class Settings(BaseSettings):
    """
    Application settings loaded from environment variables or .env file.
    Pydantic's BaseSettings handles the loading automatically.
    """
    model_config = SettingsConfigDict(env_file='.env', extra='ignore') # Load .env file and ignore extra fields

    APP_NAME: str = "ASE_Defense_Framework"
    DEBUG_MODE: bool = False # Set to True for development/debugging
    LOG_LEVEL: str = "INFO" # Default logging level

    # Database Settings
    DATABASE_URL: str = "postgresql+asyncpg://user:password@localhost:5432/ase_db"
    # Note: Using 'asyncpg' driver for asynchronous PostgreSQL operations

    # Kafka Settings
    KAFKA_BOOTSTRAP_SERVERS: str = "localhost:9092"
    KAFKA_CONSUMER_GROUP_ID: str = "ase_default_group"
    KAFKA_AUTO_OFFSET_RESET: str = "earliest" # 'earliest' or 'latest'
    KAFKA_ENABLE_AUTO_COMMIT: bool = True
    KAFKA_AUTO_COMMIT_INTERVAL_MS: int = 5000 # milliseconds

    BASELINE_HISTORY_DAYS: int = int(os.getenv("BASELINE_HISTORY_DAYS", 30))

    # Dashboard API Settings
    DASHBOARD_API_HOST: str = os.getenv("DASHBOARD_API_HOST", "0.0.0.0")
    DASHBOARD_API_PORT: int = int(os.getenv("DASHBOARD_API_PORT", 5000))

    # Deepfake Model Paths (examples, adjust as needed)
    # These would likely be S3 paths or similar in production, but local for development
    IMAGE_DEEPFAKE_MODEL_PATH: str = "models/deepfake_detectors/image_model.pth"
    VOICE_DEEPFAKE_MODEL_PATH: str = "models/deepfake_detectors/voice_model.pth"
    VIDEO_DEEPFAKE_MODEL_PATH: str = "models/deepfake_detectors/video_model.pth"
    
    # LLM Settings (for content analysis)
    LLM_API_KEY: str = os.getenv("LLM_API_KEY", "your_llm_api_key_here")
    LLM_MODEL_NAME: str = os.getenv("LLM_MODEL_NAME", "gpt-3.5-turbo")
    
    # External API Keys (example)
    EMAIL_API_KEY: str = os.getenv("EMAIL_API_KEY", "your_email_api_key")

    # Paths for data storage
    RAW_DATA_STORAGE_PATH: str = "data/raw_ingested_data/"
    PROCESSED_DATA_STORAGE_PATH: str = "data/processed_communications/"
    ANNOTATED_DATA_STORAGE_PATH: str = "data/annotated_data/"


# Create an instance of the settings
settings = Settings()

# Optional: Print loaded settings for verification (useful during startup)
print("\n--- Application Settings ---")
print(f"App Name: {settings.APP_NAME}")
print(f"Debug Mode: {settings.DEBUG_MODE}")
print(f"Log Level: {settings.LOG_LEVEL}")
print(f"Database URL: {settings.DATABASE_URL.split('@')[-1]}") # Print without credentials
print(f"Kafka Servers: {settings.KAFKA_BOOTSTRAP_SERVERS}")
print(f"Image Deepfake Model: {settings.IMAGE_DEEPFAKE_MODEL_PATH}")
print(f"LLM Model Name: {settings.LLM_MODEL_NAME}")
print(f"Raw Data Path: {settings.RAW_DATA_STORAGE_PATH}")
print("----------------------------\n")
