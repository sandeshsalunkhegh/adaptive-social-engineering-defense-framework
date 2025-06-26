#!/usr/bin/env python3
"""
Setup script for the Adaptive Social Engineering Defense Framework.
This script helps initialize the project by creating necessary directories,
placeholder files, and configuration.
"""

import os
import shutil
import subprocess
import sys
from pathlib import Path

def create_directories():
    """Create necessary directories for the project."""
    directories = [
        "models/opencv_face_detector",
        "models/context_baselines", 
        "models/deepfake_detectors",
        "data/raw_ingested_data",
        "data/processed_communications",
        "data/annotated_data",
        "data/processed_media",
        "logs"
    ]
    
    for directory in directories:
        Path(directory).mkdir(parents=True, exist_ok=True)
        print(f"✓ Created directory: {directory}")

def create_placeholder_files():
    """Create placeholder files for models and data."""
    placeholder_files = [
        "models/opencv_face_detector/deploy.prototxt",
        "models/opencv_face_detector/res10_300x300_ssd_iter_140000.caffemodel",
        "models/deepfake_detectors/image_model.pth",
        "models/deepfake_detectors/voice_model.pth", 
        "models/deepfake_detectors/video_model.pth",
        "data/test_audio.wav",
        "data/test_video.mp4",
        "data/test_image.jpg"
    ]
    
    for file_path in placeholder_files:
        Path(file_path).touch()
        print(f"✓ Created placeholder file: {file_path}")

def create_env_file():
    """Create .env file from template if it doesn't exist."""
    env_file = Path(".env")
    if not env_file.exists():
        env_content = """# Adaptive Social Engineering Defense Framework - Environment Configuration

# Application Settings
APP_NAME=ASE_Defense_Framework
DEBUG_MODE=False
LOG_LEVEL=INFO

# Database Settings
DATABASE_URL=postgresql+asyncpg://user:password@localhost:5432/ase_db

# Kafka Settings
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
KAFKA_CONSUMER_GROUP_ID=ase_default_group
KAFKA_AUTO_OFFSET_RESET=earliest
KAFKA_ENABLE_AUTO_COMMIT=True
KAFKA_AUTO_COMMIT_INTERVAL_MS=5000

# Baseline Configuration
BASELINE_HISTORY_DAYS=30

# Dashboard API Settings
DASHBOARD_API_HOST=0.0.0.0
DASHBOARD_API_PORT=5000

# Human Review API Settings
HUMAN_REVIEW_API_HOST=0.0.0.0
HUMAN_REVIEW_API_PORT=5001

# Deepfake Model Paths
IMAGE_DEEPFAKE_MODEL_PATH=models/deepfake_detectors/image_model.pth
VOICE_DEEPFAKE_MODEL_PATH=models/deepfake_detectors/voice_model.pth
VIDEO_DEEPFAKE_MODEL_PATH=models/deepfake_detectors/video_model.pth

# LLM Settings
LLM_API_KEY=your_llm_api_key_here
LLM_MODEL_NAME=gpt-3.5-turbo

# External API Keys
EMAIL_API_KEY=your_email_api_key
SLACK_WEBHOOK_URL=your_slack_webhook_url
SIEM_API_ENDPOINT=your_siem_api_endpoint
EXTERNAL_CHAT_WEBHOOK_URL=your_chat_webhook_url

# SOAR Integration
SOAR_API_BASE_URL=your_soar_api_base_url
SOAR_API_KEY=your_soar_api_key

# Feature Toggles
ENABLE_COUNTER_ENGAGEMENT=0
ENABLE_EXTERNAL_CHAT_INTEGRATION=0
ENABLE_EMAIL_NOTIFICATIONS=0
ENABLE_SLACK_NOTIFICATIONS=0
ENABLE_SIEM_INTEGRATION=0

# Data Storage Paths
RAW_DATA_STORAGE_PATH=data/raw_ingested_data/
PROCESSED_DATA_STORAGE_PATH=data/processed_communications/
ANNOTATED_DATA_STORAGE_PATH=data/annotated_data/

# Security Settings (for production)
DASHBOARD_API_KEY=your_dashboard_api_key
HUMAN_REVIEW_API_KEY=your_human_review_api_key

# Monitoring Settings
PROMETHEUS_ENABLED=False
PROMETHEUS_PORT=9090

# Performance Settings
MAX_CONCURRENT_PROCESSING=10
DATABASE_POOL_SIZE=20
DATABASE_MAX_OVERFLOW=30
"""
        env_file.write_text(env_content)
        print("✓ Created .env file from template")
        print("⚠️  Please update the .env file with your specific configuration values")
    else:
        print("✓ .env file already exists")

def check_dependencies():
    """Check if required dependencies are installed."""
    try:
        import fastapi
        import uvicorn
        import aiokafka
        import sqlmodel
        import psycopg2
        print("✓ All required Python dependencies are installed")
    except ImportError as e:
        print(f"✗ Missing dependency: {e}")
        print("Please install dependencies with: pip install -r requirements.txt")
        return False
    return True

def check_docker():
    """Check if Docker is available."""
    try:
        result = subprocess.run(["docker", "--version"], capture_output=True, text=True)
        if result.returncode == 0:
            print("✓ Docker is available")
            return True
        else:
            print("✗ Docker is not available")
            return False
    except FileNotFoundError:
        print("✗ Docker is not installed")
        return False

def main():
    """Main setup function."""
    print("🚀 Setting up Adaptive Social Engineering Defense Framework...")
    print()
    
    # Create directories
    print("📁 Creating directories...")
    create_directories()
    print()
    
    # Create placeholder files
    print("📄 Creating placeholder files...")
    create_placeholder_files()
    print()
    
    # Create .env file
    print("⚙️  Setting up configuration...")
    create_env_file()
    print()
    
    # Check dependencies
    print("🔍 Checking dependencies...")
    deps_ok = check_dependencies()
    print()
    
    # Check Docker
    print("🐳 Checking Docker...")
    docker_ok = check_docker()
    print()
    
    # Summary
    print("📋 Setup Summary:")
    print("✓ Project structure created")
    print("✓ Placeholder files created")
    print("✓ Configuration template created")
    
    if deps_ok:
        print("✓ Dependencies are ready")
    else:
        print("✗ Dependencies need to be installed")
    
    if docker_ok:
        print("✓ Docker is ready")
    else:
        print("✗ Docker needs to be installed")
    
    print()
    print("🎉 Setup complete!")
    print()
    print("Next steps:")
    print("1. Update .env file with your configuration")
    print("2. Install dependencies: pip install -r requirements.txt")
    print("3. Start services: docker-compose up -d")
    print("4. Run the application: python src/main.py")
    print()
    print("For more information, see PROJECT_ANALYSIS.md")

if __name__ == "__main__":
    main() 