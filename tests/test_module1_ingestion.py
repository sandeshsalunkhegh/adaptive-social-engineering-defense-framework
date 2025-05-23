# tests/test_module1_ingestion.py
import os
import pytest
import asyncio
from unittest.mock import patch, AsyncMock, MagicMock

# Import necessary components
from src.module1_ingestion.email_ingestor import EmailIngestor
from src.module1_ingestion.chat_ingestor import ChatIngestor
from src.module1_ingestion.voice_video_ingestor import VoiceVideoIngestor
from src.module1_ingestion.preprocessor import handle_raw_communication # Using the async handler
from src.event_bus.topics import (
    KAFKA_TOPIC_RAW_COMMUNICATIONS,
    KAFKA_TOPIC_PREPROCESSED_COMMUNICATIONS
)

# Fixture to set up and tear down dummy files and directories
@pytest.fixture(scope="module")
def setup_ingestor_files():
    """Sets up dummy files and directories for ingestion tests."""
    # Ensure the models directory exists for some modules
    os.makedirs("models/opencv_face_detector", exist_ok=True)
    os.makedirs("models/context_baselines", exist_ok=True)
    os.makedirs("models/deepfake_detectors", exist_ok=True)
    os.makedirs("data/annotated_data", exist_ok=True)
    os.makedirs("data", exist_ok=True)

    # Create dummy files for testing voice/video ingestor
    with open("data/test_audio.wav", "w") as f:
        f.write("dummy audio data")
    with open("data/test_video.mp4", "w") as f:
        f.write("dummy video data")
    with open("data/test_image.jpg", "w") as f:
        f.write("dummy image data")

    yield # This yields control to the tests

    # Clean up dummy files after tests are done
    if os.path.exists("data/test_audio.wav"):
        os.remove("data/test_audio.wav")
    if os.path.exists("data/test_video.mp4"):
        os.remove("data/test_video.mp4")
    if os.path.exists("data/test_image.jpg"):
        os.remove("data/test_image.jpg")
    # Add cleanup for created directories if necessary (e.g., if empty)


# Patch the async event_producer.publish globally for all tests in this file
# Patch the async database operations
@pytest.mark.asyncio
async def test_email_ingestor(setup_ingestor_files):
    """Test EmailIngestor publishes raw communication messages."""
    with patch('src.event_bus.producer.event_producer.publish', new_callable=AsyncMock) as mock_publish:
        ingestor = EmailIngestor()
        await ingestor.fetch_emails(simulate_email_count=1)
        
        mock_publish.assert_called_once()
        args, kwargs = mock_publish.call_args
        assert args[0] == KAFKA_TOPIC_RAW_COMMUNICATIONS
        assert kwargs['message']['event_type'] == "NEW_COMMUNICATION_RAW"
        assert kwargs['message']['data']['comm_type'] == "email"
        assert "Urgent Action Required" in kwargs['message']['data']['subject']


@pytest.mark.asyncio
async def test_chat_ingestor(setup_ingestor_files):
    """Test ChatIngestor publishes raw communication messages."""
    with patch('src.event_bus.producer.event_producer.publish', new_callable=AsyncMock) as mock_publish:
        ingestor = ChatIngestor()
        await ingestor.fetch_chat_messages(simulate_message_count=1)
        
        mock_publish.assert_called_once()
        args, kwargs = mock_publish.call_args
        assert args[0] == KAFKA_TOPIC_RAW_COMMUNICATIONS
        assert kwargs['message']['event_type'] == "NEW_COMMUNICATION_RAW"
        assert kwargs['message']['data']['comm_type'] == "chat"
        assert "urgent invoice request" in kwargs['message']['data']['message_text']


@pytest.mark.asyncio
async def test_voice_video_ingestor_audio(setup_ingestor_files):
    """Test VoiceVideoIngestor publishes raw audio communication."""
    with patch('src.event_bus.producer.event_producer.publish', new_callable=AsyncMock) as mock_publish:
        ingestor = VoiceVideoIngestor()
        await ingestor.ingest_file("data/test_audio.wav", "voice", "voice_sender@test.com", "voice_recipient@test.com")
        
        mock_publish.assert_called_once()
        args, kwargs = mock_publish.call_args
        assert args[0] == KAFKA_TOPIC_RAW_COMMUNICATIONS
        assert kwargs['message']['event_type'] == "NEW_COMMUNICATION_RAW"
        assert kwargs['message']['data']['comm_type'] == "voice"
        assert "test_audio.wav" in kwargs['message']['data']['file_name']


@pytest.mark.asyncio
async def test_voice_video_ingestor_video(setup_ingestor_files):
    """Test VoiceVideoIngestor publishes raw video communication."""
    with patch('src.event_bus.producer.event_producer.publish', new_callable=AsyncMock) as mock_publish:
        ingestor = VoiceVideoIngestor()
        await ingestor.ingest_file("data/test_video.mp4", "video", "video_sender@test.com", "video_recipient@test.com")
        
        mock_publish.assert_called_once()
        args, kwargs = mock_publish.call_args
        assert args[0] == KAFKA_TOPIC_RAW_COMMUNICATIONS
        assert kwargs['message']['event_type'] == "NEW_COMMUNICATION_RAW"
        assert kwargs['message']['data']['comm_type'] == "video"
        assert "test_video.mp4" in kwargs['message']['data']['file_name']


@pytest.mark.asyncio
async def test_preprocessor_email_handler():
    """Test the preprocessor's async handler for email messages."""
    mock_session = AsyncMock() # Mock an async SQLAlchemy session
    mock_add_record = AsyncMock(return_value=MagicMock(communication_id="test_email_id_123")) # Mock the return value of add_record
    
    with patch('src.database.crud_operations.add_communication_record', new=mock_add_record), \
         patch('src.database.crud_operations.update_communication_record_status', new_callable=AsyncMock) as mock_update_status, \
         patch('src.database.connection_manager.get_session', new_callable=AsyncMock) as mock_get_session, \
         patch('src.event_bus.producer.event_producer.publish', new_callable=AsyncMock) as mock_publish:
        
        # Configure get_session to return our mock session
        mock_get_session.return_value.__aenter__.return_value = mock_session
        
        mock_consumer_message = {
            "event_type": "NEW_COMMUNICATION_RAW",
            "data": {
                "communication_id": "test_email_id_123",
                "comm_type": "email",
                "sender": "test@sender.com",
                "recipient": "test@recipient.com",
                "timestamp": "2023-01-01T12:00:00",
                "subject": "Test Email Subject",
                "body": "This is a test email body."
            }
        }
        
        await handle_raw_communication(mock_consumer_message)
        
        mock_add_record.assert_called_once()
        assert mock_add_record.call_args[0][1]['communication_id'] == "test_email_id_123" # Check the 'data' passed to add_record

        mock_update_status.assert_called_once_with(
            mock_session, "test_email_id_123", "PREPROCESSED"
        )
        
        mock_publish.assert_called_once()
        args, kwargs = mock_publish.call_args
        assert args[0] == KAFKA_TOPIC_PREPROCESSED_COMMUNICATIONS
        assert kwargs['message']['event_type'] == "PREPROCESSED_TEXT"
        assert kwargs['message']['data']['communication_id'] == "test_email_id_123"
        assert kwargs['message']['data']['text_content'] == "This is a test email body."


@pytest.mark.asyncio
async def test_preprocessor_voice_handler():
    """Test the preprocessor's async handler for voice messages."""
    mock_session = AsyncMock()
    mock_add_record = AsyncMock(return_value=MagicMock(communication_id="test_voice_id_456"))
    
    with patch('src.database.crud_operations.add_communication_record', new=mock_add_record), \
         patch('src.database.crud_operations.update_communication_record_status', new_callable=AsyncMock) as mock_update_status, \
         patch('src.database.connection_manager.get_session', new_callable=AsyncMock) as mock_get_session, \
         patch('src.event_bus.producer.event_producer.publish', new_callable=AsyncMock) as mock_publish:
        
        mock_get_session.return_value.__aenter__.return_value = mock_session

        mock_consumer_message = {
            "event_type": "NEW_COMMUNICATION_RAW",
            "data": {
                "communication_id": "test_voice_id_456",
                "comm_type": "voice",
                "sender": "voice@sender.com",
                "recipient": "voice@recipient.com",
                "timestamp": "2023-01-01T13:00:00",
                "file_name": "audio.wav",
                "raw_data_path": "s3://raw/audio.wav"
            }
        }
        
        await handle_raw_communication(mock_consumer_message)
        
        mock_add_record.assert_called_once()
        assert mock_add_record.call_args[0][1]['communication_id'] == "test_voice_id_456"

        mock_update_status.assert_called_once_with(
            mock_session, "test_voice_id_456", "PREPROCESSED"
        )
        
        mock_publish.assert_called_once()
        args, kwargs = mock_publish.call_args
        assert args[0] == KAFKA_TOPIC_PREPROCESSED_COMMUNICATIONS
        assert kwargs['message']['event_type'] == "PREPROCESSED_MEDIA"
        assert kwargs['message']['data']['communication_id'] == "test_voice_id_456"
        assert kwargs['message']['data']['media_path'] == "s3://raw/audio.wav"
