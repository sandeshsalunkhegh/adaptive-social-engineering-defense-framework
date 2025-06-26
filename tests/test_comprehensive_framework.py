"""
Comprehensive Test Suite for Adaptive Social Engineering Defense Framework
Tests all modules and features in an integrated manner.
"""

import os
import pytest
import asyncio
import json
import tempfile
from unittest.mock import patch, AsyncMock, MagicMock, mock_open
from datetime import datetime, timedelta

# Import all modules for testing
from src.module1_ingestion.email_ingestor import EmailIngestor
from src.module1_ingestion.chat_ingestor import ChatIngestor
from src.module1_ingestion.voice_video_ingestor import VoiceVideoIngestor
from src.module1_ingestion.preprocessor import handle_raw_communication

from src.module2_context_anomaly.anomaly_detector import handle_preprocessed_communication_for_context_anomaly
from src.module2_context_anomaly.baseline_generator import BaselineGenerator
from src.module2_context_anomaly.topic_drift_detector import handle_preprocessed_communication_for_topic_drift

from src.module3_content_analysis.llm_analyzer import handle_context_anomaly_results_for_llm
from src.module3_content_analysis.sentiment_analyzer import handle_content_analysis_for_sentiment
from src.module3_content_analysis.intent_recognizer import handle_content_analysis_for_intent

from src.module4_deepfake_auth.image_authenticator import handle_preprocessed_communication_for_image_deepfake
from src.module4_deepfake_auth.voice_authenticator import handle_preprocessed_communication_for_voice_deepfake
from src.module4_deepfake_auth.video_authenticator import handle_preprocessed_communication_for_video_deepfake
from src.module4_deepfake_auth.multimodal_fusion import handle_deepfake_module_results_for_fusion

from src.module5_fusion_decision.fusion_engine import handle_all_analysis_results_for_fusion
from src.module5_fusion_decision.decision_maker import handle_fusion_decisions_for_final_action
from src.module5_fusion_decision.score_aggregator import ScoreAggregator
from src.module5_fusion_decision.threat_classifier import ThreatClassifier
from src.module5_fusion_decision.explainability_generator import ExplainabilityGenerator

from src.module6_monitoring_alerting.alert_manager import handle_fusion_decisions_for_alerting
from src.module6_monitoring_alerting.communication_blocker import handle_fusion_decisions_for_blocking
from src.module6_monitoring_alerting.counter_engagement_agent import handle_fusion_decisions_for_counter_engagement
from src.module6_monitoring_alerting.soar_integrator import handle_fusion_decisions_for_soar_integration
from src.module6_monitoring_alerting.user_notifier import handle_fusion_decisions_for_user_notification

from src.module7_feedback_mlops.data_annotator import handle_human_feedback_for_data_annotation
from src.module7_feedback_mlops.human_review_api import handle_human_feedback_for_review
from src.module7_feedback_mlops.model_retrainer import handle_retraining_triggers_for_model_retraining
from src.module7_feedback_mlops.performance_monitor import handle_system_metrics_for_performance_monitoring

# Import optimization modules
from src.optimizations.performance_optimizer import PerformanceOptimizer
from src.optimizations.fraud_detector import AdvancedFraudDetector

# Import utilities
from src.utils.constants import *
from src.database.models import CommunicationRecord
from src.event_bus.topics import *

class TestComprehensiveFramework:
    """Comprehensive test suite for the entire framework."""
    
    @pytest.fixture(scope="class")
    def setup_test_environment(self):
        """Set up test environment with all necessary directories and files."""
        # Create necessary directories
        directories = [
            "models/opencv_face_detector",
            "models/context_baselines", 
            "models/deepfake_detectors",
            "models/behavioral",
            "models/biometrics",
            "data/raw_ingested_data",
            "data/processed_communications",
            "data/annotated_data",
            "data/processed_media",
            "logs"
        ]
        
        for directory in directories:
            os.makedirs(directory, exist_ok=True)
        
        # Create dummy files for testing
        test_files = {
            "data/test_audio.wav": "dummy audio data",
            "data/test_video.mp4": "dummy video data", 
            "data/test_image.jpg": "dummy image data",
            "data/test_document.pdf": "dummy document data"
        }
        
        for file_path, content in test_files.items():
            with open(file_path, "w") as f:
                f.write(content)
        
        yield
        
        # Cleanup
        for file_path in test_files.keys():
            if os.path.exists(file_path):
                os.remove(file_path)

    @pytest.fixture
    def mock_database_session(self):
        """Mock database session for testing."""
        mock_session = AsyncMock()
        mock_record = MagicMock()
        mock_record.communication_id = "test_comm_123"
        mock_record.comm_type = "email"
        mock_record.sender_id = "test@sender.com"
        mock_record.recipient_id = "test@recipient.com"
        mock_record.timestamp = datetime.utcnow()
        mock_record.status = "INGESTED"
        mock_session.__aenter__.return_value = mock_session
        mock_session.__aexit__.return_value = None
        return mock_session, mock_record

    @pytest.fixture
    def sample_communication_data(self):
        """Sample communication data for testing."""
        return {
            "communication_id": "test_comm_123",
            "comm_type": "email",
            "sender_id": "test@sender.com",
            "recipient_id": "test@recipient.com",
            "timestamp": datetime.utcnow().isoformat(),
            "subject": "Urgent Action Required - Account Suspended",
            "text_content": "Your account has been suspended. Click here to verify immediately: http://fake-bank.com/verify",
            "raw_data_path": "data/test_email.txt",
            "processed_data_path": "data/processed/test_email.txt"
        }

    # Module 1: Ingestion Tests
    @pytest.mark.asyncio
    async def test_email_ingestion_pipeline(self, setup_test_environment):
        """Test complete email ingestion pipeline."""
        with patch('src.event_bus.producer.kafka_producer.publish', new_callable=AsyncMock) as mock_publish:
            ingestor = EmailIngestor()
            await ingestor.fetch_emails(simulate_email_count=2)
            
            # Verify emails were published
            assert mock_publish.call_count == 2
            for call in mock_publish.call_args_list:
                args, kwargs = call
                assert args[0] == TOPIC_INGESTION
                assert kwargs['message']['event_type'] == "NEW_COMMUNICATION_RAW"
                assert kwargs['message']['data']['comm_type'] == "email"

    @pytest.mark.asyncio
    async def test_chat_ingestion_pipeline(self, setup_test_environment):
        """Test complete chat ingestion pipeline."""
        with patch('src.event_bus.producer.kafka_producer.publish', new_callable=AsyncMock) as mock_publish:
            ingestor = ChatIngestor()
            await ingestor.fetch_chat_messages(simulate_message_count=2)
            
            # Verify chat messages were published
            assert mock_publish.call_count == 2
            for call in mock_publish.call_args_list:
                args, kwargs = call
                assert args[0] == TOPIC_INGESTION
                assert kwargs['message']['event_type'] == "NEW_COMMUNICATION_RAW"
                assert kwargs['message']['data']['comm_type'] == "chat"

    @pytest.mark.asyncio
    async def test_media_ingestion_pipeline(self, setup_test_environment):
        """Test complete media ingestion pipeline."""
        with patch('src.event_bus.producer.kafka_producer.publish', new_callable=AsyncMock) as mock_publish:
            ingestor = VoiceVideoIngestor()
            
            # Test voice ingestion
            await ingestor.ingest_file("data/test_audio.wav", "voice", "voice@test.com", "recipient@test.com")
            
            # Test video ingestion
            await ingestor.ingest_file("data/test_video.mp4", "video", "video@test.com", "recipient@test.com")
            
            # Test image ingestion
            await ingestor.ingest_file("data/test_image.jpg", "image", "image@test.com", "recipient@test.com")
            
            # Verify media files were published
            assert mock_publish.call_count == 3
            comm_types = ["voice", "video", "image"]
            for i, call in enumerate(mock_publish.call_args_list):
                args, kwargs = call
                assert args[0] == TOPIC_INGESTION
                assert kwargs['message']['event_type'] == "NEW_COMMUNICATION_RAW"
                assert kwargs['message']['data']['comm_type'] == comm_types[i]

    @pytest.mark.asyncio
    async def test_preprocessor_integration(self, setup_test_environment, mock_database_session):
        """Test preprocessor integration with database."""
        mock_session, mock_record = mock_database_session
        
        with patch('src.database.crud_operations.get_ingested_message', new_callable=AsyncMock, return_value=mock_record), \
             patch('src.database.crud_operations.update_ingested_message', new_callable=AsyncMock), \
             patch('src.database.connection_manager.get_session', return_value=mock_session), \
             patch('src.event_bus.producer.kafka_producer.publish', new_callable=AsyncMock) as mock_publish:
            
            # Test email preprocessing
            email_message = {
                "event_type": "NEW_COMMUNICATION_RAW",
                "data": {
                    "communication_id": "test_comm_123",
                    "comm_type": "email",
                    "sender_id": "test@sender.com",
                    "recipient_id": "test@recipient.com",
                    "timestamp": datetime.utcnow().isoformat(),
                    "subject": "Test Email",
                    "text_content": "This is a test email with urgent content."
                }
            }
            
            await handle_raw_communication(email_message)
            
            # Verify preprocessing was successful
            mock_publish.assert_called()
            args, kwargs = mock_publish.call_args
            assert args[0] in [TOPIC_PREPROCESSED, TOPIC_ANALYSIS_RESULTS]

    # Module 2: Context Anomaly Tests
    @pytest.mark.asyncio
    async def test_context_anomaly_detection(self, setup_test_environment):
        """Test context anomaly detection."""
        with patch('src.event_bus.producer.kafka_producer.publish', new_callable=AsyncMock) as mock_publish:
            # Test context anomaly detection
            context_message = {
                "event_type": "PREPROCESSED_TEXT",
                "data": {
                    "communication_id": "test_comm_123",
                    "text_content": "Urgent wire transfer needed immediately",
                    "sender_id": "unknown@test.com",
                    "timestamp": datetime.utcnow().isoformat()
                }
            }
            
            await handle_preprocessed_communication_for_context_anomaly(context_message)
            
            # Verify anomaly detection was triggered
            mock_publish.assert_called()

    @pytest.mark.asyncio
    async def test_baseline_generation(self, setup_test_environment):
        """Test baseline generation."""
        with patch('src.database.connection_manager.get_session', new_callable=AsyncMock) as mock_get_session:
            baseline_generator = BaselineGenerator()
            await baseline_generator.generate_baselines(days_for_history=7)
            
            # Verify baseline generation was attempted
            mock_get_session.assert_called()

    @pytest.mark.asyncio
    async def test_topic_drift_detection(self, setup_test_environment):
        """Test topic drift detection."""
        with patch('src.event_bus.producer.kafka_producer.publish', new_callable=AsyncMock) as mock_publish:
            drift_message = {
                "event_type": "PREPROCESSED_TEXT",
                "data": {
                    "communication_id": "test_comm_123",
                    "text_content": "New topic content that might indicate drift",
                    "timestamp": datetime.utcnow().isoformat()
                }
            }
            
            await handle_preprocessed_communication_for_topic_drift(drift_message)
            
            # Verify drift detection was triggered
            mock_publish.assert_called()

    # Module 3: Content Analysis Tests
    @pytest.mark.asyncio
    async def test_llm_analysis(self, setup_test_environment):
        """Test LLM content analysis."""
        with patch('src.event_bus.producer.kafka_producer.publish', new_callable=AsyncMock) as mock_publish:
            llm_message = {
                "event_type": "CONTEXT_ANOMALY_RESULT",
                "data": {
                    "communication_id": "test_comm_123",
                    "text_content": "Urgent action required for account verification",
                    "contextual_anomaly_score": 0.8
                }
            }
            
            await handle_context_anomaly_results_for_llm(llm_message)
            
            # Verify LLM analysis was triggered
            mock_publish.assert_called()

    @pytest.mark.asyncio
    async def test_sentiment_analysis(self, setup_test_environment):
        """Test sentiment analysis."""
        with patch('src.event_bus.producer.kafka_producer.publish', new_callable=AsyncMock) as mock_publish:
            sentiment_message = {
                "event_type": "CONTENT_ANALYSIS_RESULT",
                "data": {
                    "communication_id": "test_comm_123",
                    "text_content": "This is a very urgent and concerning message",
                    "content_analysis_score": 0.7
                }
            }
            
            await handle_content_analysis_for_sentiment(sentiment_message)
            
            # Verify sentiment analysis was triggered
            mock_publish.assert_called()

    @pytest.mark.asyncio
    async def test_intent_recognition(self, setup_test_environment):
        """Test intent recognition."""
        with patch('src.event_bus.producer.kafka_producer.publish', new_callable=AsyncMock) as mock_publish:
            intent_message = {
                "event_type": "CONTENT_ANALYSIS_RESULT",
                "data": {
                    "communication_id": "test_comm_123",
                    "text_content": "Please wire transfer funds immediately",
                    "content_analysis_score": 0.9
                }
            }
            
            await handle_content_analysis_for_intent(intent_message)
            
            # Verify intent recognition was triggered
            mock_publish.assert_called()

    # Module 4: Deepfake Authentication Tests
    @pytest.mark.asyncio
    async def test_image_deepfake_detection(self, setup_test_environment):
        """Test image deepfake detection."""
        with patch('src.event_bus.producer.kafka_producer.publish', new_callable=AsyncMock) as mock_publish:
            image_message = {
                "event_type": "MEDIA_FOR_ANALYSIS",
                "data": {
                    "communication_id": "test_comm_123",
                    "comm_type": "image",
                    "media_path": "data/test_image.jpg"
                }
            }
            
            await handle_preprocessed_communication_for_image_deepfake(image_message)
            
            # Verify image deepfake detection was triggered
            mock_publish.assert_called()

    @pytest.mark.asyncio
    async def test_voice_deepfake_detection(self, setup_test_environment):
        """Test voice deepfake detection."""
        with patch('src.event_bus.producer.kafka_producer.publish', new_callable=AsyncMock) as mock_publish:
            voice_message = {
                "event_type": "MEDIA_FOR_ANALYSIS",
                "data": {
                    "communication_id": "test_comm_123",
                    "comm_type": "voice",
                    "media_path": "data/test_audio.wav"
                }
            }
            
            await handle_preprocessed_communication_for_voice_deepfake(voice_message)
            
            # Verify voice deepfake detection was triggered
            mock_publish.assert_called()

    @pytest.mark.asyncio
    async def test_video_deepfake_detection(self, setup_test_environment):
        """Test video deepfake detection."""
        with patch('src.event_bus.producer.kafka_producer.publish', new_callable=AsyncMock) as mock_publish:
            video_message = {
                "event_type": "MEDIA_FOR_ANALYSIS",
                "data": {
                    "communication_id": "test_comm_123",
                    "comm_type": "video",
                    "media_path": "data/test_video.mp4"
                }
            }
            
            await handle_preprocessed_communication_for_video_deepfake(video_message)
            
            # Verify video deepfake detection was triggered
            mock_publish.assert_called()

    @pytest.mark.asyncio
    async def test_multimodal_fusion(self, setup_test_environment):
        """Test multimodal deepfake fusion."""
        with patch('src.event_bus.producer.kafka_producer.publish', new_callable=AsyncMock) as mock_publish:
            fusion_message = {
                "event_type": "DEEPFAKE_AUTH_RESULT",
                "data": {
                    "communication_id": "test_comm_123",
                    "image_deepfake_score": 0.7,
                    "voice_deepfake_score": 0.8,
                    "video_deepfake_score": 0.6
                }
            }
            
            await handle_deepfake_module_results_for_fusion(fusion_message)
            
            # Verify multimodal fusion was triggered
            mock_publish.assert_called()

    # Module 5: Fusion Decision Tests
    @pytest.mark.asyncio
    async def test_fusion_engine(self, setup_test_environment):
        """Test fusion engine decision making."""
        with patch('src.event_bus.producer.kafka_producer.publish', new_callable=AsyncMock) as mock_publish:
            fusion_message = {
                "event_type": "ANALYSIS_RESULT",
                "data": {
                    "communication_id": "test_comm_123",
                    "context_score": 0.8,
                    "content_score": 0.9,
                    "deepfake_score": 0.7
                }
            }
            
            await handle_all_analysis_results_for_fusion(fusion_message)
            
            # Verify fusion was triggered
            mock_publish.assert_called()

    @pytest.mark.asyncio
    async def test_decision_maker(self, setup_test_environment):
        """Test decision maker."""
        with patch('src.event_bus.producer.kafka_producer.publish', new_callable=AsyncMock) as mock_publish:
            decision_message = {
                "event_type": "FINAL_RISK_ASSESSMENT_COMPLETED",
                "data": {
                    "communication_id": "test_comm_123",
                    "overall_risk_score": 0.9,
                    "risk_level": "CRITICAL"
                }
            }
            
            await handle_fusion_decisions_for_final_action(decision_message)
            
            # Verify decision making was triggered
            mock_publish.assert_called()

    @pytest.mark.asyncio
    async def test_score_aggregator(self, setup_test_environment):
        """Test score aggregation."""
        aggregator = ScoreAggregator()
        
        scores = {
            "context_score": 0.8,
            "content_score": 0.9,
            "deepfake_score": 0.7
        }
        
        weights = {
            "context_score": 0.3,
            "content_score": 0.4,
            "deepfake_score": 0.3
        }
        
        result = aggregator.aggregate_scores(scores, weights)
        
        # Verify score aggregation
        assert isinstance(result, float)
        assert 0.0 <= result <= 1.0

    @pytest.mark.asyncio
    async def test_threat_classifier(self, setup_test_environment):
        """Test threat classification."""
        classifier = ThreatClassifier()
        
        # Test different risk levels
        assert classifier.classify_risk_level(0.95) == "CRITICAL"
        assert classifier.classify_risk_level(0.75) == "HIGH"
        assert classifier.classify_risk_level(0.45) == "MEDIUM"
        assert classifier.classify_risk_level(0.15) == "LOW"
        assert classifier.classify_risk_level(0.05) == "SAFE"

    @pytest.mark.asyncio
    async def test_explainability_generator(self, setup_test_environment):
        """Test explainability generation."""
        generator = ExplainabilityGenerator()
        
        explanation = generator.generate_explanation(
            overall_risk_score=0.8,
            risk_level="HIGH",
            detected_threats=["phishing", "deepfake"],
            fusion_details={"context_score": 0.8, "content_score": 0.9}
        )
        
        # Verify explanation generation
        assert isinstance(explanation, str)
        assert len(explanation) > 0

    # Module 6: Monitoring Alerting Tests
    @pytest.mark.asyncio
    async def test_alert_manager(self, setup_test_environment):
        """Test alert management."""
        with patch('src.event_bus.producer.kafka_producer.publish', new_callable=AsyncMock) as mock_publish:
            alert_message = {
                "event_type": "FINAL_RISK_ASSESSMENT_COMPLETED",
                "data": {
                    "communication_id": "test_comm_123",
                    "risk_level": "CRITICAL",
                    "overall_risk_score": 0.9
                }
            }
            
            await handle_fusion_decisions_for_alerting(alert_message)
            
            # Verify alert was triggered
            mock_publish.assert_called()

    @pytest.mark.asyncio
    async def test_communication_blocker(self, setup_test_environment):
        """Test communication blocking."""
        with patch('src.event_bus.producer.kafka_producer.publish', new_callable=AsyncMock) as mock_publish:
            block_message = {
                "event_type": "FINAL_RISK_ASSESSMENT_COMPLETED",
                "data": {
                    "communication_id": "test_comm_123",
                    "risk_level": "CRITICAL",
                    "overall_risk_score": 0.95
                }
            }
            
            await handle_fusion_decisions_for_blocking(block_message)
            
            # Verify blocking was triggered
            mock_publish.assert_called()

    @pytest.mark.asyncio
    async def test_counter_engagement(self, setup_test_environment):
        """Test counter engagement."""
        with patch('src.event_bus.producer.kafka_producer.publish', new_callable=AsyncMock) as mock_publish:
            counter_message = {
                "event_type": "SECURITY_ALERT",
                "data": {
                    "communication_id": "test_comm_123",
                    "risk_level": "CRITICAL",
                    "detected_threats": ["phishing", "deepfake"]
                }
            }
            
            await handle_fusion_decisions_for_counter_engagement(counter_message)
            
            # Verify counter engagement was triggered
            mock_publish.assert_called()

    @pytest.mark.asyncio
    async def test_soar_integration(self, setup_test_environment):
        """Test SOAR integration."""
        with patch('src.event_bus.producer.kafka_producer.publish', new_callable=AsyncMock) as mock_publish:
            soar_message = {
                "event_type": "SECURITY_ALERT",
                "data": {
                    "communication_id": "test_comm_123",
                    "risk_level": "HIGH",
                    "overall_score": 0.8,
                    "detected_threats": ["phishing"]
                }
            }
            
            await handle_fusion_decisions_for_soar_integration(soar_message)
            
            # Verify SOAR integration was triggered
            mock_publish.assert_called()

    @pytest.mark.asyncio
    async def test_user_notification(self, setup_test_environment):
        """Test user notification."""
        with patch('src.event_bus.producer.kafka_producer.publish', new_callable=AsyncMock) as mock_publish:
            notification_message = {
                "event_type": "SECURITY_ALERT",
                "data": {
                    "communication_id": "test_comm_123",
                    "risk_level": "MEDIUM",
                    "recipient_id": "user@test.com"
                }
            }
            
            await handle_fusion_decisions_for_user_notification(notification_message)
            
            # Verify user notification was triggered
            mock_publish.assert_called()

    # Module 7: Feedback MLOps Tests
    @pytest.mark.asyncio
    async def test_data_annotation(self, setup_test_environment):
        """Test data annotation."""
        with patch('src.event_bus.producer.kafka_producer.publish', new_callable=AsyncMock) as mock_publish:
            annotation_message = {
                "event_type": "HUMAN_FEEDBACK",
                "data": {
                    "communication_id": "test_comm_123",
                    "is_true_positive": True,
                    "correct_risk_level": "HIGH"
                }
            }
            
            await handle_human_feedback_for_data_annotation(annotation_message)
            
            # Verify data annotation was triggered
            mock_publish.assert_called()

    @pytest.mark.asyncio
    async def test_human_review(self, setup_test_environment):
        """Test human review."""
        with patch('src.event_bus.producer.kafka_producer.publish', new_callable=AsyncMock) as mock_publish:
            review_message = {
                "event_type": "HUMAN_FEEDBACK",
                "data": {
                    "communication_id": "test_comm_123",
                    "review_notes": "Confirmed phishing attempt",
                    "reviewer_id": "analyst@test.com"
                }
            }
            
            await handle_human_feedback_for_review(review_message)
            
            # Verify human review was triggered
            mock_publish.assert_called()

    @pytest.mark.asyncio
    async def test_model_retraining(self, setup_test_environment):
        """Test model retraining."""
        with patch('src.event_bus.producer.kafka_producer.publish', new_callable=AsyncMock) as mock_publish:
            retraining_message = {
                "event_type": "RETRAINING_TRIGGER",
                "data": {
                    "model_type": "deepfake_detector",
                    "performance_threshold": 0.85,
                    "current_performance": 0.82
                }
            }
            
            await handle_retraining_triggers_for_model_retraining(retraining_message)
            
            # Verify model retraining was triggered
            mock_publish.assert_called()

    @pytest.mark.asyncio
    async def test_performance_monitoring(self, setup_test_environment):
        """Test performance monitoring."""
        with patch('src.event_bus.producer.kafka_producer.publish', new_callable=AsyncMock) as mock_publish:
            metrics_message = {
                "event_type": "SYSTEM_METRICS",
                "data": {
                    "processing_time_avg": 150.0,
                    "throughput_per_second": 100.0,
                    "error_rate": 0.02
                }
            }
            
            await handle_system_metrics_for_performance_monitoring(metrics_message)
            
            # Verify performance monitoring was triggered
            mock_publish.assert_called()

    # Optimization Module Tests
    @pytest.mark.asyncio
    async def test_performance_optimizer(self, setup_test_environment):
        """Test performance optimizer."""
        optimizer = PerformanceOptimizer()
        
        # Test text processing optimization
        text_data = {
            "communication_id": "test_comm_123",
            "comm_type": "email",
            "text_content": "Urgent action required immediately"
        }
        
        result = await optimizer.optimize_processing_pipeline(text_data)
        
        # Verify optimization was applied
        assert "optimization_applied" in result
        assert "processing_time_ms" in result

    @pytest.mark.asyncio
    async def test_advanced_fraud_detector(self, setup_test_environment, sample_communication_data):
        """Test advanced fraud detector."""
        detector = AdvancedFraudDetector()
        
        result = await detector.detect_fraud_comprehensive(sample_communication_data)
        
        # Verify fraud detection was performed
        assert hasattr(result, 'communication_id')
        assert hasattr(result, 'overall_risk_score')
        assert hasattr(result, 'risk_level')
        assert hasattr(result, 'detected_fraud_types')
        assert hasattr(result, 'processing_time_ms')

    # Integration Tests
    @pytest.mark.asyncio
    async def test_end_to_end_email_processing(self, setup_test_environment):
        """Test complete end-to-end email processing pipeline."""
        with patch('src.event_bus.producer.kafka_producer.publish', new_callable=AsyncMock) as mock_publish, \
             patch('src.database.crud_operations.get_ingested_message', new_callable=AsyncMock) as mock_get_record, \
             patch('src.database.crud_operations.update_ingested_message', new_callable=AsyncMock) as mock_update_record, \
             patch('src.database.connection_manager.get_session', new_callable=AsyncMock) as mock_get_session:
            
            # Mock database session
            mock_session = AsyncMock()
            mock_get_session.return_value.__aenter__.return_value = mock_session
            
            # Mock communication record
            mock_record = MagicMock()
            mock_record.communication_id = "test_comm_123"
            mock_record.comm_type = "email"
            mock_get_record.return_value = mock_record
            
            # Test email ingestion
            ingestor = EmailIngestor()
            await ingestor.fetch_emails(simulate_email_count=1)
            
            # Verify ingestion
            assert mock_publish.call_count >= 1
            
            # Test preprocessing
            email_message = {
                "event_type": "NEW_COMMUNICATION_RAW",
                "data": {
                    "communication_id": "test_comm_123",
                    "comm_type": "email",
                    "sender_id": "test@sender.com",
                    "recipient_id": "test@recipient.com",
                    "timestamp": datetime.utcnow().isoformat(),
                    "subject": "Urgent Action Required",
                    "text_content": "Your account has been suspended. Click here to verify immediately."
                }
            }
            
            await handle_raw_communication(email_message)
            
            # Verify preprocessing
            assert mock_update_record.called

    @pytest.mark.asyncio
    async def test_end_to_end_media_processing(self, setup_test_environment):
        """Test complete end-to-end media processing pipeline."""
        with patch('src.event_bus.producer.kafka_producer.publish', new_callable=AsyncMock) as mock_publish:
            # Test video ingestion and processing
            ingestor = VoiceVideoIngestor()
            await ingestor.ingest_file("data/test_video.mp4", "video", "video@test.com", "recipient@test.com")
            
            # Verify video ingestion
            assert mock_publish.call_count >= 1
            
            # Test video preprocessing
            video_message = {
                "event_type": "NEW_COMMUNICATION_RAW",
                "data": {
                    "communication_id": "test_comm_123",
                    "comm_type": "video",
                    "sender_id": "video@test.com",
                    "recipient_id": "recipient@test.com",
                    "timestamp": datetime.utcnow().isoformat(),
                    "file_name": "test_video.mp4",
                    "raw_data_path": "data/test_video.mp4"
                }
            }
            
            await handle_raw_communication(video_message)
            
            # Verify video preprocessing
            assert mock_publish.call_count >= 2

    @pytest.mark.asyncio
    async def test_fraud_detection_integration(self, setup_test_environment, sample_communication_data):
        """Test fraud detection integration with all modules."""
        with patch('src.event_bus.producer.kafka_producer.publish', new_callable=AsyncMock) as mock_publish:
            # Test advanced fraud detector
            detector = AdvancedFraudDetector()
            fraud_result = await detector.detect_fraud_comprehensive(sample_communication_data)
            
            # Verify fraud detection
            assert fraud_result.overall_risk_score > 0.0
            assert len(fraud_result.detected_fraud_types) > 0
            
            # Test performance optimizer
            optimizer = PerformanceOptimizer()
            optimized_result = await optimizer.optimize_processing_pipeline(sample_communication_data)
            
            # Verify optimization
            assert optimized_result["optimization_applied"] == True

    # Performance Tests
    @pytest.mark.asyncio
    async def test_processing_performance(self, setup_test_environment):
        """Test processing performance under load."""
        optimizer = PerformanceOptimizer()
        
        # Test multiple communications
        test_data = [
            {
                "communication_id": f"test_comm_{i}",
                "comm_type": "email",
                "text_content": f"Test email {i} with urgent content"
            }
            for i in range(5)
        ]
        
        start_time = asyncio.get_event_loop().time()
        
        # Process all communications
        tasks = [optimizer.optimize_processing_pipeline(data) for data in test_data]
        results = await asyncio.gather(*tasks)
        
        end_time = asyncio.get_event_loop().time()
        total_time = end_time - start_time
        
        # Verify performance
        assert len(results) == 5
        assert total_time < 5.0  # Should complete within 5 seconds
        
        # Check performance summary
        summary = optimizer.get_performance_summary()
        assert "average_processing_time_ms" in summary
        assert "throughput_per_second" in summary

    @pytest.mark.asyncio
    async def test_concurrent_processing(self, setup_test_environment):
        """Test concurrent processing capabilities."""
        detector = AdvancedFraudDetector()
        
        # Create multiple test communications
        test_communications = [
            {
                "communication_id": f"test_comm_{i}",
                "comm_type": "email",
                "sender_id": f"sender{i}@test.com",
                "recipient_id": f"recipient{i}@test.com",
                "timestamp": datetime.utcnow().isoformat(),
                "subject": f"Test Email {i}",
                "text_content": f"This is test email {i} with urgent content requiring immediate action."
            }
            for i in range(5)
        ]
        
        # Process concurrently
        start_time = asyncio.get_event_loop().time()
        tasks = [detector.detect_fraud_comprehensive(comm) for comm in test_communications]
        results = await asyncio.gather(*tasks)
        end_time = asyncio.get_event_loop().time()
        
        # Verify concurrent processing
        assert len(results) == 5
        assert end_time - start_time < 10.0  # Should complete within 10 seconds
        
        # Verify all results are valid
        for result in results:
            assert hasattr(result, 'communication_id')
            assert hasattr(result, 'overall_risk_score')
            assert hasattr(result, 'processing_time_ms')

    # Error Handling Tests
    @pytest.mark.asyncio
    async def test_error_handling(self, setup_test_environment):
        """Test error handling in various modules."""
        # Test with invalid data
        invalid_data = {
            "communication_id": "invalid_comm",
            "comm_type": "invalid_type",
            "text_content": None
        }
        
        detector = AdvancedFraudDetector()
        result = await detector.detect_fraud_comprehensive(invalid_data)
        
        # Verify error handling
        assert result.overall_risk_score == 0.0
        assert result.risk_level == "UNKNOWN"
        assert "Error" in result.explanation

    @pytest.mark.asyncio
    async def test_missing_file_handling(self, setup_test_environment):
        """Test handling of missing files."""
        with patch('src.event_bus.producer.kafka_producer.publish', new_callable=AsyncMock) as mock_publish:
            ingestor = VoiceVideoIngestor()
            
            # Test with non-existent file
            try:
                await ingestor.ingest_file("non_existent_file.mp4", "video", "test@test.com", "recipient@test.com")
                # Should not reach here
                assert False, "Should have raised an exception"
            except Exception as e:
                # Should handle missing file gracefully
                assert "non_existent_file.mp4" in str(e)

    # Configuration Tests
    @pytest.mark.asyncio
    async def test_configuration_loading(self, setup_test_environment):
        """Test configuration loading and validation."""
        from src.config.settings import settings
        
        # Verify essential settings are loaded
        assert hasattr(settings, 'DATABASE_URL')
        assert hasattr(settings, 'KAFKA_BOOTSTRAP_SERVERS')
        assert hasattr(settings, 'DEBUG_MODE')

    @pytest.mark.asyncio
    async def test_constants_validation(self, setup_test_environment):
        """Test constants validation."""
        # Verify essential constants are defined
        assert TOPIC_INGESTION is not None
        assert TOPIC_PREPROCESSED is not None
        assert TOPIC_ANALYSIS_RESULTS is not None
        assert TOPIC_DEEPFAKE_AUTH_RESULTS is not None
        assert TOPIC_FUSION_DECISION is not None
        assert TOPIC_THREAT_ALERTS is not None

if __name__ == "__main__":
    # Run the comprehensive test suite
    pytest.main([__file__, "-v", "--tb=short"]) 