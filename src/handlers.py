"""
Runtime handler adapters.

These handlers provide a stable function-based surface for the orchestrator and
delegate processing to module implementations.
"""

from typing import Any, Callable, Dict

from src.utils.logger import get_logger

logger = get_logger(__name__)

_COMPONENTS: Dict[str, Any] = {}


def _get_or_create(name: str, factory: Callable[[], Any]) -> Any:
    component = _COMPONENTS.get(name)
    if component is None:
        component = factory()
        _COMPONENTS[name] = component
        logger.info("Initialized handler component: %s", name)
    return component


def _context_anomaly_detector():
    from src.module2_context_anomaly.anomaly_detector import ContextAnomalyDetector

    return _get_or_create("context_anomaly_detector", ContextAnomalyDetector)


def _topic_drift_detector():
    from src.module2_context_anomaly.topic_drift_detector import TopicDriftDetector

    return _get_or_create("topic_drift_detector", TopicDriftDetector)


def _llm_analyzer():
    from src.module3_content_analysis.llm_analyzer import LLMAnalyzer

    return _get_or_create("llm_analyzer", LLMAnalyzer)


def _sentiment_analyzer():
    from src.module3_content_analysis.sentiment_analyzer import SentimentAnalyzer

    return _get_or_create("sentiment_analyzer", SentimentAnalyzer)


def _intent_recognizer():
    from src.module3_content_analysis.intent_recognizer import IntentRecognizer

    return _get_or_create("intent_recognizer", IntentRecognizer)


def _image_authenticator():
    from src.module4_deepfake_auth.image_authenticator import ImageAuthenticator

    return _get_or_create("image_authenticator", ImageAuthenticator)


def _voice_authenticator():
    from src.module4_deepfake_auth.voice_authenticator import VoiceAuthenticator

    return _get_or_create("voice_authenticator", VoiceAuthenticator)


def _video_authenticator():
    from src.module4_deepfake_auth.video_authenticator import VideoAuthenticator

    return _get_or_create("video_authenticator", VideoAuthenticator)


def _multimodal_fusion():
    from src.module4_deepfake_auth.multimodal_fusion import MultimodalFusion

    return _get_or_create("multimodal_fusion", MultimodalFusion)


def _fusion_engine():
    from src.module5_fusion_decision.fusion_engine import FusionEngine

    return _get_or_create("fusion_engine", FusionEngine)


def _decision_maker():
    from src.module5_fusion_decision.decision_maker import DecisionMaker

    return _get_or_create("decision_maker", DecisionMaker)


def _alert_manager():
    from src.module6_monitoring_alerting.alert_manager import AlertManager

    return _get_or_create("alert_manager", AlertManager)


def _communication_blocker():
    from src.module6_monitoring_alerting.communication_blocker import CommunicationBlocker

    return _get_or_create("communication_blocker", CommunicationBlocker)


def _user_notifier():
    from src.module6_monitoring_alerting.user_notifier import UserNotifier

    return _get_or_create("user_notifier", UserNotifier)


def _soar_integrator():
    from src.module6_monitoring_alerting.soar_integrator import SOARIntegrator

    return _get_or_create("soar_integrator", SOARIntegrator)


def _counter_engagement_agent():
    from src.module6_monitoring_alerting.counter_engagement_agent import CounterEngagementAgent

    return _get_or_create("counter_engagement_agent", CounterEngagementAgent)


def _data_annotator():
    from src.module7_feedback_mlops.data_annotator import DataAnnotator

    return _get_or_create("data_annotator", DataAnnotator)


def _model_retrainer():
    from src.module7_feedback_mlops.model_retrainer import ModelRetrainer

    return _get_or_create("model_retrainer", ModelRetrainer)


def _performance_monitor():
    from src.module7_feedback_mlops.performance_monitor import PerformanceMonitor

    return _get_or_create("performance_monitor", PerformanceMonitor)


async def handle_raw_communication(message: dict):
    from src.module1_ingestion.preprocessor import handle_raw_communication as _preprocess_raw

    await _preprocess_raw(message)


async def handle_preprocessed_communication_for_context_anomaly(message: dict):
    await _context_anomaly_detector().process_communication(message)


async def handle_preprocessed_communication_for_topic_drift(message: dict):
    await _topic_drift_detector().detect_topic_drift(message)


async def handle_context_anomaly_results_for_llm(message: dict):
    await _llm_analyzer().analyze_content(message)


async def handle_content_analysis_for_sentiment(message: dict):
    await _sentiment_analyzer().analyze_sentiment(message)


async def handle_content_analysis_for_intent(message: dict):
    await _intent_recognizer().recognize_intent(message)


async def handle_preprocessed_communication_for_image_deepfake(message: dict):
    await _image_authenticator().authenticate_image(message)


async def handle_preprocessed_communication_for_voice_deepfake(message: dict):
    await _voice_authenticator().authenticate_voice(message)


async def handle_preprocessed_communication_for_video_deepfake(message: dict):
    await _video_authenticator().authenticate_video(message)


async def handle_deepfake_module_results_for_fusion(message: dict):
    await _multimodal_fusion().process_deepfake_result(message)


async def handle_all_analysis_results_for_fusion(message: dict):
    await _fusion_engine()._process_incoming_result(message)


async def handle_fusion_decisions_for_final_action(message: dict):
    await _decision_maker().make_decision(message)


async def handle_fusion_decisions_for_alerting(message: dict):
    await _alert_manager().handle_alert_trigger(message)


async def handle_fusion_decisions_for_blocking(message: dict):
    await _communication_blocker().handle_block_request(message)


async def handle_soar_alerts_for_user_notification(message: dict):
    await _user_notifier().handle_notification_request(message)


async def handle_soar_alerts_for_integration(message: dict):
    await _soar_integrator().integrate_with_soar(message)


async def handle_soar_alerts_for_counter_engagement(message: dict):
    await _counter_engagement_agent().handle_counter_engagement_trigger(message)


async def handle_fusion_decisions_for_annotation(message: dict):
    await _data_annotator().process_feedback(message)


async def handle_feedback_for_retraining(message: dict):
    await _model_retrainer().handle_retraining_trigger(message)


async def handle_fusion_decisions_for_monitoring(message: dict):
    # Monitoring is periodic by design; this event-triggered path provides on-demand refresh.
    await _performance_monitor().calculate_metrics()
