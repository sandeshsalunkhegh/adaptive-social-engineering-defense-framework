import asyncio
import importlib
import sys
import types
from collections import defaultdict
from types import SimpleNamespace
from unittest.mock import AsyncMock

def _install_dependency_stubs():
    if "pydantic_settings" not in sys.modules:
        pydantic_settings = types.ModuleType("pydantic_settings")

        class BaseSettings:
            pass

        def settings_config_dict(**kwargs):
            return dict(**kwargs)

        pydantic_settings.BaseSettings = BaseSettings
        pydantic_settings.SettingsConfigDict = settings_config_dict
        sys.modules["pydantic_settings"] = pydantic_settings

    if "aiokafka" not in sys.modules:
        aiokafka = types.ModuleType("aiokafka")

        class AIOKafkaConsumer:
            pass

        class AIOKafkaProducer:
            pass

        aiokafka.AIOKafkaConsumer = AIOKafkaConsumer
        aiokafka.AIOKafkaProducer = AIOKafkaProducer
        sys.modules["aiokafka"] = aiokafka

    if "transformers" not in sys.modules:
        transformers = types.ModuleType("transformers")

        class _AutoTokenizer:
            @staticmethod
            def from_pretrained(*args, **kwargs):
                return object()

        class _AutoModelForSequenceClassification:
            @staticmethod
            def from_pretrained(*args, **kwargs):
                return object()

        def pipeline(*args, **kwargs):
            return lambda *_a, **_kw: [{"label": "POSITIVE", "score": 0.99}]

        transformers.AutoTokenizer = _AutoTokenizer
        transformers.AutoModelForSequenceClassification = _AutoModelForSequenceClassification
        transformers.pipeline = pipeline
        sys.modules["transformers"] = transformers

    if "transformers.pipelines.base" not in sys.modules:
        transformers_pipelines_base = types.ModuleType("transformers.pipelines.base")

        class PipelineException(Exception):
            pass

        transformers_pipelines_base.PipelineException = PipelineException
        sys.modules["transformers.pipelines.base"] = transformers_pipelines_base

    if "src.database.connection_manager" not in sys.modules:
        connection_manager = types.ModuleType("src.database.connection_manager")

        async def get_session():
            if False:
                yield None

        connection_manager.get_session = get_session
        sys.modules["src.database.connection_manager"] = connection_manager

    if "src.database.crud_operations" not in sys.modules:
        crud_operations = types.ModuleType("src.database.crud_operations")

        async def get_ingested_message(*args, **kwargs):
            return None

        async def update_ingested_message(*args, **kwargs):
            return None

        crud_operations.get_ingested_message = get_ingested_message
        crud_operations.update_ingested_message = update_ingested_message
        sys.modules["src.database.crud_operations"] = crud_operations

    if "src.database.models" not in sys.modules:
        models = types.ModuleType("src.database.models")

        class CommunicationRecord:
            pass

        models.CommunicationRecord = CommunicationRecord
        sys.modules["src.database.models"] = models


def _import_with_stubs(module_name: str):
    _install_dependency_stubs()
    sys.modules.pop(module_name, None)
    return importlib.import_module(module_name)


def test_llm_analyzer_publishes_canonical_content_result_event():
    module = _import_with_stubs("src.module3_content_analysis.llm_analyzer")
    analyzer = module.LLMAnalyzer.__new__(module.LLMAnalyzer)

    async def fake_get_session():
        yield object()

    module.get_session = fake_get_session
    module.update_ingested_message = AsyncMock()
    module.event_producer.publish = AsyncMock()

    asyncio.run(analyzer._publish_results("comm-1", 0.81, ["urgent_keywords_in_content"], {}, "summary"))

    _, message = module.event_producer.publish.await_args.args[:2]
    assert message["event_type"] == "CONTENT_ANALYSIS_RESULT"
    assert message["data"]["communication_id"] == "comm-1"
    assert message["data"]["content_analysis_score"] == 0.81
    assert message["content_analysis_score"] == 0.81


def test_sentiment_and_intent_publish_canonical_event_shapes():
    sentiment_module = _import_with_stubs("src.module3_content_analysis.sentiment_analyzer")
    intent_module = _import_with_stubs("src.module3_content_analysis.intent_recognizer")

    sentiment = sentiment_module.SentimentAnalyzer.__new__(sentiment_module.SentimentAnalyzer)
    intent = intent_module.IntentRecognizer.__new__(intent_module.IntentRecognizer)

    async def fake_get_session():
        yield object()

    sentiment_module.get_session = fake_get_session
    sentiment_module.update_ingested_message = AsyncMock()
    shared_publish = AsyncMock()
    sentiment_module.event_producer.publish = shared_publish

    intent_module.get_session = fake_get_session
    intent_module.update_ingested_message = AsyncMock()
    intent_module.event_producer.publish = shared_publish

    asyncio.run(sentiment._publish_results("comm-2", "POSITIVE", 0.93, {"source": "test"}))
    asyncio.run(intent._publish_results("comm-3", "phishing_credential_harvesting", 0.88, [], {"source": "test"}))

    published_messages = [call.args[1] for call in shared_publish.await_args_list]
    sentiment_message = next(m for m in published_messages if m["communication_id"] == "comm-2")
    intent_message = next(m for m in published_messages if m["communication_id"] == "comm-3")

    assert sentiment_message["event_type"] == "CONTENT_ANALYSIS_RESULT"
    assert sentiment_message["data"]["sentiment_label"] == "POSITIVE"
    assert sentiment_message["data"]["sentiment_score"] == 0.93

    assert intent_message["event_type"] == "INTENT_RECOGNITION_RESULT"
    assert intent_message["data"]["recognized_intent"] == "phishing_credential_harvesting"
    assert intent_message["data"]["intent_confidence"] == 0.88


def test_fusion_engine_normalizes_and_merges_legacy_with_canonical_events():
    module = _import_with_stubs("src.module5_fusion_decision.fusion_engine")
    engine = module.FusionEngine.__new__(module.FusionEngine)
    engine.pending_communications = defaultdict(
        lambda: {"timestamp": 0, "results": {}, "record_comm_type": None}
    )
    engine.processing_timeout_seconds = 180

    checked = []

    async def fake_check_and_fuse(comm_id):
        checked.append(comm_id)

    engine._check_and_fuse = fake_check_and_fuse
    engine.pending_communications["comm-4"]["record_comm_type"] = "email"

    async def run_flow():
        await engine._process_incoming_result(
            {
                "event_type": "CONTENT_ANALYSIS_RESULT",
                "communication_id": "comm-4",
                "data": {
                    "communication_id": "comm-4",
                    "content_analysis_score": 0.3,
                    "detected_content_anomalies": ["first_signal"],
                },
            }
        )
        await engine._process_incoming_result(
            {
                "event_type": "LLM_ANALYSIS_COMPLETED",
                "communication_id": "comm-4",
                "llm_analysis_score": 0.8,
                "detected_content_anomalies": ["second_signal"],
            }
        )
        await asyncio.sleep(0)

    asyncio.run(run_flow())

    merged = engine.pending_communications["comm-4"]["results"]["CONTENT_ANALYSIS_RESULT"]["data"]
    assert merged["content_analysis_score"] == 0.8
    assert set(merged["detected_content_anomalies"]) == {"first_signal", "second_signal"}
    assert checked.count("comm-4") >= 2


def test_fusion_engine_ignores_unmapped_events():
    module = _import_with_stubs("src.module5_fusion_decision.fusion_engine")
    engine = module.FusionEngine.__new__(module.FusionEngine)
    engine.pending_communications = defaultdict(
        lambda: {"timestamp": 0, "results": {}, "record_comm_type": None}
    )
    engine.processing_timeout_seconds = 180
    engine._check_and_fuse = AsyncMock()

    asyncio.run(
        engine._process_incoming_result(
            {"event_type": "UNRELATED_EVENT", "communication_id": "comm-5", "data": {}}
        )
    )

    assert "comm-5" not in engine.pending_communications


def test_multimodal_fusion_publishes_canonical_deepfake_result_shape():
    module = _import_with_stubs("src.module4_deepfake_auth.multimodal_fusion")
    fusion = module.MultimodalFusion.__new__(module.MultimodalFusion)
    module.update_ingested_message = AsyncMock()
    module.event_producer.publish = AsyncMock()

    record = SimpleNamespace(communication_id="comm-6", comm_type="video")
    scores_and_artifacts = {
        "image_score": 0.7,
        "image_artifacts": ["face_swap"],
        "voice_score": 0.6,
        "voice_artifacts": ["voice_clone"],
        "video_score": 0.4,
        "video_artifacts": ["lip_sync"],
    }

    asyncio.run(fusion._perform_fusion(record, scores_and_artifacts, session=object()))

    topic, message = module.event_producer.publish.await_args.args[:2]
    assert topic == module.TOPIC_FUSED_DEEPFAKE_RESULTS
    assert message["event_type"] == "FINAL_DEEPFAKE_FUSION_RESULT"
    assert message["communication_id"] == "comm-6"
    assert "data" in message
    assert message["data"]["communication_id"] == "comm-6"
    assert message["overall_deepfake_score"] == message["data"]["overall_deepfake_score"]
