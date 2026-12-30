import asyncio
import importlib
import sys
import types
from unittest.mock import AsyncMock, patch

import pytest


@pytest.fixture(autouse=True)
def restore_modules():
    with patch.dict(sys.modules):
        yield


def _clear_modules(*module_names):
    for name in module_names:
        sys.modules.pop(name, None)


def test_handlers_delegate_and_reuse_singletons():
    preprocessor_calls = []
    anomaly_inits = {"count": 0}
    anomaly_calls = []

    preprocessor_module = types.ModuleType("src.module1_ingestion.preprocessor")

    async def preprocess(message):
        preprocessor_calls.append(message)

    preprocessor_module.handle_raw_communication = preprocess
    sys.modules["src.module1_ingestion.preprocessor"] = preprocessor_module

    anomaly_module = types.ModuleType("src.module2_context_anomaly.anomaly_detector")

    class ContextAnomalyDetector:
        def __init__(self):
            anomaly_inits["count"] += 1

        async def process_communication(self, message):
            anomaly_calls.append(message)

    anomaly_module.ContextAnomalyDetector = ContextAnomalyDetector
    sys.modules["src.module2_context_anomaly.anomaly_detector"] = anomaly_module

    logger_module = types.ModuleType("src.utils.logger")

    class DummyLogger:
        def info(self, *args, **kwargs):
            return None

        def warning(self, *args, **kwargs):
            return None

        def debug(self, *args, **kwargs):
            return None

        def error(self, *args, **kwargs):
            return None

        def critical(self, *args, **kwargs):
            return None

        def exception(self, *args, **kwargs):
            return None

    logger_module.get_logger = lambda *_args, **_kwargs: DummyLogger()
    sys.modules["src.utils.logger"] = logger_module

    _clear_modules("src.handlers")
    handlers = importlib.import_module("src.handlers")

    async def run():
        await handlers.handle_raw_communication({"event_type": "NEW_COMMUNICATION_RAW"})
        await handlers.handle_preprocessed_communication_for_context_anomaly({"communication_id": "c1"})
        await handlers.handle_preprocessed_communication_for_context_anomaly({"communication_id": "c2"})

    asyncio.run(run())

    assert len(preprocessor_calls) == 1
    assert anomaly_inits["count"] == 1
    assert [m["communication_id"] for m in anomaly_calls] == ["c1", "c2"]


def test_main_registers_canonical_consumers_and_starts_one_consumer_per_spec():
    fastapi_module = types.ModuleType("fastapi")

    class FastAPI:
        def __init__(self, *args, **kwargs):
            self.mounted = []

        def mount(self, path, app):
            self.mounted.append((path, app))

        def get(self, *args, **kwargs):
            def decorator(func):
                return func

            return decorator

    fastapi_module.FastAPI = FastAPI
    sys.modules["fastapi"] = fastapi_module

    dashboard_api_module = types.ModuleType("src.dashboard_app.api")
    dashboard_api_module.app = object()
    sys.modules["src.dashboard_app.api"] = dashboard_api_module

    config_module = types.ModuleType("src.config.settings")
    config_module.settings = types.SimpleNamespace(BASELINE_HISTORY_DAYS=30)
    sys.modules["src.config.settings"] = config_module

    logger_module = types.ModuleType("src.utils.logger")

    class DummyLogger:
        def info(self, *args, **kwargs):
            return None

        def warning(self, *args, **kwargs):
            return None

        def debug(self, *args, **kwargs):
            return None

        def error(self, *args, **kwargs):
            return None

        def critical(self, *args, **kwargs):
            return None

        def exception(self, *args, **kwargs):
            return None

    logger_module.get_logger = lambda *_args, **_kwargs: DummyLogger()
    sys.modules["src.utils.logger"] = logger_module

    db_module = types.ModuleType("src.database.connection_manager")

    async def create_db_and_tables():
        return None

    db_module.create_db_and_tables = create_db_and_tables
    sys.modules["src.database.connection_manager"] = db_module

    producer_module = types.ModuleType("src.event_bus.producer")

    class DummyProducer:
        def __init__(self):
            self._connected = False

        async def connect(self):
            self._connected = True

        async def disconnect(self):
            self._connected = False

    producer_module.event_producer = DummyProducer()
    sys.modules["src.event_bus.producer"] = producer_module

    consumer_module = types.ModuleType("src.event_bus.consumer")

    class DummyKafkaConsumer:
        def __init__(self, group_id=None, callback_func=None, topic=None):
            self.group_id = group_id
            self.callback_func = callback_func
            self.topic = topic
            self._running = False
            self._connected = False
            self._consumer_task = None

        async def consume(self, topics=None, group_id=None, handler=None):
            self._connected = True
            self._running = True
            self._consumer_task = asyncio.create_task(asyncio.Event().wait())

        async def disconnect(self):
            self._running = False
            self._connected = False
            if self._consumer_task:
                self._consumer_task.cancel()
                await asyncio.gather(self._consumer_task, return_exceptions=True)

    consumer_module.KafkaConsumer = DummyKafkaConsumer
    sys.modules["src.event_bus.consumer"] = consumer_module

    baseline_module = types.ModuleType("src.module2_context_anomaly.baseline_generator")

    class BaselineGenerator:
        async def generate_baselines(self, days_for_history=30):
            return None

    baseline_module.BaselineGenerator = BaselineGenerator
    sys.modules["src.module2_context_anomaly.baseline_generator"] = baseline_module

    handlers_module = types.ModuleType("src.handlers")

    async def _noop(_message):
        return None

    for name in [
        "handle_all_analysis_results_for_fusion",
        "handle_context_anomaly_results_for_llm",
        "handle_deepfake_module_results_for_fusion",
        "handle_feedback_for_retraining",
        "handle_fusion_decisions_for_alerting",
        "handle_fusion_decisions_for_annotation",
        "handle_fusion_decisions_for_blocking",
        "handle_fusion_decisions_for_final_action",
        "handle_preprocessed_communication_for_context_anomaly",
        "handle_preprocessed_communication_for_image_deepfake",
        "handle_preprocessed_communication_for_topic_drift",
        "handle_preprocessed_communication_for_video_deepfake",
        "handle_preprocessed_communication_for_voice_deepfake",
        "handle_raw_communication",
        "handle_soar_alerts_for_counter_engagement",
        "handle_soar_alerts_for_integration",
        "handle_soar_alerts_for_user_notification",
        "handle_content_analysis_for_intent",
        "handle_content_analysis_for_sentiment",
    ]:
        setattr(handlers_module, name, _noop)
    monitor_started = []
    monitor_stopped = []

    async def monitor(name):
        monitor_started.append(name)
        try:
            await asyncio.Event().wait()
        finally:
            monitor_stopped.append(name)

    handlers_module._fusion_engine = lambda: types.SimpleNamespace(
        _timeout_monitor=lambda: monitor("fusion")
    )
    handlers_module._performance_monitor = lambda: types.SimpleNamespace(
        _monitoring_loop=lambda interval: monitor(f"performance:{interval}")
    )
    sys.modules["src.handlers"] = handlers_module

    constants_module = types.ModuleType("src.utils.constants")
    constants_module.TOPIC_ALERTS = "alerts"
    constants_module.TOPIC_ANALYSIS_RESULTS = "analysis-results"
    constants_module.TOPIC_DEEPFAKE_AUTH_RESULTS = "deepfake-auth-results"
    constants_module.TOPIC_FUSED_DEEPFAKE_RESULTS = "fused-deepfake-results"
    constants_module.TOPIC_HUMAN_FEEDBACK = "human-feedback"
    constants_module.TOPIC_PROCESSED_MEDIA_COMMUNICATIONS = "processed-media"
    constants_module.TOPIC_RAW_COMMUNICATIONS = "raw-communications"
    constants_module.TOPIC_RETRAINING_TRIGGERS = "retraining-trigger-events"
    sys.modules["src.utils.constants"] = constants_module

    _clear_modules("src.main")
    main = importlib.import_module("src.main")

    async def run():
        assert (await main.health_check())["status"] == "degraded"
        async with main.lifespan(main.orchestrator_app):
            await asyncio.sleep(0)
            assert len(main._consumer_instances) == len(main.CONSUMER_SPECS)
            assert len(main._consumer_tasks) == len(main.CONSUMER_SPECS)
            assert any(
                spec["topics"] == [constants_module.TOPIC_ANALYSIS_RESULTS]
                for spec in main.CONSUMER_SPECS
            )
            health = await main.health_check()
            assert health["status"] == "operational"
            assert health["active_consumer_instances"] == len(main.CONSUMER_SPECS)
            main._consumer_instances[0]._running = False
            assert (await main.health_check())["status"] == "degraded"
            main._consumer_instances[0]._running = True
            consumer_task = main._consumer_instances[0]._consumer_task
            consumer_task.cancel()
            await asyncio.gather(consumer_task, return_exceptions=True)
            assert (await main.health_check())["active_consumer_instances"] == len(main.CONSUMER_SPECS) - 1
            main._consumer_instances[0]._consumer_task = asyncio.create_task(asyncio.Event().wait())
            producer_module.event_producer._connected = False
            assert (await main.health_check())["status"] == "degraded"
            producer_module.event_producer._connected = True
            assert sorted(monitor_started) == ["fusion", "performance:3600"]
        assert main._consumer_instances == []
        assert main._consumer_tasks == []
        assert sorted(monitor_stopped) == ["fusion", "performance:3600"]

    asyncio.run(run())


@pytest.mark.parametrize("comm_type", ["email", "image", "voice", "video"])
@pytest.mark.parametrize("entrypoint", ["handler", "method"])
def test_preprocessor_preserves_analysis_fields(comm_type, entrypoint, monkeypatch):
    from tests.test_event_contract_normalization import _install_dependency_stubs

    _install_dependency_stubs()
    producer = types.ModuleType("src.event_bus.producer")
    sys.modules["src.event_bus.producer"] = producer
    producer.event_producer = types.SimpleNamespace(publish=AsyncMock())
    consumer = types.ModuleType("src.event_bus.consumer")
    consumer.KafkaConsumer = object
    sys.modules["src.event_bus.consumer"] = consumer
    _clear_modules("src.module1_ingestion.preprocessor")
    module = importlib.import_module("src.module1_ingestion.preprocessor")

    async def session():
        yield object()

    monkeypatch.setattr(module, "get_session", session)
    monkeypatch.setattr(module, "get_ingested_message", AsyncMock(return_value=object()))
    monkeypatch.setattr(module, "update_ingested_message", AsyncMock())
    monkeypatch.setattr(module.Preprocessor, "_move_media_to_processed_storage", AsyncMock(return_value="/processed"))

    data = {
        "communication_id": "c1", "comm_type": comm_type, "raw_data_path": "/raw",
        "text_content": "urgent message", "sender": "sender", "recipient": "recipient",
        "timestamp": "2025-01-01", "metadata": {"subject": "hello"},
    }
    handler = module.handle_raw_communication if entrypoint == "handler" else module.Preprocessor().preprocess_communication
    asyncio.run(handler({"event_type": "NEW_COMMUNICATION_RAW", "data": data}))
    args, _ = producer.event_producer.publish.await_args
    topic, event = args
    assert topic == (module.TOPIC_ANALYSIS_RESULTS if comm_type == "email" else module.TOPIC_PROCESSED_MEDIA_COMMUNICATIONS)
    assert event["event_type"] == ("TEXT_FOR_ANALYSIS" if comm_type == "email" else "MEDIA_FOR_ANALYSIS")
    assert event["data"]["text_content"] == data["text_content"]
    assert event["data"]["sender"] == data["sender"]
    assert event["data"]["recipient"] == data["recipient"]
    assert event["data"]["metadata"] == data["metadata"]
    assert event["data"]["media_path"] == ("/raw" if comm_type == "email" else "/processed")
    assert event["media_path"] == event["data"]["media_path"]


def test_fusion_timeout_monitor_processes_incomplete_results():
    from tests.test_event_contract_normalization import _import_with_stubs

    module = _import_with_stubs("src.module5_fusion_decision.fusion_engine")
    engine = module.FusionEngine.__new__(module.FusionEngine)
    engine.processing_timeout_seconds = 0.1
    engine.pending_communications = {
        "c1": {"timestamp": module.time.time(), "results": {}, "record_comm_type": "email"}
    }

    async def run():
        fused = asyncio.Event()
        engine._perform_fusion = AsyncMock(side_effect=lambda *args: fused.set())
        monitor = asyncio.create_task(engine._timeout_monitor())
        try:
            await asyncio.wait_for(fused.wait(), timeout=2)
            engine._perform_fusion.assert_awaited_once()
            assert "c1" not in engine.pending_communications
        finally:
            monitor.cancel()
            await asyncio.gather(monitor, return_exceptions=True)

    asyncio.run(run())
