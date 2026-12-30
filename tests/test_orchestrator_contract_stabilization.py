import asyncio
import importlib
import sys
import types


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

        async def consume(self, topics=None, group_id=None, handler=None):
            self._running = True

        async def disconnect(self):
            self._running = False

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
        "handle_fusion_decisions_for_monitoring",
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
        await main._start_consumers()
        assert len(main._consumer_instances) == len(main.CONSUMER_SPECS)
        assert len(main._consumer_tasks) == len(main.CONSUMER_SPECS)
        assert any(
            spec["topics"] == [constants_module.TOPIC_ANALYSIS_RESULTS]
            for spec in main.CONSUMER_SPECS
        )
        await main._stop_consumers()
        assert main._consumer_instances == []
        assert main._consumer_tasks == []

    asyncio.run(run())
