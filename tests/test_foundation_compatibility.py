import asyncio
import importlib
import os
import sys
import tempfile
import types
from unittest.mock import AsyncMock


def _install_base_stubs():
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

    if "sqlalchemy.ext.asyncio" not in sys.modules:
        sqlalchemy_ext_asyncio = types.ModuleType("sqlalchemy.ext.asyncio")

        class AsyncSession:
            pass

        sqlalchemy_ext_asyncio.AsyncSession = AsyncSession
        sys.modules["sqlalchemy.ext.asyncio"] = sqlalchemy_ext_asyncio

    if "sqlalchemy.future" not in sys.modules:
        sqlalchemy_future = types.ModuleType("sqlalchemy.future")
        sqlalchemy_future.select = lambda *args, **kwargs: None
        sys.modules["sqlalchemy.future"] = sqlalchemy_future

    if "sqlmodel" not in sys.modules:
        sqlmodel = types.ModuleType("sqlmodel")

        class SQLModel:
            def __init_subclass__(cls, **kwargs):
                return super().__init_subclass__()

            def __init__(self, **kwargs):
                for key, value in kwargs.items():
                    setattr(self, key, value)

        def Field(default=None, default_factory=None, **kwargs):
            if default is not None:
                return default
            if default_factory is not None:
                return default_factory()
            return None

        def Relationship(*args, **kwargs):
            return None

        sqlmodel.SQLModel = SQLModel
        sqlmodel.Field = Field
        sqlmodel.Relationship = Relationship
        sys.modules["sqlmodel"] = sqlmodel


def _import_module(module_name, extra_stubs=None, clear_modules=None):
    _install_base_stubs()
    for name in clear_modules or []:
        sys.modules.pop(name, None)
    if extra_stubs:
        for name, module in extra_stubs.items():
            sys.modules[name] = module
    sys.modules.pop(module_name, None)
    return importlib.import_module(module_name)


def test_constants_exceptions_and_producer_aliases():
    constants = _import_module("src.utils.constants")
    exceptions = _import_module("src.utils.exceptions")
    producer = _import_module("src.event_bus.producer")

    assert constants.TOPIC_CONTENT_ANALYSIS_RESULTS == constants.TOPIC_ANALYSIS_RESULTS
    assert constants.STATUS_PREPROCESSED == "PREPROCESSED"
    assert hasattr(exceptions, "MediaProcessingError")
    assert producer.kafka_producer is producer.event_producer


def test_consumer_backward_compatible_constructor_and_two_arg_consume():
    consumer_mod = _import_module("src.event_bus.consumer")
    seen = {}

    class DummyConsumer:
        def subscribe(self, topics):
            seen["topics"] = topics

    async def handler(_):
        return None

    async def run():
        consumer = consumer_mod.KafkaConsumer(
            topic="initial-topic",
            group_id="legacy-group",
            callback_func=handler,
        )
        consumer._connected = True
        consumer._consumer = DummyConsumer()
        consumer._consumption_loop = AsyncMock(return_value=None)

        await consumer.consume("legacy-topic", handler)
        await asyncio.sleep(0)

        assert consumer._default_topics == ["initial-topic"]
        assert consumer._group_id == "legacy-group"
        assert consumer._callback_func is handler
        assert seen["topics"] == ["legacy-topic"]

    asyncio.run(run())


def test_consumer_start_and_close_legacy_shims():
    consumer_mod = _import_module("src.event_bus.consumer")

    async def run():
        consumer = consumer_mod.KafkaConsumer(topic="topic-a", group_id="group-a", callback_func=lambda _: None)
        consumer.consume = AsyncMock(side_effect=lambda *args, **kwargs: None)
        consumer._consumer_task = asyncio.create_task(asyncio.sleep(0))

        await consumer.start_consuming()
        consumer.consume.assert_awaited_once()

        consumer.disconnect = AsyncMock()
        await consumer.close()
        consumer.disconnect.assert_awaited_once()

    asyncio.run(run())


def test_crud_compatibility_aliases_and_status_helper():
    crud = _import_module(
        "src.database.crud_operations",
        clear_modules=["src.database.models", "src.database.crud_operations"],
    )

    assert crud.add_communication_record is crud.create_communication_record
    assert crud.get_ingested_message is crud.get_communication_record
    assert crud.update_ingested_message is crud.update_communication_record
    assert crud.get_all_ingested_messages is crud.get_all_communication_records

    async def run():
        crud.update_communication_record = AsyncMock(return_value="updated")
        result = await crud.update_communication_record_status("session", "comm-1", "PREPROCESSED")
        crud.update_communication_record.assert_awaited_once_with(
            "session",
            "comm-1",
            {"status": "PREPROCESSED"},
        )
        assert result == "updated"

    asyncio.run(run())


def test_model_alias_and_legacy_properties():
    models = _import_module("src.database.models", clear_modules=["src.database.models"])

    record = models.CommunicationRecord(
        communication_id="comm-1",
        source_type="email",
        sender_id="a@example.com",
        recipient_id="b@example.com",
    )

    assert models.IngestedMessage is models.CommunicationRecord

    assert record.comm_type == "email"
    record.comm_type = "chat"
    assert record.source_type == "chat"

    assert record.sender == "a@example.com"
    record.sender = "x@example.com"
    assert record.sender_id == "x@example.com"

    assert record.recipient == "b@example.com"
    record.recipient = "y@example.com"
    assert record.recipient_id == "y@example.com"

    record.content_summary = "summary"
    assert record.text_content == "summary"

    record.deepfake_score = 0.77
    assert record.overall_deepfake_score == 0.77

    record.deepfake_fusion_details = "details"
    assert record.deepfake_fusion_artifacts == "details"


def test_ingestors_emit_normalized_sender_recipient_and_text_fields():
    email_mod = _import_module("src.module1_ingestion.email_ingestor")
    chat_mod = _import_module("src.module1_ingestion.chat_ingestor")
    voice_mod = _import_module("src.module1_ingestion.voice_video_ingestor")

    async def run():
        email_mod.event_producer.publish = AsyncMock()
        chat_mod.event_producer.publish = AsyncMock()
        voice_mod.event_producer.publish = AsyncMock()

        await email_mod.EmailIngestor().fetch_emails(simulate_email_count=1)
        _, email_event = email_mod.event_producer.publish.await_args.args[:2]
        email_data = email_event["data"]
        assert email_data["sender_id"] == email_data["sender"]
        assert email_data["recipient_id"] == email_data["recipient"]
        assert email_data["text_content"] == email_data["body"]

        await chat_mod.ChatIngestor().fetch_chat_messages(simulate_message_count=1)
        _, chat_event = chat_mod.event_producer.publish.await_args.args[:2]
        chat_data = chat_event["data"]
        assert chat_data["sender_id"] == chat_data["sender"]
        assert chat_data["recipient_id"] == chat_data["recipient"]
        assert chat_data["text_content"] == chat_data["message_text"]

        with tempfile.NamedTemporaryFile(delete=False, suffix=".wav") as temp_file:
            temp_file.write(b"dummy-audio")
            temp_path = temp_file.name
        try:
            await voice_mod.VoiceVideoIngestor().ingest_file(temp_path, "voice", "sender", "recipient")
            _, voice_event = voice_mod.event_producer.publish.await_args.args[:2]
            voice_data = voice_event["data"]
            assert voice_data["sender_id"] == voice_data["sender"]
            assert voice_data["recipient_id"] == voice_data["recipient"]
        finally:
            if os.path.exists(temp_path):
                os.remove(temp_path)

    asyncio.run(run())


def test_preprocessor_accepts_both_raw_and_ingested_event_names():
    connection_manager = types.ModuleType("src.database.connection_manager")

    async def get_session():
        yield object()

    connection_manager.get_session = get_session

    crud_stub = types.ModuleType("src.database.crud_operations")

    async def get_ingested_message(*args, **kwargs):
        return object()

    async def update_ingested_message(*args, **kwargs):
        return None

    crud_stub.get_ingested_message = get_ingested_message
    crud_stub.update_ingested_message = update_ingested_message

    preprocessor = _import_module(
        "src.module1_ingestion.preprocessor",
        extra_stubs={
            "src.database.connection_manager": connection_manager,
            "src.database.crud_operations": crud_stub,
        },
        clear_modules=["src.module1_ingestion.preprocessor"],
    )

    async def run():
        async def fake_get_session():
            yield object()

        preprocessor.get_session = fake_get_session
        preprocessor.get_ingested_message = AsyncMock(return_value=object())
        preprocessor.update_ingested_message = AsyncMock()
        preprocessor.event_producer.publish = AsyncMock()

        payload = {
            "data": {
                "communication_id": "comm-99",
                "comm_type": "email",
                "raw_data_path": None,
                "metadata": {},
            }
        }

        await preprocessor.handle_raw_communication({"event_type": "NEW_COMMUNICATION_RAW", **payload})
        await preprocessor.handle_raw_communication({"event_type": "NEW_COMMUNICATION_INGESTED", **payload})

        assert preprocessor.event_producer.publish.await_count == 2
        for call in preprocessor.event_producer.publish.await_args_list:
            topic, event = call.args[:2]
            assert topic == preprocessor.TOPIC_ANALYSIS_RESULTS
            assert event["event_type"] == "TEXT_FOR_ANALYSIS"
            assert event["communication_id"] == "comm-99"

    asyncio.run(run())
