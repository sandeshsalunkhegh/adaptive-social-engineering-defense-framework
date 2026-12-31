import asyncio
import importlib
import json
import sys
import types
import math
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest


@pytest.fixture(scope="module", autouse=True)
def database_dependencies():
    prefixes = ("sqlmodel", "sqlalchemy.ext.asyncio", "sqlalchemy.future", "src.database.")
    saved = {
        name: module for name, module in sys.modules.items()
        if any(name == prefix or name.startswith(prefix + ".") for prefix in prefixes[:-1])
        or name.startswith("src.database.")
    }
    if "sqlmodel" in saved and not hasattr(saved["sqlmodel"], "Session"):
        for name in saved:
            sys.modules.pop(name, None)
    global create_engine, inspect, text, Session, SQLModel, select
    global COMMUNICATION_RECORD_MIGRATIONS, _migrate_communication_record_columns, CommunicationRecord
    from sqlalchemy import create_engine, inspect, text
    from sqlmodel import Session, SQLModel, select
    from src.database.connection_manager import (
        COMMUNICATION_RECORD_MIGRATIONS,
        _migrate_communication_record_columns,
    )
    from src.database.models import CommunicationRecord
    yield
    for name in list(sys.modules):
        if (any(name == prefix or name.startswith(prefix + ".") for prefix in prefixes[:-1])
                or name.startswith("src.database.")):
            sys.modules.pop(name, None)
    sys.modules.update(saved)


def test_existing_database_migration_preserves_records():
    engine = create_engine("sqlite://")
    SQLModel.metadata.create_all(engine)
    with Session(engine) as session:
        now = datetime.now(timezone.utc)
        session.add(CommunicationRecord(
            communication_id="existing", source_type="video",
            sender_id="sender", recipient_id="recipient",
            ingested_at=now, processed_at=now, created_at=now, updated_at=now,
        ))
        session.commit()

    with engine.begin() as connection:
        for column in COMMUNICATION_RECORD_MIGRATIONS:
            connection.execute(text(f'ALTER TABLE communicationrecord DROP COLUMN "{column}"'))
        _migrate_communication_record_columns(connection)
        _migrate_communication_record_columns(connection)
        assert set(COMMUNICATION_RECORD_MIGRATIONS) <= {
            column["name"] for column in inspect(connection).get_columns("communicationrecord")
        }

    with Session(engine) as session:
        record = session.exec(select(CommunicationRecord)).one()
        assert record.communication_id == "existing"
        assert record.sender_id == "sender"
        assert record.deepfake_diagnostics is None
        now = datetime.now(timezone.utc)
        session.add(CommunicationRecord(
            communication_id="new", source_type="voice",
            sender_id="sender", recipient_id="recipient",
            ingested_at=now, processed_at=now, created_at=now, updated_at=now,
        ))
        session.commit()
        assert len(session.exec(select(CommunicationRecord)).all()) == 2


@pytest.fixture
def voice_module(monkeypatch):
    numpy = types.ModuleType("numpy")
    numpy.array = object
    for name, module in (
        ("numpy", numpy),
        ("librosa", types.ModuleType("librosa")),
        ("soundfile", types.ModuleType("soundfile")),
    ):
        monkeypatch.setitem(sys.modules, name, module)
    sys.modules.pop("src.module4_deepfake_auth.voice_authenticator", None)
    module = importlib.import_module("src.module4_deepfake_auth.voice_authenticator")
    yield module
    sys.modules.pop("src.module4_deepfake_auth.voice_authenticator", None)


@pytest.mark.parametrize("order", [("voice", "video"), ("video", "voice")])
def test_unavailable_audio_is_not_fused(monkeypatch, voice_module, order):
    from src.module4_deepfake_auth import multimodal_fusion as fusion

    record = CommunicationRecord(
        communication_id="video-1", source_type="video",
        sender_id="sender", recipient_id="recipient",
    )
    updates = []
    events = []

    async def get_session():
        yield object()

    async def get_record(*args):
        return record

    async def update_record(session, comm_id, values):
        updates.append(values)
        for key, value in values.items():
            setattr(record, key, value)
        return record

    async def publish(topic, message, **kwargs):
        events.append(message)

    for module in (voice_module, fusion):
        monkeypatch.setattr(module, "get_session", get_session)
        monkeypatch.setattr(module, "update_ingested_message", update_record)
        monkeypatch.setattr(module.event_producer, "publish", publish)
    monkeypatch.setattr(fusion, "get_ingested_message", get_record)

    async def run():
        voice = voice_module.VoiceAuthenticator()
        voice._load_audio_from_path = AsyncMock(side_effect=RuntimeError("no audio"))
        await voice.authenticate_voice({
            "event_type": "MEDIA_FOR_ANALYSIS",
            "data": {"communication_id": "video-1", "comm_type": "video", "media_path": "video.mp4"},
        })
        voice_event = events.pop()
        assert record.voice_deepfake_score is None
        assert voice_event["voice_deepfake_score"] is None
        assert not voice_event["modality_available"]
        video_event = {
            "event_type": "DEEPFAKE_AUTHENTICATION_COMPLETED",
            "communication_id": "video-1", "media_type": "video",
            "video_deepfake_score": 0.8, "detected_artifacts": ["video_artifact"],
        }
        processor = fusion.MultimodalFusion()
        for name in order:
            await processor.process_deepfake_result(voice_event if name == "voice" else video_event)

    asyncio.run(run())
    fused = [event for event in events if event["event_type"] == "FINAL_DEEPFAKE_FUSION_RESULT"]
    assert fused
    assert all(math.isclose(event["overall_deepfake_score"], 0.8) for event in fused)
    assert record.voice_deepfake_score is None
    assert json.loads(record.deepfake_diagnostics)["individual_scores"] == {
        "video_score": 0.8, "video_artifacts": ["video_artifact"]
    }


def test_voice_only_unavailable_does_not_publish_benign_fusion(monkeypatch):
    from src.module4_deepfake_auth import multimodal_fusion as fusion

    record = CommunicationRecord(
        communication_id="voice-1", source_type="voice",
        sender_id="sender", recipient_id="recipient",
    )

    async def get_session():
        yield object()

    async def update_record(session, comm_id, values):
        for key, value in values.items():
            setattr(record, key, value)

    monkeypatch.setattr(fusion, "get_session", get_session)
    monkeypatch.setattr(fusion, "get_ingested_message", AsyncMock(return_value=record))
    monkeypatch.setattr(fusion, "update_ingested_message", update_record)
    published = AsyncMock()
    monkeypatch.setattr(fusion.event_producer, "publish", published)
    asyncio.run(fusion.MultimodalFusion().process_deepfake_result({
        "event_type": "DEEPFAKE_AUTHENTICATION_COMPLETED", "communication_id": "voice-1",
        "media_type": "voice", "voice_deepfake_score": None, "modality_available": False,
    }))
    assert record.status == "ERROR"
    assert record.overall_deepfake_score is None
    published.assert_not_awaited()


def test_real_zero_voice_score_remains_available(monkeypatch):
    from src.module4_deepfake_auth import multimodal_fusion as fusion

    record = CommunicationRecord(
        communication_id="voice-2", source_type="voice",
        sender_id="sender", recipient_id="recipient",
    )

    async def get_session():
        yield object()

    async def update_record(session, comm_id, values):
        for key, value in values.items():
            setattr(record, key, value)

    monkeypatch.setattr(fusion, "get_session", get_session)
    monkeypatch.setattr(fusion, "get_ingested_message", AsyncMock(return_value=record))
    monkeypatch.setattr(fusion, "update_ingested_message", update_record)
    published = AsyncMock()
    monkeypatch.setattr(fusion.event_producer, "publish", published)
    asyncio.run(fusion.MultimodalFusion().process_deepfake_result({
        "event_type": "DEEPFAKE_AUTHENTICATION_COMPLETED", "communication_id": "voice-2",
        "media_type": "voice", "voice_deepfake_score": 0.0, "modality_available": True,
    }))
    assert record.voice_deepfake_score == 0.0
    assert published.await_args.args[1]["overall_deepfake_score"] == 0.0


def test_decision_and_dashboard_read_deepfake_diagnostics(monkeypatch):
    from src.module5_fusion_decision import decision_maker
    from src.module6_monitoring_alerting import dashboard_api

    diagnostics = {"individual_scores": {"video_score": 0.8}, "fused_modalities": ["video_score"]}
    record = CommunicationRecord(
        communication_id="comm-1", source_type="video",
        sender_id="sender", recipient_id="recipient",
        deepfake_diagnostics=json.dumps(diagnostics), fusion_details=json.dumps({"risk": 0.9}),
    )

    async def get_session():
        yield SimpleNamespace(execute=AsyncMock(return_value=SimpleNamespace(
            scalar_one_or_none=lambda: record,
        )))

    monkeypatch.setattr(decision_maker, "get_session", get_session)
    monkeypatch.setattr(decision_maker, "get_ingested_message", AsyncMock(return_value=record))
    monkeypatch.setattr(decision_maker, "update_ingested_message", AsyncMock())
    maker = decision_maker.DecisionMaker()
    maker._send_alert = AsyncMock()
    asyncio.run(maker.make_decision({
        "event_type": "FINAL_RISK_ASSESSMENT_COMPLETED", "communication_id": "comm-1",
        "risk_level": "MEDIUM", "overall_risk_score": 0.9,
        "fusion_details": {"risk": 0.9},
    }))
    assert maker._send_alert.await_args.args[4]["deepfake_fusion_details"] == diagnostics

    monkeypatch.setattr(dashboard_api, "get_session", get_session)
    with dashboard_api.app.app_context():
        response = asyncio.run(dashboard_api.get_communication_details("comm-1"))
    assert response.get_json()["deepfake_fusion_details"] == diagnostics
    assert response.get_json()["fusion_details"] == {"risk": 0.9}


def test_decision_maker_emits_governance_controls(monkeypatch):
    from src.module5_fusion_decision import decision_maker

    record = CommunicationRecord(
        communication_id="gov-1", source_type="email",
        sender_id="sender", recipient_id="recipient",
        deepfake_diagnostics=json.dumps({}),
    )

    async def get_session():
        yield object()

    update_mock = AsyncMock(return_value=record)
    monkeypatch.setattr(decision_maker, "get_session", get_session)
    monkeypatch.setattr(decision_maker, "get_ingested_message", AsyncMock(return_value=record))
    monkeypatch.setattr(decision_maker, "update_ingested_message", update_mock)

    maker = decision_maker.DecisionMaker()
    maker._send_alert = AsyncMock()
    maker._trigger_automated_response = AsyncMock()
    asyncio.run(maker.make_decision({
        "event_type": "FINAL_RISK_ASSESSMENT_COMPLETED",
        "communication_id": "gov-1",
        "risk_level": "HIGH",
        "overall_risk_score": 0.82,
        "detected_threats": ["phishing"],
        "fusion_details": {"risk": 0.82},
    }))

    governance = maker._send_alert.await_args.args[-1]
    assert governance["policy_version"] == "v1"
    assert governance["requires_human_review"] is True
    assert set(governance["allowed_automated_actions"]) == {"alert", "soar", "counter_engage"}

    update_fields = update_mock.await_args.args[2]
    assert update_fields["decision"] == "GENERATE_ALERT"
    assert json.loads(update_fields["fusion_details"])["governance_controls"]["policy_version"] == "v1"
    assert json.loads(update_fields["fusion_details"])["response_enforcement"]["execution_status"] == "PENDING"


def test_decision_maker_critical_decision_is_alert_with_block_intent(monkeypatch):
    from src.module5_fusion_decision import decision_maker

    record = CommunicationRecord(
        communication_id="gov-2", source_type="email",
        sender_id="sender", recipient_id="recipient",
        deepfake_diagnostics=json.dumps({}),
    )

    async def get_session():
        yield object()

    update_mock = AsyncMock(return_value=record)
    monkeypatch.setattr(decision_maker, "get_session", get_session)
    monkeypatch.setattr(decision_maker, "get_ingested_message", AsyncMock(return_value=record))
    monkeypatch.setattr(decision_maker, "update_ingested_message", update_mock)

    maker = decision_maker.DecisionMaker()
    maker._send_alert = AsyncMock()
    maker._trigger_automated_response = AsyncMock()
    asyncio.run(maker.make_decision({
        "event_type": "FINAL_RISK_ASSESSMENT_COMPLETED",
        "communication_id": "gov-2",
        "risk_level": "CRITICAL",
        "overall_risk_score": 0.95,
        "detected_threats": ["deepfake"],
        "fusion_details": {"risk": 0.95},
    }))

    update_fields = update_mock.await_args.args[2]
    assert update_fields["decision"] == "GENERATE_ALERT"
    response_enforcement = json.loads(update_fields["fusion_details"])["response_enforcement"]
    assert "block" in response_enforcement["intended_actions"]
    assert response_enforcement["execution_status"] == "PENDING"


def test_communication_blocker_respects_governance_actions(monkeypatch):
    from src.module6_monitoring_alerting import communication_blocker

    monkeypatch.setenv("ENABLE_COMMUNICATION_BLOCKING", "true")
    blocker = communication_blocker.CommunicationBlocker()
    blocker._block_email = AsyncMock()

    message = {
        "event_type": "SECURITY_ALERT",
        "communication_id": "gov-block-1",
        "risk_level": "CRITICAL",
        "governance": {"allowed_automated_actions": ["alert"]},
        "details": {
            "comm_type": "email",
            "sender_id": "sender@test.com",
            "recipient_id": "recipient@test.com",
            "subject": "Test",
        },
    }

    asyncio.run(blocker.handle_block_request(message))
    blocker._block_email.assert_not_awaited()

    message["governance"]["allowed_automated_actions"] = ["alert", "block"]
    asyncio.run(blocker.handle_block_request(message))
    blocker._block_email.assert_awaited_once()

    blocker._block_email.reset_mock()
    message["governance"] = None
    asyncio.run(blocker.handle_block_request(message))
    blocker._block_email.assert_not_awaited()

    blocker._block_email.reset_mock()
    message.pop("governance")
    asyncio.run(blocker.handle_block_request(message))
    blocker._block_email.assert_awaited_once()


def test_soar_integrator_respects_governance_actions(monkeypatch):
    from src.module6_monitoring_alerting import soar_integrator

    integrator = soar_integrator.SOARIntegrator()
    integrator._create_soar_incident = AsyncMock(return_value="INC-1")

    message = {
        "event_type": "SECURITY_ALERT",
        "communication_id": "gov-soar-1",
        "risk_level": "HIGH",
        "overall_score": 0.8,
        "detected_threats": ["phishing"],
        "governance": {"allowed_automated_actions": []},
        "details": {},
    }

    asyncio.run(integrator.integrate_with_soar(message))
    integrator._create_soar_incident.assert_not_awaited()

    integrator._create_soar_incident.reset_mock()
    message["governance"] = None
    asyncio.run(integrator.integrate_with_soar(message))
    integrator._create_soar_incident.assert_not_awaited()

    integrator._create_soar_incident.reset_mock()
    message.pop("governance")
    asyncio.run(integrator.integrate_with_soar(message))
    integrator._create_soar_incident.assert_awaited_once()


def test_counter_engagement_respects_governance_actions(monkeypatch):
    from src.module6_monitoring_alerting import counter_engagement_agent

    monkeypatch.setenv("ENABLE_COUNTER_ENGAGEMENT", "true")
    agent = counter_engagement_agent.CounterEngagementAgent()
    agent._send_counter_response = AsyncMock()

    message = {
        "event_type": "SECURITY_ALERT",
        "communication_id": "gov-counter-1",
        "risk_level": "HIGH",
        "detected_threats": ["phishing"],
        "governance": {"allowed_automated_actions": ["alert"]},
        "details": {
            "sender_id": "sender@test.com",
            "recipient_id": "recipient@test.com",
            "comm_type": "email",
        },
    }

    asyncio.run(agent.handle_counter_engagement_trigger(message))
    agent._send_counter_response.assert_not_awaited()

    agent._send_counter_response.reset_mock()
    message["governance"] = None
    asyncio.run(agent.handle_counter_engagement_trigger(message))
    agent._send_counter_response.assert_not_awaited()

    agent._send_counter_response.reset_mock()
    message.pop("governance")
    asyncio.run(agent.handle_counter_engagement_trigger(message))
    agent._send_counter_response.assert_awaited_once()
