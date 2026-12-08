import asyncio
import json

import aiohttp.web
import pytest

from inkbox_claude import gateway as gateway_module
from inkbox_claude import managed_work
from inkbox_claude.config import BridgeConfig
from inkbox_claude.gateway import COMPUTER_EVENT_DIRECTIVE, InkboxGateway

COMPUTER_A = "3f1c2a8e-0000-4000-8000-00000000000a"
COMPUTER_B = "3f1c2a8e-0000-4000-8000-00000000000b"


@pytest.fixture(autouse=True)
def real_web(monkeypatch, tmp_path):
    monkeypatch.setattr(gateway_module, "web", aiohttp.web)
    monkeypatch.setenv("INKBOX_CLAUDE_HOME", str(tmp_path / ".inkbox-claude"))


class _Session:
    def __init__(self, sessions, chat_id, system_prompt_extra):
        self.sessions, self.chat_id, self.extra = sessions, chat_id, system_prompt_extra

    async def run_consult(self, prompt, **kwargs):
        self.sessions.turns.append((self.chat_id, prompt, self.extra))
        return "Noted."


class _Sessions:
    def __init__(self):
        self.turns = []

    def get(self, chat_id, system_prompt_extra=""):
        return _Session(self, chat_id, system_prompt_extra)


def _gateway():
    gw = InkboxGateway(BridgeConfig(identity="agent", signing_key="whsec_test", port=0))
    gw.sessions = _Sessions()
    return gw


def _envelope(event_type, computer_id, *, event_id, state, failure=None):
    data = {"computer_id": computer_id, "identity_id": "id-1", "agent_handle": "agent", "state": state}
    if failure:
        data["failure_category"] = failure
    return {"id": event_id, "event_type": event_type, "timestamp": "2026-12-04T10:00:00Z", "data": data}


async def _deliver(gw, envelope, request_id="r"):
    response = await gw._dispatch_verified(envelope, "inkbox", request_id)
    for _ in range(5):
        await asyncio.sleep(0)
    return response.status, json.loads(response.text)


def test_failed_event_runs_a_turn_in_the_computer_session():
    gw = _gateway()
    envelope = _envelope("computer.failed", COMPUTER_A, event_id="evt-1", state="failed", failure="disk_full")

    assert asyncio.run(_deliver(gw, envelope)) == (200, {"ok": True})

    [(chat_id, prompt, directive)] = gw.sessions.turns
    assert chat_id == f"computer:{COMPUTER_A}"
    assert directive == COMPUTER_EVENT_DIRECTIVE
    assert prompt.splitlines() == [
        f"[inkbox:computer event=computer.failed computer={COMPUTER_A}]",
        "Event: computer.failed",
        f"Computer: {COMPUTER_A}",
        "State: failed",
        "Failure category: disk_full",
        "At: 2026-12-04T10:00:00Z",
    ]


def test_events_share_one_session_per_computer_without_the_external_flag():
    gw = _gateway()
    assert gw.cfg.external_events_enabled is False

    async def scenario():
        await _deliver(gw, _envelope("computer.started", COMPUTER_A, event_id="evt-1", state="running"), "r1")
        await _deliver(gw, _envelope("computer.stopped", COMPUTER_A, event_id="evt-2", state="stopped"), "r2")
        await _deliver(gw, _envelope("computer.started", COMPUTER_B, event_id="evt-3", state="running"), "r3")

    asyncio.run(scenario())

    assert [turn[0] for turn in gw.sessions.turns] == [
        f"computer:{COMPUTER_A}", f"computer:{COMPUTER_A}", f"computer:{COMPUTER_B}",
    ]
    assert "Failure category" not in gw.sessions.turns[0][1]


def test_redelivered_event_runs_once():
    gw = _gateway()
    envelope = _envelope("computer.deleted", COMPUTER_A, event_id="evt-1", state="deleted")

    async def scenario():
        await _deliver(gw, envelope, "r1")
        return await _deliver(gw, envelope, "r2")

    assert asyncio.run(scenario()) == (200, {"ok": True, "deduped": True})
    assert len(gw.sessions.turns) == 1


def test_event_without_computer_id_is_ignored():
    gw = _gateway()
    envelope = {"id": "evt-1", "event_type": "computer.started", "data": {}}

    assert asyncio.run(_deliver(gw, envelope)) == (200, {"ok": True, "ignored": "no-computer-id"})
    assert gw.sessions.turns == []


def test_managed_delivery_waits_for_the_turn():
    gw = _gateway()
    envelope = _envelope("computer.paused", COMPUTER_B, event_id="evt-1", state="paused")

    async def scenario():
        work = managed_work.DeliveryWork()
        with managed_work.scope((work,)):
            await gw._dispatch_verified(envelope, "inkbox", "r")
        work.seal()
        return await asyncio.wait_for(work.done, 1)

    assert asyncio.run(scenario()) is True
    assert gw.sessions.turns[0][0] == f"computer:{COMPUTER_B}"


def test_computer_session_text_is_not_sent():
    gw = _gateway()

    # No identity is loaded, so any real send attempt would raise.
    asyncio.run(gw.send_to_contact(f"computer:{COMPUTER_A}", "Noted.", "sms", {"to": "+15550100"}))
    with pytest.raises(RuntimeError):
        asyncio.run(gw.send_to_contact("contact-1", "Noted.", "sms", {"to": "+15550100"}))


def _hosted_turn(monkeypatch, receive):
    from unittest.mock import AsyncMock

    from inkbox_claude import sessions
    from tests.test_sessions import make_session

    class Result:
        session_id = None

    class Client:
        async def query(self, _text):
            pass

        async def receive_response(self):
            async for message in receive(Result):
                yield message

    monkeypatch.setattr(sessions, "ResultMessage", Result)
    session = make_session([])
    session._ensure_client = AsyncMock(return_value=Client())
    session.close = AsyncMock()
    gw = _gateway()
    gw.sessions.get = lambda chat_id, system_prompt_extra="": session

    async def scenario():
        work = managed_work.DeliveryWork()
        with managed_work.scope((work,)):
            await gw._dispatch_verified(_envelope("computer.failed", COMPUTER_A, event_id="evt-1", state="failed"), "inkbox", "r")
        work.seal()
        return await asyncio.wait_for(work.done, 5), work.failure, work.uncertain

    return asyncio.run(scenario())


def test_unclassified_turn_error_does_not_complete_the_hosted_delivery(monkeypatch):
    async def receive(_result):
        raise RuntimeError("synthetic transport failure")
        yield

    assert _hosted_turn(monkeypatch, receive) == (False, None, True)


def test_unsuccessful_terminal_result_does_not_complete_the_hosted_delivery(monkeypatch):
    async def receive(result):
        message = result()
        message.result, message.is_error, message.subtype, message.api_error_status = "Tool loop failed", True, "error_during_execution", None
        yield message

    assert _hosted_turn(monkeypatch, receive) == (False, None, True)


def test_classified_turn_error_settles_the_hosted_delivery_with_its_code(monkeypatch):
    async def receive(result):
        message = result()
        message.result, message.is_error, message.subtype, message.api_error_status = "API Error: 402 payment_required", True, "success", 402
        yield message

    assert _hosted_turn(monkeypatch, receive) == (False, "model_quota_exceeded", False)
