import asyncio
from unittest.mock import AsyncMock

import pytest

from inkbox_claude import managed_work
from inkbox_claude.sessions import _Turn
from tests.test_sessions import make_session


def test_accepted_work_waits_for_turn_and_detached_children():
    async def run():
        session = make_session([])
        gate = asyncio.Event()
        work = managed_work.DeliveryWork()
        children = []

        async def turn(_):
            children.append(managed_work.spawn(gate.wait()))
            return "Finished"

        session._run_turn = turn
        with managed_work.scope((work,)):
            await session._queue.put(_Turn(text="synthetic", mode="sms"))
        work.seal()
        await session._drain()
        assert not work.done.done()
        gate.set()
        await children[0]
        assert await work.done is True

    asyncio.run(run())


def test_failed_work_does_not_claim_success_after_error_notice():
    async def run():
        session = make_session([])
        work = managed_work.DeliveryWork()
        session._run_turn = AsyncMock(side_effect=ValueError("synthetic"))
        session.close = AsyncMock()
        with managed_work.scope((work,)):
            await session._queue.put(_Turn(text="synthetic", mode="sms"))
        work.seal()
        await session._drain()
        assert await work.done is False

    asyncio.run(run())


def test_terminal_reply_settlement_preserves_uncertain_delivery(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from unittest.mock import Mock

    from inkbox_claude import sessions

    class Result:
        result = "Automatic fallback"
        session_id = None

    class Client:
        async def query(self, _text):
            pass

        async def receive_response(self):
            yield Result()

    monkeypatch.setattr(sessions, "ResultMessage", Result)

    async def run(lookup, expected):
        sent = []
        session = make_session(sent)
        session._ensure_client = AsyncMock(return_value=Client())
        remote = SimpleNamespace(terminal_replies=lambda **_: SimpleNamespace(lookup=lookup))
        session._mcp_bridge = SimpleNamespace(root=tmp_path, remote=remote, calls={})
        session.notify_activity = AsyncMock()
        work = managed_work.DeliveryWork()
        with managed_work.scope((work,)):
            await session._queue.put(_Turn(text="synthetic", mode="sms", reply_meta={"message_id": "inbound"}))
        work.seal()
        await session._drain()
        assert await work.done is expected
        assert sent == []
        if not expected:
            with pytest.raises(sessions._TerminalReplyUncertain):
                await asyncio.wait_for(session.run_consult("Voice consult"), timeout=1)
            assert sent == []

    asyncio.run(run(Mock(return_value={"state": "accepted"}), True))
    asyncio.run(run(Mock(return_value={"state": "pending", "submitted": True}), False))
    asyncio.run(run(Mock(side_effect=OSError("unreadable journal")), False))


def test_unconfirmed_reply_after_a_classified_error_keeps_the_delivery_unknown(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from unittest.mock import Mock

    from inkbox_claude import sessions

    class Result:
        result = "API Error: 402 payment_required"
        session_id = None
        is_error = True
        api_error_status = 402
        subtype = "success"

    class Client:
        async def query(self, _text):
            pass

        async def receive_response(self):
            yield Result()

    monkeypatch.setattr(sessions, "ResultMessage", Result)

    async def run():
        session = make_session([])
        session._ensure_client = AsyncMock(return_value=Client())
        remote = SimpleNamespace(terminal_replies=lambda **_: SimpleNamespace(lookup=Mock(return_value={"state": "pending", "submitted": True})))
        session._mcp_bridge = SimpleNamespace(root=tmp_path, remote=remote, calls={})
        session.notify_activity = AsyncMock()
        work = managed_work.DeliveryWork()
        with managed_work.scope((work,)):
            await session._queue.put(_Turn(text="synthetic", mode="sms", reply_meta={"message_id": "inbound"}))
        work.seal()
        await session._drain()
        assert await work.done is False
        assert (work.failure, work.uncertain) == (None, True)

    asyncio.run(run())


def _provider_error(error, status, text, *, tool=False, result=None):
    from claude_agent_sdk import AssistantMessage, ResultMessage, TextBlock, ToolUseBlock

    content = [ToolUseBlock(id="tool-1", name="Bash", input={"command": "true"})] if tool else []
    return [
        AssistantMessage(content=[*content, TextBlock(text=text)], model="synthetic", error=error),
        ResultMessage(subtype="success", duration_ms=1, duration_api_ms=1, is_error=True, num_turns=1,
                      session_id="synthetic-session", result=result or text, api_error_status=status),
    ]


PROVIDER_ERRORS = [
    (_provider_error("invalid_request", 400, 'API Error: 400 {"type":"error","error":{"type":"invalid_request_error",'
                     '"message":"Your credit balance is too low to access the API."}}'), "model_quota_exceeded"),
    (_provider_error("billing_error", None, "Credit exhausted"), "model_quota_exceeded"),
    (_provider_error("unknown", None, "Your credit balance is too low", result="Prompt failed"), "model_quota_exceeded"),
    (_provider_error("unknown", None, 'API Error: 402 {"error":{"code":"payment_required"}}'), "model_quota_exceeded"),
    (_provider_error("unknown", 403, 'API Error: 403 {"type":"error","error":{"type":"permission_error"}}'),
     "model_auth_failed"),
    (_provider_error("unknown", 529, 'API Error: 529 {"type":"error","error":{"type":"overloaded_error"}}', tool=True),
     "model_unavailable"),
    (_provider_error("rate_limit", 429, 'API Error: 429 {"error":{"code":"insufficient_quota"}}'), "model_quota_exceeded"),
    (_provider_error("rate_limit", 429, "API Error: 429 rate_limit_error"), "model_unavailable"),
    (_provider_error("server_error", 500, "API Error: 500 Internal server error"), "model_unavailable"),
]


class _Host:
    def __init__(self, messages):
        self.messages = messages

    async def query(self, _text):
        pass

    async def receive_response(self):
        for message in self.messages:
            yield message


@pytest.mark.parametrize(("messages", "code"), PROVIDER_ERRORS)
def test_provider_error_settles_delivery_as_classified_failure(messages, code):
    async def run():
        session = make_session([])
        session._ensure_client = AsyncMock(return_value=_Host(messages))
        work = managed_work.DeliveryWork()
        with managed_work.scope((work,)):
            await session._queue.put(_Turn(text="synthetic", mode="sms"))
        work.seal()
        await session._drain()
        assert await work.done is False
        assert (work.failure, work.uncertain) == (code, False)

    asyncio.run(run())


@pytest.mark.parametrize(("messages", "code"), PROVIDER_ERRORS[:1] + PROVIDER_ERRORS[3:4])
def test_failed_consult_carries_classification_through_spawned_work(messages, code):
    async def run():
        session = make_session([])
        session._ensure_client = AsyncMock(return_value=_Host(messages))
        work = managed_work.DeliveryWork()
        with managed_work.scope((work,)):
            task = managed_work.spawn(session.run_consult("synthetic", fail_on_error=True))
        work.seal()
        with pytest.raises(managed_work.ModelTurnError):
            await task
        assert await work.done is False
        assert (work.failure, work.uncertain) == (code, False)

    asyncio.run(run())


def test_rejected_login_settles_as_auth_failure():
    from claude_agent_sdk import AssistantMessage, TextBlock

    async def run():
        session = make_session([])
        session.close = AsyncMock()
        rejected = AssistantMessage(content=[TextBlock(text="Invalid API key")], model="synthetic",
                                    error="authentication_failed")
        session._ensure_client = AsyncMock(return_value=_Host([rejected]))
        work = managed_work.DeliveryWork()
        with managed_work.scope((work,)):
            await session._queue.put(_Turn(text="synthetic", mode="sms"))
        work.seal()
        await session._drain()
        assert await work.done is False
        assert (work.failure, work.uncertain) == ("model_auth_failed", False)

    asyncio.run(run())


def test_unclassified_turn_error_stays_uncertain():
    from claude_agent_sdk import ResultMessage

    async def run():
        session = make_session([])
        result = ResultMessage(subtype="error_during_execution", duration_ms=1, duration_api_ms=1, is_error=True,
                               num_turns=1, session_id="synthetic-session", result="Tool loop stopped")
        session._ensure_client = AsyncMock(return_value=_Host([result]))
        work = managed_work.DeliveryWork()
        with managed_work.scope((work,)):
            task = managed_work.spawn(session.run_consult("synthetic", fail_on_error=True))
        work.seal()
        with pytest.raises(RuntimeError):
            await task
        assert await work.done is False
        assert (work.failure, work.uncertain) == (None, True)

    asyncio.run(run())


def test_cancelled_turn_ignores_classification():
    async def run():
        work = managed_work.DeliveryWork()
        turn = _Turn(text="synthetic")
        with managed_work.scope((work,)):
            managed_work.attach(turn)
        managed_work.finish(turn, "cancelled", "model_unavailable")
        work.seal()
        assert await work.done is True
        assert work.failure is None

    asyncio.run(run())


def _late_auth():
    from claude_agent_sdk import AssistantMessage, TextBlock, ToolUseBlock

    return [AssistantMessage(content=[ToolUseBlock(id="tool-1", name="Bash", input={})], model="synthetic"),
            AssistantMessage(content=[TextBlock(text="Invalid API key")], model="synthetic",
                             error="authentication_failed")]


def _settle_with_receipt(tmp_path, messages, receipt):
    from types import SimpleNamespace
    from unittest.mock import Mock

    async def run():
        sent = []
        session = make_session(sent)
        session.close = AsyncMock()
        session.notify_activity = AsyncMock()
        session._ensure_client = AsyncMock(return_value=_Host(messages))
        if receipt is not None:
            replies = SimpleNamespace(lookup=Mock(return_value=receipt))
            remote = SimpleNamespace(terminal_replies=lambda **_: replies)
            session._mcp_bridge = SimpleNamespace(root=tmp_path, remote=remote, calls={})
        work = managed_work.DeliveryWork()
        with managed_work.scope((work,)):
            await session._queue.put(_Turn(text="synthetic", mode="sms", reply_meta={"message_id": "inbound"}))
        work.seal()
        await session._drain()
        return (await work.done, work.failure, work.uncertain), [item[1] for item in sent]
    return asyncio.run(run())


ACCEPTED = {"state": "accepted"}
UNCONFIRMED = {"state": "pending", "submitted": True}
REFUSAL = _provider_error("rate_limit", 429, "API Error: 429 rate_limit_error", tool=True)


@pytest.mark.parametrize("messages", [REFUSAL, _late_auth()], ids=["result_error", "late_auth"])
def test_refusal_after_an_accepted_reply_completes_without_an_apology(tmp_path, messages):
    assert _settle_with_receipt(tmp_path, messages, ACCEPTED) == ((True, None, False), [])


@pytest.mark.parametrize("messages", [REFUSAL, _late_auth()], ids=["result_error", "late_auth"])
def test_refusal_after_an_unconfirmed_reply_stays_unknown(tmp_path, messages):
    assert _settle_with_receipt(tmp_path, messages, UNCONFIRMED) == ((False, None, True), [])


def test_refusal_without_a_reply_sends_the_generic_apology_not_the_provider_text(tmp_path):
    from inkbox_claude.sessions import MODEL_FAILURE_REPLY

    state, sent = _settle_with_receipt(tmp_path, REFUSAL, None)
    assert state == (False, "model_unavailable", False)
    assert sent == [MODEL_FAILURE_REPLY]


REFUSAL_REASONS = {
    "included_credits_unavailable": (402, "payment_required", "payment required", "model_quota_exceeded"),
    "included_credits_exhausted": (402, "payment_required", "payment required", "model_quota_exceeded"),
    "spending_limit_reached": (402, "payment_required", "payment required", "model_quota_exceeded"),
    "model_capacity_reserved": (None, "capacity_reserved", "model capacity reserved", "model_quota_exceeded"),
    "customer_model_key_rejected": (None, "model_key_invalid", "model key invalid", "model_auth_failed"),
    "customer_credits_exhausted": (402, "payment_required", "payment required", "model_quota_exceeded"),
}


@pytest.mark.parametrize("reason", sorted(REFUSAL_REASONS))
def test_account_refusal_sends_the_sdk_reply(tmp_path, reason):
    from inkbox.model_refusals import MODEL_REFUSAL_REPLIES

    status, code, label, failure = REFUSAL_REASONS[reason]
    text = (f'API Error: {status or 400} {{"error":{{"code":"{code}","reason":"{reason}",'
            f'"message":"{label}: {reason}","request_id":"req-synthetic"}}}}')
    state, sent = _settle_with_receipt(tmp_path, _provider_error("unknown", status, text), None)
    assert state == (False, failure, False)
    assert sent == [MODEL_REFUSAL_REPLIES[reason]]


@pytest.mark.parametrize(("messages", "failure"), [
    (_provider_error("rate_limit", 429, 'API Error: 429 {"type":"error","error":{"type":"rate_limit_error","message":"slow down"}}'),
     "model_unavailable"),
    (_provider_error("unknown", 529, 'API Error: 529 {"type":"error","error":{"type":"overloaded_error","message":"Overloaded"}}'),
     "model_unavailable"),
    (_provider_error("unknown", 402, 'API Error: 402 {"error":{"code":"payment_required","reason":"some_new_reason"}}'),
     "model_quota_exceeded"),
])
def test_other_refusals_send_the_generic_reply_without_provider_text(tmp_path, messages, failure):
    from inkbox_claude.sessions import MODEL_FAILURE_REPLY

    state, sent = _settle_with_receipt(tmp_path, messages, None)
    assert state == (False, failure, False)
    assert sent == [MODEL_FAILURE_REPLY]
