import asyncio
import json
import os
from pathlib import Path

import pytest

from inkbox_claude import sessions as sessions_mod
from inkbox_claude import a2a_progress as progress_mod
from inkbox_claude.config import BridgeConfig
from inkbox_claude.delivery_policy import (
    sms_delivery_failure_policy,
    sms_tool_failure_kind,
)
from inkbox_claude.hosted_sms_guard import hosted_sms_attempt_state
from inkbox_claude.sessions import (
    ContactSession,
    _parse_index,
    _Turn,
    list_recent_sessions,
)


def make_session(sent, typing=None):
    async def send_fn(chat_id, text, mode, meta):
        sent.append((chat_id, text, mode, dict(meta)))

    typing_fn = None
    if typing is not None:
        async def typing_fn(chat_id, mode, meta):  # noqa: F811
            typing.append((chat_id, mode, dict(meta)))

    cfg = BridgeConfig(permission_timeout_s=2.0, project_dir="/tmp")
    return ContactSession(
        chat_id="contact-1",
        cfg=cfg,
        send_fn=send_fn,
        mcp_server=None,
        mcp_tool_names=[],
        identity_info={"handle": "t", "email": "", "phone": ""},
        typing_fn=typing_fn,
    )


def test_hosted_sms_preflight_is_durable_exact_target_and_single_use(
    tmp_path, monkeypatch,
):
    monkeypatch.setenv("INKBOX_CLAUDE_HOME", str(tmp_path))
    session = make_session([])
    session._turn_active = True
    session._current_hosted_sms_context = {
        "call_id": "call-1",
        "attempt": 1,
        "remote_phone": "+15551112222",
    }

    blocked = session.preflight_hosted_sms("+15559990000")
    assert blocked and blocked["kind"] == "terminal"
    assert blocked["message"].startswith("Hosted-call SMS target does not match")
    assert hosted_sms_attempt_state("call-1", 1) is None
    assert session.preflight_hosted_sms("+15551112222") is None
    assert hosted_sms_attempt_state("call-1", 1) == "pending"
    duplicate = session.preflight_hosted_sms("+15551112222")
    assert duplicate and duplicate["kind"] == "duplicate"
    assert "duplicate send blocked" in duplicate["message"]

    session.mark_tool_delivery("sms", "+15551112222")
    assert hosted_sms_attempt_state("call-1", 1) == "success"
    attempt_path = next((tmp_path / "hosted_sms_attempts").glob("*.json"))
    assert attempt_path.stat().st_mode & 0o777 == 0o600
    assert attempt_path.parent.stat().st_mode & 0o777 == 0o700

    restarted = make_session([])
    restarted._turn_active = True
    restarted._current_hosted_sms_context = dict(
        session._current_hosted_sms_context
    )
    duplicate = restarted.preflight_hosted_sms("+15551112222")
    assert duplicate and duplicate["kind"] == "duplicate"


def test_hosted_sms_recoverable_result_settles_reserved_attempt(
    tmp_path, monkeypatch,
):
    monkeypatch.setenv("INKBOX_CLAUDE_HOME", str(tmp_path))
    session = make_session([])
    session._turn_active = True
    session._current_hosted_sms_context = {
        "call_id": "call-2",
        "attempt": 1,
        "remote_phone": "+15551112222",
    }
    assert session.preflight_hosted_sms("+15551112222") is None

    session.mark_tool_failure(
        "sms",
        "+15551112222",
        "SMS message is too long; maximum is 1600 characters.",
    )

    assert hosted_sms_attempt_state("call-2", 1) == "recoverable"


def test_hosted_sms_terminal_preflight_failure_is_durably_settled(
    tmp_path, monkeypatch,
):
    class Forbidden(RuntimeError):
        error_code = "forbidden"

    monkeypatch.setenv("INKBOX_CLAUDE_HOME", str(tmp_path))
    session = make_session([])
    session._turn_active = True
    session._current_hosted_sms_context = {
        "call_id": "call-3",
        "attempt": 1,
        "remote_phone": "+15551112222",
    }

    blocked = session.preflight_hosted_sms("+15559990000")
    assert blocked and blocked["kind"] == "terminal"
    session.mark_tool_failure(
        "sms",
        "+15559990000",
        Forbidden(blocked["message"]),
    )

    assert hosted_sms_attempt_state("call-3", 1) == "terminal"
    assert session._current_tool_deliveries[-1].sent is False
    assert session._current_tool_deliveries[-1].error_kind == "terminal"


def test_abort_settles_queued_capture_future():
    # A consult/post-call/failure turn waiting in the queue must not hang when
    # the session is aborted (/stop, /clear) — its future settles to "".
    async def scenario():
        session = make_session([])
        loop = asyncio.get_running_loop()
        fut = loop.create_future()
        await session._queue.put(_Turn(text="do work", future=fut))

        await session._abort_in_flight()

        assert fut.done()
        assert fut.result() == ""
        assert session._queue.empty()

    asyncio.run(scenario())


def test_abort_settles_queued_detailed_capture_with_empty_tool_result():
    async def scenario():
        session = make_session([])
        loop = asyncio.get_running_loop()
        fut = loop.create_future()
        await session._queue.put(_Turn(
            text="do work",
            future=fut,
            capture_tools=True,
        ))

        await session._abort_in_flight()

        result = fut.result()
        assert result.text == ""
        assert result.tool_deliveries == ()
        assert result.aborted is True
        assert session._queue.empty()

    asyncio.run(scenario())


def test_stop_command_aborts_queued_detailed_capture():
    async def scenario():
        sent = []
        session = make_session(sent)
        parked_worker = asyncio.create_task(asyncio.sleep(30))
        session._worker = parked_worker
        consult = asyncio.create_task(session.run_consult_detailed("post-call"))
        await asyncio.sleep(0)

        await session.handle_inbound("/stop", "sms", {"to": "+15551112222"})

        result = await asyncio.wait_for(consult, timeout=1)
        assert result.aborted is True
        assert result.tool_deliveries == ()
        assert sent[-1][1] == "Stopped."
        parked_worker.cancel()

    asyncio.run(scenario())


def test_clear_command_aborts_queued_detailed_capture():
    async def scenario():
        sent = []
        session = make_session(sent)
        parked_worker = asyncio.create_task(asyncio.sleep(30))
        session._worker = parked_worker
        consult = asyncio.create_task(session.run_consult_detailed("post-call"))
        await asyncio.sleep(0)

        await session.handle_inbound("/clear", "sms", {"to": "+15551112222"})

        result = await asyncio.wait_for(consult, timeout=1)
        assert result.aborted is True
        assert result.tool_deliveries == ()
        assert sent[-1][1].startswith("Started a fresh conversation")
        parked_worker.cancel()

    asyncio.run(scenario())


def test_stop_command_aborts_running_detailed_capture():
    async def scenario():
        sent = []
        session = make_session(sent)
        started = asyncio.Event()
        interrupted = asyncio.Event()

        class FakeClient:
            async def query(self, _text):
                started.set()

            async def receive_response(self):
                await interrupted.wait()
                raise RuntimeError("Claude turn interrupted")
                yield  # pragma: no cover

            async def interrupt(self):
                interrupted.set()

        session._client = FakeClient()
        consult = asyncio.create_task(session.run_consult_detailed("post-call"))
        await asyncio.wait_for(started.wait(), timeout=1)

        await session.handle_inbound("/stop", "sms", {"to": "+15551112222"})

        result = await asyncio.wait_for(consult, timeout=1)
        assert result.aborted is True
        assert result.tool_deliveries == ()
        assert sent[-1][1] == "Stopped."

    asyncio.run(scenario())


def test_clear_command_aborts_running_detailed_capture():
    async def scenario():
        sent = []
        session = make_session(sent)
        started = asyncio.Event()
        interrupted = asyncio.Event()

        class FakeClient:
            async def query(self, _text):
                started.set()

            async def receive_response(self):
                await interrupted.wait()
                raise RuntimeError("Claude turn interrupted")
                yield  # pragma: no cover

            async def interrupt(self):
                interrupted.set()

            async def disconnect(self):
                interrupted.set()

        session._client = FakeClient()
        consult = asyncio.create_task(session.run_consult_detailed("post-call"))
        await asyncio.wait_for(started.wait(), timeout=1)

        await session.handle_inbound("/clear", "sms", {"to": "+15551112222"})

        result = await asyncio.wait_for(consult, timeout=1)
        assert result.aborted is True
        assert result.tool_deliveries == ()
        assert sent[-1][1].startswith("Started a fresh conversation")

    asyncio.run(scenario())


def test_new_message_does_not_interrupt_a_running_capture_turn():
    # A capture turn (voice consult, post-call, failure recovery) runs to
    # completion; a new inbound queues behind it instead of interrupting.
    async def scenario():
        session = make_session([])

        class FakeClient:
            def __init__(self):
                self.interrupts = 0

            async def interrupt(self):
                self.interrupts += 1

        fake = FakeClient()
        session._client = fake
        session._turn_active = True
        # A capture turn is mid-flight (future set) — must NOT be interrupted.
        session._current_turn = _Turn(text="consult", future=asyncio.get_running_loop().create_future())
        session._worker = asyncio.create_task(asyncio.sleep(10))

        await session.handle_inbound("hello while busy", "sms", {})

        assert fake.interrupts == 0
        assert session._interrupting is False
        assert session._queue.get_nowait().text.endswith("hello while busy")
        session._worker.cancel()

    asyncio.run(scenario())


def test_rejected_reply_send_routes_to_delivery_failure_loop():
    # A blocked outbound reply (e.g. carrier spam filter 422) must not surface a
    # generic error — it is handed to the gateway's shared delivery-failure loop
    # (chat_id + mode + meta + the blocked reply + the exception) so the loop can
    # feed the rule back to Claude and cap the resend.
    async def scenario():
        session = make_session([])
        session.mode = "sms"
        session.reply_meta = {"to": "+15555550101", "conversation_id": "conv-1"}
        calls = []

        async def on_rejected(chat_id, mode, meta, content, exc):
            calls.append((chat_id, mode, dict(meta), content, exc))
        session.on_send_rejected = on_rejected

        class Blocked(Exception):
            detail = {"error": "message_blocked_spam_filter", "rule": "crypto_content",
                      "message": "Cryptocurrency price content is restricted."}

        async def boom(*_args):
            raise Blocked()
        session.send_fn = boom

        await session._deliver_reply(_Turn(text="orig"), "Bitcoin: $63295")

        # Handed to the loop, not queued as a local recovery turn.
        assert session._queue.empty()
        assert len(calls) == 1
        chat_id, mode, meta, content, exc = calls[0]
        assert chat_id == "contact-1"
        assert mode == "sms"
        assert meta["to"] == "+15555550101"
        assert content == "Bitcoin: $63295"
        assert isinstance(exc, Blocked)

    asyncio.run(scenario())


def test_current_channel_tool_delivery_suppresses_redundant_reply(monkeypatch):
    async def scenario():
        sent = []
        session = make_session(sent)
        session.mode = "email"
        session.reply_meta = {"to": "ada@example.com", "sender": "ada@example.com"}

        class FakeResult:
            result = "Sent the details by email."
            session_id = None

        class FakeClient:
            async def query(self, _text):
                # Mirrors inkbox_send_email succeeding during this turn.
                session.mark_tool_delivery("email", "ADA@example.com")

            async def receive_response(self):
                yield FakeResult()

        monkeypatch.setattr(sessions_mod, "ResultMessage", FakeResult)
        session._client = FakeClient()

        await session._run_turn(_Turn(text="send me the details"))

        assert sent == []
        assert session._current_channel_tool_delivery is True

    asyncio.run(scenario())


def test_pre_tool_hook_retains_only_normalized_tool_name():
    async def scenario():
        session = make_session([])
        session._current_turn = _Turn(
            text="work",
            a2a_context={"task_id": "task-1"},
        )
        progress_mod.start_a2a_progress("task-1")

        result = await session._observe_a2a_tool_start(
            {
                "tool_name": "Bash",
                "tool_input": {"command": "private-value"},
            },
            "tool-use-1",
            None,
        )

        snapshot = progress_mod.a2a_tool_snapshot("task-1")
        progress_mod.stop_a2a_progress("task-1")
        assert result == {}
        assert snapshot == ["bash"]
        assert "private-value" not in json.dumps(snapshot)

    asyncio.run(scenario())


def test_other_recipient_tool_delivery_keeps_normal_reply(monkeypatch):
    async def scenario():
        sent = []
        session = make_session(sent)
        session.mode = "email"
        session.reply_meta = {"to": "ada@example.com", "sender": "ada@example.com"}

        class FakeResult:
            result = "I emailed Grace."
            session_id = None

        class FakeClient:
            async def query(self, _text):
                session.mark_tool_delivery("email", "grace@example.com")

            async def receive_response(self):
                yield FakeResult()

        monkeypatch.setattr(sessions_mod, "ResultMessage", FakeResult)
        session._client = FakeClient()

        await session._run_turn(_Turn(text="email Grace"))

        assert len(sent) == 1
        assert sent[0][1] == "I emailed Grace."
        assert session._current_channel_tool_delivery is False

    asyncio.run(scenario())


def test_tool_delivery_matches_sms_and_imessage_routing():
    session = make_session([])
    session._turn_active = True

    session.mode = "sms"
    session.reply_meta = {"to": "+1 (555) 111-2222", "conversation_id": "sms-conv"}
    session.mark_tool_delivery("sms", "+15551112222")
    assert session._current_channel_tool_delivery is True
    captured = session._current_tool_deliveries[-1]
    assert (captured.mode, captured.target, captured.sent, captured.error_kind) == (
        "sms", "+15551112222", True, "none",
    )

    session._current_channel_tool_delivery = False
    session.mark_tool_delivery("sms", "sms-conv")
    assert session._current_channel_tool_delivery is True

    session._current_channel_tool_delivery = False
    session.mode = "imessage"
    session.reply_meta = {"conversation_id": "imessage-conv"}
    session.mark_tool_delivery("imessage", "imessage-conv")
    assert session._current_channel_tool_delivery is True


def test_tool_failure_capture_keeps_only_sanitized_classification():
    session = make_session([])
    session._turn_active = True

    class Failure(Exception):
        def __init__(self, message):
            super().__init__(message)
            self.detail = {
                "message": "invalid phone number secret-provider-payload",
                "provider_id": "provider-secret-123",
            }

    session.mark_tool_failure("sms", "+15551112222", Failure("forbidden raw body"))

    captured = session._current_tool_deliveries[-1]
    assert (captured.mode, captured.target, captured.sent, captured.error_kind) == (
        "sms", "+15551112222", False, "terminal",
    )
    assert "secret" not in repr(captured)
    assert "provider" not in repr(captured)


@pytest.mark.parametrize(
    ("status", "detail", "expected"),
    [
        (422, {"error": "message_blocked_spam_filter", "rule": "emoji_overload"}, "recoverable"),
        (422, {"error": "message_blocked_spam_filter", "rule": "profanity"}, "recoverable"),
        (422, {"error": "content_rejected_by_carrier"}, "recoverable"),
        (502, {"error": "carrier_unavailable"}, "terminal"),
        (429, {"error": "carrier_rate_limit"}, "terminal"),
        (None, {"error": "carrier_rate_limit"}, "terminal"),
        (None, {"error": "inkbox_duplicate_body"}, "terminal"),
        (408, {"error": "request_timeout"}, "terminal"),
        (503, {"error": "upstream_failure"}, "terminal"),
        (None, {"error": "forbidden"}, "terminal"),
        (403, {"error": "recipient_opted_out"}, "terminal"),
        (422, {"error": "invalid_phone_number"}, "terminal"),
    ],
)
def test_tool_failure_capture_uses_structured_sms_policy(status, detail, expected):
    session = make_session([])
    session._turn_active = True

    class Failure(Exception):
        def __init__(self):
            super().__init__("opaque SDK error")
            self.status_code = status
            self.detail = detail

    session.mark_tool_failure("sms", "+15551112222", Failure())

    captured = session._current_tool_deliveries[-1]
    assert captured.error_kind == expected
    assert sms_tool_failure_kind(Failure()) == expected
    assert "message_blocked" not in repr(captured)
    assert "emoji" not in repr(captured)


def test_hosted_tool_status_rules_do_not_broaden_normal_delivery_policy():
    assert sms_delivery_failure_policy("carrier_unavailable", "") == "retry"
    assert sms_delivery_failure_policy("carrier_rate_limit", "") == "conditional"
    assert sms_delivery_failure_policy("inkbox_duplicate_body", "") == "conditional"
    assert sms_delivery_failure_policy("forbidden", "") == "conditional"


def test_pending_escalation_consumes_next_inbound():
    async def scenario():
        sent = []
        session = make_session(sent)
        session.mode = "sms"

        task = asyncio.create_task(
            session._escalate("permission", "ok to run tests?", tool_name="Bash")
        )
        await asyncio.sleep(0.05)  # escalation text goes out, future is pending
        assert sent and sent[0][1] == "ok to run tests?"

        # The human's reply answers the escalation instead of queueing a turn.
        await session.handle_inbound("yes", "sms", {"conversation_id": "c1"})
        assert await task == "yes"
        assert session._queue.empty()

    asyncio.run(scenario())


def test_escalation_timeout_returns_none():
    async def scenario():
        sent = []
        session = make_session(sent)
        session.cfg.permission_timeout_s = 0.05
        result = await session._escalate("permission", "anyone there?")
        assert result is None
        assert session.pending is None

    asyncio.run(scenario())


def test_typing_loop_pings_imessage_only():
    async def scenario():
        typing = []
        session = make_session([], typing)
        session.mode = "imessage"
        session.reply_meta = {"conversation_id": "c1"}

        task = asyncio.create_task(session._typing_loop())
        await asyncio.sleep(0.05)  # first tick fires immediately
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass

        assert typing and typing[0] == ("contact-1", "imessage", {"conversation_id": "c1"})

    asyncio.run(scenario())


def test_typing_loop_skips_non_imessage():
    async def scenario():
        typing = []
        session = make_session([], typing)
        session.mode = "sms"  # SMS has no typing indicator

        task = asyncio.create_task(session._typing_loop())
        await asyncio.sleep(0.05)
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass

        assert typing == []

    asyncio.run(scenario())


def test_typing_loop_skips_reaction_policy_without_visible_reply():
    async def scenario():
        typing = []
        session = make_session([], typing)
        session.mode = "imessage"
        session.reply_meta = {"conversation_id": "c1", "typing": False}

        await session._typing_loop()

        assert typing == []

    asyncio.run(scenario())


def test_typing_loop_stops_at_safety_cap(monkeypatch):
    monkeypatch.setattr(sessions_mod, "TYPING_REFRESH_SECONDS", 0.01)
    monkeypatch.setattr(sessions_mod, "TYPING_MAX_SECONDS", 0.025)

    async def scenario():
        typing = []
        session = make_session([], typing)
        session.mode = "imessage"
        session.reply_meta = {"conversation_id": "c1"}

        await asyncio.wait_for(session._typing_loop(), timeout=0.2)

        assert len(typing) == 3

    asyncio.run(scenario())


def test_clear_command_starts_fresh_session():
    async def scenario():
        sent = []
        cleared = []
        session = make_session(sent)
        session.on_clear = lambda chat_id: cleared.append(chat_id)
        session.mode = "imessage"

        class FakeClient:
            def __init__(self):
                self.disconnects = 0

            async def disconnect(self):
                self.disconnects += 1

        fake = FakeClient()
        session._client = fake
        session.resume_session_id = "old-session"
        session.always_allowed.add("Bash")

        await session.handle_inbound("/clear", "imessage", {"conversation_id": "c1"})

        # Resume id forgotten, client torn down, persisted state cleared.
        assert session.resume_session_id is None
        assert session._client is None
        assert fake.disconnects == 1
        assert cleared == ["contact-1"]
        assert session.always_allowed == set()
        # The command is confirmed and never queued as a Claude turn.
        assert session._queue.empty()
        assert "fresh conversation" in sent[-1][1].lower()

    asyncio.run(scenario())


def test_stale_resume_id_retries_once_fresh(monkeypatch):
    async def scenario():
        cleared = []
        attempts = []
        session = make_session([])
        session.resume_session_id = "old-session"
        session.on_clear = lambda chat_id: cleared.append(chat_id)
        session.always_allowed.add("Bash")

        class FakeClient:
            async def connect(self):
                attempts.append(session.resume_session_id)
                if len(attempts) == 1:
                    raise RuntimeError("No conversation found with session ID: old-session")

            async def query(self, _text):
                pass

            async def receive_response(self):
                if False:
                    yield None

            async def disconnect(self):
                pass

        monkeypatch.setattr(sessions_mod, "CLAUDE_SDK_AVAILABLE", True)
        monkeypatch.setattr(sessions_mod, "ClaudeSDKClient", lambda options: FakeClient())

        await session._run_turn(_Turn(text="hello"))

        assert attempts == ["old-session", None]
        assert session.resume_session_id is None
        assert cleared == ["contact-1"]
        assert session.always_allowed == set()
        assert session._client is not None

    asyncio.run(scenario())


def test_stale_resume_error_during_query_retries_fresh(monkeypatch):
    async def scenario():
        cleared = []
        query_resume_ids = []
        session = make_session([])
        session.resume_session_id = "old-session"
        session.on_clear = lambda chat_id: cleared.append(chat_id)

        class FakeClient:
            async def connect(self):
                pass

            async def query(self, _text):
                query_resume_ids.append(session.resume_session_id)
                if len(query_resume_ids) == 1:
                    raise RuntimeError("No conversation found with session ID: old-session")

            async def receive_response(self):
                if False:
                    yield None

            async def disconnect(self):
                pass

        monkeypatch.setattr(sessions_mod, "CLAUDE_SDK_AVAILABLE", True)
        monkeypatch.setattr(sessions_mod, "ClaudeSDKClient", lambda options: FakeClient())

        await session._run_turn(_Turn(text="hello"))

        assert query_resume_ids == ["old-session", None]
        assert session.resume_session_id is None
        assert cleared == ["contact-1"]

    asyncio.run(scenario())


def test_failed_connect_does_not_keep_broken_client(monkeypatch):
    async def scenario():
        session = make_session([])

        class FakeClient:
            async def connect(self):
                raise RuntimeError("Claude Code could not start")

        monkeypatch.setattr(sessions_mod, "CLAUDE_SDK_AVAILABLE", True)
        monkeypatch.setattr(sessions_mod, "ClaudeSDKClient", lambda options: FakeClient())

        raised = False
        try:
            await session._ensure_client()
        except RuntimeError:
            raised = True

        assert raised is True
        assert session._client is None

    asyncio.run(scenario())


def test_turn_query_failure_sends_notice_and_closes_client(monkeypatch):
    async def scenario():
        sent = []
        clients = []
        session = make_session(sent)

        class FakeClient:
            def __init__(self):
                self.disconnects = 0
                clients.append(self)

            async def connect(self):
                pass

            async def query(self, _text):
                raise RuntimeError("Claude Code process exited")

            async def receive_response(self):
                if False:
                    yield None

            async def disconnect(self):
                self.disconnects += 1

        monkeypatch.setattr(sessions_mod, "CLAUDE_SDK_AVAILABLE", True)
        monkeypatch.setattr(sessions_mod, "ClaudeSDKClient", lambda options: FakeClient())

        await session._queue.put(_Turn(text="hello"))
        await session._drain()

        assert clients[0].disconnects == 1
        assert session._client is None
        assert "/health" in sent[-1][1]
        assert "/clear" in sent[-1][1]

    asyncio.run(scenario())


def test_turn_failure_sends_actionable_notice_and_closes_client():
    async def scenario():
        sent = []
        session = make_session(sent)

        class FakeClient:
            def __init__(self):
                self.disconnects = 0

            async def disconnect(self):
                self.disconnects += 1

        fake = FakeClient()
        session._client = fake

        async def fail(_turn):
            raise RuntimeError("Claude Code could not start")

        session._run_turn = fail
        await session._queue.put(_Turn(text="hello"))
        await session._drain()

        assert fake.disconnects == 1
        assert session._client is None
        assert "/health" in sent[-1][1]
        assert "/clear" in sent[-1][1]
        assert "Try sending it again" not in sent[-1][1]

    asyncio.run(scenario())


def test_turn_and_notice_failure_logs_exclude_identifiers_and_exceptions(caplog):
    async def scenario():
        session = make_session([])

        async def fail(_turn):
            raise ValueError("synthetic sensitive request")

        async def fail_notice(*args):
            raise RuntimeError("synthetic sensitive delivery")

        session._run_turn = fail
        session.send_fn = fail_notice
        await session._queue.put(_Turn(text="synthetic sensitive message"))
        await session._drain()

    asyncio.run(scenario())
    assert "synthetic sensitive" not in caplog.text
    assert "contact-1" not in caplog.text
    assert "Turn failed" in caplog.messages
    assert "Could not send the error notice" in caplog.messages


def test_missing_resume_notice_mentions_stale_session():
    notice = sessions_mod._turn_error_notice(
        RuntimeError("No conversation found with session ID: old-session")
    )

    assert "old conversation" in notice
    assert "/health" in notice


def test_stop_command_interrupts_turn_without_clearing():
    async def scenario():
        sent = []
        session = make_session(sent)

        class FakeClient:
            def __init__(self):
                self.interrupts = 0

            async def interrupt(self):
                self.interrupts += 1

        fake = FakeClient()
        session._client = fake
        session._turn_active = True
        session.resume_session_id = "keep-me"
        session._worker = asyncio.create_task(asyncio.sleep(10))

        await session.handle_inbound("/stop", "imessage", {"conversation_id": "c1"})

        assert fake.interrupts == 1
        assert session._interrupting is True
        # Context is preserved — /stop only halts the current work.
        assert session.resume_session_id == "keep-me"
        assert session._queue.empty()
        assert sent[-1][1] == "Stopped."

        session._worker.cancel()

    asyncio.run(scenario())


def test_stop_command_when_idle():
    async def scenario():
        sent = []
        session = make_session(sent)
        await session.handle_inbound("/stop", "sms", {"conversation_id": "c1"})
        assert sent[-1][1] == "Nothing to stop — I'm idle."
        assert session._queue.empty()

    asyncio.run(scenario())


def test_cancel_is_an_alias_for_stop():
    from inkbox_claude.sessions import _control_command

    assert _control_command("/cancel") == "stop"

    async def scenario():
        sent = []
        session = make_session(sent)
        await session.handle_inbound("/cancel", "sms", {"conversation_id": "c1"})
        assert sent[-1][1] == "Nothing to stop — I'm idle."  # same behavior as /stop
        assert session._queue.empty()

    asyncio.run(scenario())


def test_non_command_is_forwarded_as_a_turn():
    async def scenario():
        sent = []
        session = make_session(sent)
        # A message that merely mentions a slash word is a normal turn.
        await session.handle_inbound("please /clear the cache", "sms", {})
        assert not session._queue.empty()
        assert session._queue.get_nowait().text.endswith("please /clear the cache")
        session._worker.cancel()

    asyncio.run(scenario())


def test_status_command_reports_idle_without_queueing():
    async def scenario():
        sent = []
        session = make_session(sent)
        await session.handle_inbound("/status", "imessage", {"conversation_id": "c1"})
        # Reports state, starts no turn.
        assert "idle" in sent[-1][1].lower()
        assert session._queue.empty()

    asyncio.run(scenario())


def test_status_command_does_not_interrupt_a_running_turn():
    async def scenario():
        sent = []
        session = make_session(sent)

        class FakeClient:
            def __init__(self):
                self.interrupts = 0

            async def interrupt(self):
                self.interrupts += 1

        fake = FakeClient()
        session._client = fake
        session._turn_active = True
        session._worker = asyncio.create_task(asyncio.sleep(10))

        await session.handle_inbound("/status", "imessage", {"conversation_id": "c1"})

        # Read-only: it reports "working" and leaves the turn running.
        assert fake.interrupts == 0
        assert session._interrupting is False
        assert "working" in sent[-1][1].lower()

        session._worker.cancel()

    asyncio.run(scenario())


def test_health_command_reports_gateway_health():
    async def scenario():
        sent = []
        session = make_session(sent)

        async def fake_health():
            return "Inkbox: reachable as agent (iMessage)\nClaude: ready (subscription login)"

        session.health_fn = fake_health
        await session.handle_inbound("/health", "imessage", {"conversation_id": "c1"})
        assert "Inkbox: reachable" in sent[-1][1]
        assert "Claude: ready" in sent[-1][1]
        assert session._queue.empty()  # report only, no Claude turn

    asyncio.run(scenario())


def test_usage_command_reports_claude_usage(monkeypatch):
    # /usage delegates to claude_usage.usage_report (the real subscription fetch).
    import inkbox_claude.claude_usage as cu

    async def scenario():
        sent = []
        session = make_session(sent)
        monkeypatch.setattr(cu, "usage_report", lambda: "Claude usage:\n5-hour session: 12% used")
        await session.handle_inbound("/usage", "imessage", {"conversation_id": "c1"})
        assert "5-hour session: 12% used" in sent[-1][1]
        assert session._queue.empty()  # report only, no Claude turn

    asyncio.run(scenario())


def _make_transcripts(base, project, specs):
    """Write fake Claude Code transcripts.

    Each spec is (name, [user message contents], mtime) — one JSONL user line
    is written per content string.
    """
    slug = str(Path(project).resolve()).replace("/", "-")
    tdir = Path(base) / "projects" / slug
    tdir.mkdir(parents=True, exist_ok=True)
    for name, contents, mtime in specs:
        path = tdir / name
        body = "".join(
            json.dumps({"type": "user", "message": {"content": c}}) + "\n"
            for c in contents
        )
        path.write_text(body)
        os.utime(path, (mtime, mtime))
    return tdir


def test_list_recent_sessions_orders_excludes_and_summarizes(tmp_path, monkeypatch):
    project = str(tmp_path / "proj")
    base = tmp_path / "cfg"
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(base))

    _make_transcripts(
        base,
        project,
        [
            ("aaa.jsonl", ["[iMessage from +1] fix the auth bug"], 100),
            ("bbb.jsonl", ["exclude me"], 200),
            ("ccc.jsonl", ["older one"], 50),
            # First user line is an injected reminder — the digest should skip
            # it and use the next real message.
            ("ddd.jsonl", ["<system-reminder>x</system-reminder>", "the real message"], 300),
        ],
    )

    out = list_recent_sessions(project, exclude_id="bbb")
    # Newest first, excluded id dropped.
    assert [s["id"] for s in out] == ["ddd", "aaa", "ccc"]
    # Channel tag stripped, and the reminder line skipped.
    assert out[1]["summary"] == "fix the auth bug"
    assert out[0]["summary"] == "the real message"


def test_parse_index():
    assert _parse_index("2", 3) == 1
    assert _parse_index("#3 please", 3) == 2
    assert _parse_index("0", 3) is None
    assert _parse_index("9", 3) is None
    assert _parse_index("nope", 3) is None


def test_resume_command_with_no_sessions(tmp_path, monkeypatch):
    async def scenario():
        sent = []
        session = make_session(sent)
        session.cfg.project_dir = str(tmp_path / "empty-proj")
        monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(tmp_path / "cfg"))
        await session.handle_inbound("/resume", "imessage", {"conversation_id": "c1"})
        assert sent[-1][1] == "No other recent conversations to resume."
        assert session._queue.empty()

    asyncio.run(scenario())


def test_resume_command_lists_then_swaps_on_pick(tmp_path, monkeypatch):
    async def scenario():
        project = str(tmp_path / "proj")
        base = tmp_path / "cfg"
        monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(base))
        _make_transcripts(
            base,
            project,
            [
                ("newer.jsonl", ["the newer conversation"], 200),
                ("older.jsonl", ["the older conversation"], 100),
            ],
        )

        sent = []
        persisted = []
        session = make_session(sent)
        session.cfg.project_dir = project
        session.on_session_id = lambda chat_id, sid: persisted.append((chat_id, sid))

        class FakeClient:
            async def disconnect(self):
                pass

        session._client = FakeClient()

        # /resume sends the numbered menu and parks waiting for a pick.
        await session.handle_inbound("/resume", "imessage", {"conversation_id": "c1"})
        await asyncio.sleep(0.05)
        assert "Recent conversations" in sent[-1][1]
        assert session.pending is not None

        # Picking #2 swaps in the older session and persists it.
        await session.handle_inbound("2", "imessage", {"conversation_id": "c1"})
        await asyncio.sleep(0.05)
        assert session.resume_session_id == "older"
        assert persisted == [("contact-1", "older")]
        assert session._client is None
        assert sent[-1][1] == "Resumed: the older conversation"

    asyncio.run(scenario())


def test_double_text_interrupts_running_turn():
    async def scenario():
        session = make_session([])

        class FakeClient:
            def __init__(self):
                self.interrupts = 0

            async def interrupt(self):
                self.interrupts += 1

        fake = FakeClient()
        session._client = fake
        session._turn_active = True
        # A normal turn is mid-flight (future is None) — that's what makes a new
        # message interrupt it. A capture turn would instead be left to finish.
        session._current_turn = _Turn(text="previous message")
        # Pretend a turn worker is already draining so handle_inbound doesn't
        # spawn a real one (which would touch the fake client).
        session._worker = asyncio.create_task(asyncio.sleep(10))

        await session.handle_inbound("do this instead", "imessage", {"conversation_id": "c1"})

        assert fake.interrupts == 1
        assert session._interrupting is True
        # The new (channel-tagged) message is queued for the worker to pick up.
        assert session._queue.get_nowait().text.endswith("do this instead")

        session._worker.cancel()

    asyncio.run(scenario())


def test_send_failure_log_omits_recipient_and_provider_detail(caplog):
    async def scenario():
        session = make_session([])
        session.chat_id = "private-recipient@example.com"

        async def fail(*_args):
            raise RuntimeError("provider echoed private message body and credential")

        session.send_fn = fail
        await session._deliver_reply(_Turn(text="input"), "private reply")

    asyncio.run(scenario())
    assert "RuntimeError" in caplog.text
    assert "private" not in caplog.text
    assert "credential" not in caplog.text


def test_failed_permission_prompt_clears_pending_answer():
    async def scenario():
        session = make_session([])
        async def fail(*_args):
            raise ConnectionError("prompt was not delivered")
        session.send_fn = fail
        with pytest.raises(ConnectionError):
            await session._escalate("permission", "Approve?")
        assert session.pending is None
    asyncio.run(scenario())


def test_direct_contact_can_answer_email_permission_from_sms():
    async def scenario():
        session = make_session([])
        session.mode = "email"
        session.reply_meta = {"sender": "person@example.com", "message_id": "stored-email"}
        task = asyncio.create_task(session._escalate("permission", "Approve?"))
        await asyncio.sleep(0)
        await session.handle_inbound("allow", "sms", {"sender": "+15555550101", "conversation_kind": "direct"})
        assert await task == "allow"
        assert session._queue.empty()
    asyncio.run(scenario())


def _result(subtype="success", is_error=False, result="done"):
    from claude_agent_sdk import ResultMessage

    return ResultMessage(subtype=subtype, duration_ms=1, duration_api_ms=1, is_error=is_error,
                         num_turns=1, session_id="s1", result=result)


@pytest.mark.parametrize(("subtype", "is_error"), [("success", True), ("error_max_turns", False)])
def test_consult_fail_on_error_raises_on_error_result(subtype, is_error):
    async def scenario():
        session = make_session([])

        class FakeClient:
            async def query(self, _text):
                pass

            async def receive_response(self):
                yield _result(subtype, is_error, "API error")

        session._client = FakeClient()
        assert await session.run_consult("plain") == "API error"
        with pytest.raises(RuntimeError, match=subtype):
            await session.run_consult("strict", fail_on_error=True)

    asyncio.run(scenario())


def test_consult_run_timeout_excludes_queue_wait_and_interrupts_the_turn():
    async def scenario():
        session = make_session([])
        release = asyncio.Event()
        interrupted = asyncio.Event()
        queries = []

        class FakeClient:
            async def query(self, text):
                queries.append(text)

            async def receive_response(self):
                if queries[-1] == "first":
                    await release.wait()
                    yield _result()
                    return
                await interrupted.wait()
                yield _result("error_during_execution", True, "")

            async def interrupt(self):
                interrupted.set()

        session._client = FakeClient()
        first = asyncio.create_task(session.run_consult("first"))
        await asyncio.sleep(0.01)
        second = asyncio.create_task(session.run_consult("second", fail_on_error=True, run_timeout=0.1))
        # Queued longer than its bound; the clock starts only when it runs.
        await asyncio.sleep(0.3)
        assert not second.done()
        release.set()
        assert await first == "done"
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(second, 2)
        assert interrupted.is_set() and queries == ["first", "second"]

    asyncio.run(scenario())


def test_drain_skips_a_consult_whose_caller_gave_up():
    async def scenario():
        session = make_session([])
        release = asyncio.Event()
        queries = []

        class FakeClient:
            async def query(self, text):
                queries.append(text)

            async def receive_response(self):
                await release.wait()
                yield _result()

        session._client = FakeClient()
        first = asyncio.create_task(session.run_consult("first"))
        await asyncio.sleep(0.01)
        abandoned = asyncio.create_task(session.run_consult("abandoned"))
        await asyncio.sleep(0.01)
        abandoned.cancel()
        release.set()
        await first
        await asyncio.wait_for(session._worker, 1)
        assert queries == ["first"]

    asyncio.run(scenario())


def test_webhook_observations_follow_one_queued_turn(monkeypatch):
    from claude_agent_sdk import AssistantMessage, ResultMessage, ToolUseBlock, UserMessage, ToolResultBlock
    from inkbox_claude.webhook_telemetry import WebhookTurn

    async def scenario():
        session = make_session([])
        session.cfg.inbound_tool_policy = "auto"

        class Client:
            async def query(self, query):
                self.query_text = query

            async def receive_response(self):
                if self.query_text == "first":
                    yield AssistantMessage([ToolUseBlock("1", "Bash", {})], "model")
                    yield UserMessage([ToolResultBlock("1", "output")])
                    await session._can_use_tool("AskUserQuestion", {}, None)
                yield ResultMessage("success", 1, 1, False, 1, "session", result="reply")

        client = Client()

        async def connect():
            return client

        monkeypatch.setattr(session, "_ensure_client", connect)
        first, second = WebhookTurn(), WebhookTurn()
        replies = await asyncio.gather(session.run_consult("first", webhook=first),
                                       session.run_consult("second", webhook=second))
        assert replies == ["reply", "reply"]
        assert first.outcome() == "permission_denied"
        assert first.tool_requests == first.tool_successes == first.shell_successes == 1
        assert second.outcome() == "text_only"
        assert second.tool_requests == second.tool_successes == 0

    asyncio.run(scenario())


def test_hosted_events_pin_models_and_keep_workspace_settings(monkeypatch):
    model = "claude-sonnet-5-6"
    monkeypatch.setenv("COMPUTERS_MODEL_ROUTES", json.dumps([{
        "id": model, "provider": "anthropic", "protocol": "messages",
        "context_window": 200000, "max_output_tokens": 16384,
    }]))
    monkeypatch.setenv("ANTHROPIC_API_KEY", "synthetic-event-only")
    monkeypatch.setenv("ANTHROPIC_BASE_URL", "http://127.0.0.1:1")
    monkeypatch.setenv("CLAUDE_CODE_SUBAGENT_MODEL", "stale")
    captured = []

    class Client:
        def __init__(self, *, options):
            captured.append(options)

        async def connect(self):
            pass

    monkeypatch.setattr(sessions_mod, "ClaudeSDKClient", Client)

    async def scenario():
        session = make_session([])
        session.cfg.claude_model = "claude-opus-5-5"
        with pytest.raises(ValueError, match="Messages authorization"):
            await session._ensure_client()
        session.cfg.claude_model = model
        await session._ensure_client()
        options, = captured
        assert options.model == model
        assert options.setting_sources == ["user", "project"]
        policy = json.loads(options.extra_args["managed-settings"])
        assert policy["availableModels"] == [model] and policy["enforceAvailableModels"]
        assert "synthetic-event-only" not in options.settings + str(options.extra_args)
        assert options.env["CLAUDE_CODE_PROVIDER_MANAGED_BY_HOST"] == "1"
        assert options.env["CLAUDE_CODE_SUBAGENT_MODEL_FORCE"] == "1"
        assert options.env["ANTHROPIC_DEFAULT_FABLE_MODEL"] == model
        assert options.env["CLAUDE_CODE_SUBAGENT_MODEL"] == model
        assert options.env["ANTHROPIC_DEFAULT_HAIKU_MODEL"] == model
        assert "ANTHROPIC_API_KEY" not in options.env
        assert os.environ["CLAUDE_CODE_SUBAGENT_MODEL"] == "stale"

        monkeypatch.delenv("COMPUTERS_MODEL_ROUTES")
        await make_session([])._ensure_client()
        standalone = captured[-1]
        assert standalone.setting_sources == ["user", "project"]
        assert not standalone.env and not standalone.extra_args and standalone.settings is None

    asyncio.run(scenario())


@pytest.mark.parametrize("missing", ["ANTHROPIC_BASE_URL", "ANTHROPIC_API_KEY"])
def test_managed_session_requires_host_credentials_before_loading_settings(monkeypatch, missing):
    model = "claude-sonnet-5-6"
    monkeypatch.setenv("COMPUTERS_MODEL_ROUTES", json.dumps([{
        "id": model, "provider": "anthropic", "protocol": "messages",
    }]))
    monkeypatch.setenv("ANTHROPIC_API_KEY", "synthetic-event-only")
    monkeypatch.setenv("ANTHROPIC_BASE_URL", "http://127.0.0.1:1")
    monkeypatch.delenv(missing)
    session = make_session([])
    session.cfg.claude_model = model
    with pytest.raises(ValueError, match="Managed Messages endpoint"):
        asyncio.run(session._ensure_client())
