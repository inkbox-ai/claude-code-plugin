import asyncio

import pytest
from claude_agent_sdk import PermissionResultAllow, PermissionResultDeny

from inkbox_claude import sessions as sessions_mod
from inkbox_claude.config import BridgeConfig
from inkbox_claude.sessions import NO_ANSWER_AVAILABLE, ContactSession, _Turn

QUESTION = [{"question": "Which branch?", "options": [{"label": "main"}, {"label": "dev"}]}]


def make_session(chat_id, policy, sent, **cfg):
    async def send_fn(chat_id, text, mode, meta):
        sent.append((chat_id, text, mode))
        # Mirrors the gateway: a routeless turn falls through to an email reply it cannot send.
        if mode not in {"sms", "imessage", "whatsapp", "slack", "voice"} and not meta.get("message_id"):
            raise ValueError("Email reply requires the stored inbound message ID")

    return ContactSession(
        chat_id=chat_id,
        cfg=BridgeConfig(permission_timeout_s=2.0, project_dir="/tmp", inbound_tool_policy=policy, **cfg),
        send_fn=send_fn,
        mcp_server=None,
        mcp_tool_names=[],
        identity_info={"handle": "t", "email": "", "phone": ""},
    )


def start_turn(session, mode, meta):
    session._current_turn = _Turn(text="event", mode=mode, reply_meta=meta)


@pytest.mark.parametrize(("chat_id", "mode", "meta"), [
    ("external:github:run-1", "email", {}),
    ("computer:computer-1", "email", {}),
    ("a2a:identity:context", "email", {}),
    ("inbound:source-1", "email", {}),
    ("contact-1", "external", {"a2a_task_id": "task-1"}),
])
def test_auto_runs_shell_on_event_turn_without_escalation(chat_id, mode, meta):
    async def scenario():
        sent = []
        session = make_session(chat_id, "auto", sent)
        start_turn(session, mode, meta)

        async def no_escalation(*args, **kwargs):
            pytest.fail("auto policy must not escalate")

        session._escalate = no_escalation
        result = await session._can_use_tool("Bash", {"command": "make test"}, None)
        assert isinstance(result, PermissionResultAllow)
        assert sent == [] and session.pending is None

    asyncio.run(scenario())


def test_ask_still_escalates_on_event_turn():
    async def scenario():
        sent = []
        session = make_session("external:github:run-1", "ask", sent)
        start_turn(session, "email", {})
        with pytest.raises(ValueError, match="stored inbound message ID"):
            await session._can_use_tool("Bash", {"command": "make test"}, None)
        assert len(sent) == 1

    asyncio.run(scenario())


@pytest.mark.parametrize("policy", ["ask", "auto"])
def test_message_turn_tools(policy):
    async def scenario():
        sent = []
        session = make_session("contact-1", policy, sent)
        start_turn(session, "sms", {"conversation_id": "c1"})
        task = asyncio.create_task(session._can_use_tool("mcp__custom__deploy", {}, None))
        await asyncio.sleep(0.05)
        if policy == "auto":
            assert isinstance(await task, PermissionResultAllow)
            assert sent == []
            return
        assert sent and sent[0][2] == "sms"
        await session.handle_inbound("yes", "sms", {"conversation_id": "c1"})
        assert isinstance(await task, PermissionResultAllow)

    asyncio.run(scenario())


def test_auto_sends_question_to_sender_with_reply_route():
    async def scenario():
        sent = []
        session = make_session("contact-1", "auto", sent)
        start_turn(session, "sms", {"conversation_id": "c1"})
        task = asyncio.create_task(
            session._can_use_tool("AskUserQuestion", {"questions": QUESTION}, None)
        )
        await asyncio.sleep(0.05)
        assert sent and "Which branch?" in sent[0][1]
        await session.handle_inbound("2", "sms", {"conversation_id": "c1"})
        result = await task
        assert isinstance(result, PermissionResultAllow)
        assert result.updated_input["answers"] == {"Which branch?": "dev"}

    asyncio.run(scenario())


@pytest.mark.parametrize(("chat_id", "mode", "meta"), [
    ("external:github:run-1", "email", {}),
    ("contact-1", "email", {"sender": "person@example.com"}),
    ("contact-1", "sms", {"companion": True}),
])
def test_auto_denies_question_without_reply_route(chat_id, mode, meta):
    async def scenario():
        sent = []
        session = make_session(chat_id, "auto", sent)
        start_turn(session, mode, meta)
        result = await session._can_use_tool("AskUserQuestion", {"questions": QUESTION}, None)
        assert isinstance(result, PermissionResultDeny)
        assert result.message == NO_ANSWER_AVAILABLE
        assert sent == [] and session.pending is None

    asyncio.run(scenario())


def test_extra_mcp_servers_are_mounted_but_not_auto_allowed(monkeypatch):
    captured = {}

    class FakeClient:
        def __init__(self, options):
            captured["options"] = options

        async def connect(self):
            pass

    def options(**kwargs):
        captured.update(kwargs)
        return kwargs

    extra = {"custom": {"type": "http", "url": "https://mcp.example.test", "headers": {"Authorization": "Bearer ${TOKEN}"}}}
    session = make_session("contact-1", "ask", [], extra_mcp_servers=extra)
    monkeypatch.setattr(sessions_mod, "CLAUDE_SDK_AVAILABLE", True)
    monkeypatch.setattr(sessions_mod, "ClaudeAgentOptions", options)
    monkeypatch.setattr(sessions_mod, "ClaudeSDKClient", FakeClient)
    asyncio.run(session._ensure_client())
    assert captured["mcp_servers"] == {"custom": extra["custom"], "inkbox": None}
    assert captured["mcp_servers"]["custom"]["headers"]["Authorization"] == "Bearer ${TOKEN}"
    assert not any(name.startswith("mcp__custom") for name in captured["allowed_tools"])
