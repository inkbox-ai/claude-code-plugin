import asyncio
import hashlib
import hmac
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from inkbox_claude.conversation import InvalidConversation, run_isolated


pytest.importorskip("inkbox.conversation")


def delivery(mode="ephemeral"):
    binding = dict(activation_id=str(uuid4()), organization_id="example", identity_id="agent",
                   scope_revision="one", execution_id=str(uuid4()))
    event = "evt_" + "a" * 64
    history = [
        dict(id=f"m{i}", revision="1", text="Same" if i < 3 else "Question", direction="inbound",
             speaker=speaker, at=f"2026-01-01T00:0{i}:00Z")
        for i, speaker in enumerate(("A", "B", "C", "D"))
    ]
    bundle = dict(binding, version=1, mode=mode, channel="imessage", conversation_id="room",
                  trigger_id=event, live_ids=["m3"], history=history, facts=[], memories=[], recent=[],
                  truncated=False)
    envelope = dict(id=event, event_type="imessage.received",
                    data={"message": {"id": "m3", "content": "Question", "conversation_id": "room"}},
                    hosted_delivery=dict(version=1, activation_id=binding["activation_id"],
                                         event_id=event, starts_agent=True, conversation=bundle))
    return envelope, bundle, binding


def broker(*names):
    return AsyncMock(return_value={"tools": [{"name": name} for name in names]})


class ModelSocket:
    """Simulate a model transport using only a local socket and memory."""

    def __init__(self, known, change=None):
        self.known = known
        self.change = change
        self.inputs = []
        self.native = []
        self.ready = asyncio.Event()
        self.finished = asyncio.Event()
        self.errors = []

    async def serve(self, reader, writer):
        async def read():
            return json.loads(await reader.readline())

        def send(**data):
            writer.write(json.dumps(data).encode() + b"\n")

        try:
            request = await read()
            if request["op"] in {"hold", "release"}:
                assert "history" not in request["source"]
                send(ok=True)
                return
            assert request["op"] == "open"
            binding = request["binding"]
            assert len(binding["session_key"]) == 64
            assert binding["session_id"] == self.session_id
            assert binding["live_ids"] == ["m3"]
            assert "temporary" not in str(request)
            if self.known == "rotate":
                self.previous = self.session_id
                self.known = []
                send(op="ready", binding=binding, admitted=False, reason="fresh_session")
                await writer.drain()
                writer.close()
                return
            if hasattr(self, "previous"):
                assert request["previous_session"] == self.previous != self.session_id
            if self.known is None:
                send(op="ready", binding=binding, admitted=False, reason="context_changed")
                return
            send(op="ready", binding=binding, generation="one", admitted=True, known_ids=self.known)
            bound = await read()
            binding.update(generation="one", turn_id=self.turn_id)
            assert bound == dict(binding=binding, op="bind")
            assert hashlib.sha256(self.native[0].encode()).hexdigest() == binding["live_sha256"]
            for sequence in range(2):
                frame = dict(binding=dict(binding), op="input", purpose="main",
                             live_index=0, sequence=sequence, known_ids=self.known, budget=8000)
                if self.change:
                    self.change(frame)
                send(**frame)
                if self.change:
                    assert not await reader.readline()
                    return
                result = await read()
                assert result["op"] == "patch" and result["sequence"] == sequence
                assert result["binding"] == binding
                model = [{"role": "user", "content": self.native[0]}]
                for patch in result["patch"]:
                    assert patch["path"] == "/messages/0" and patch["op"] == "add"
                    model.insert(0, patch["value"])
                self.inputs.append(model)
            self.ready.set()
            assert await read() == dict(binding=binding, op="finish")
            send(op="closed", binding=binding, applied=2)
            assert not await reader.readline()
        except Exception as exc:
            self.errors.append(exc)
        finally:
            writer.close()
            if getattr(self, "previous", None) != self.session_id:
                self.ready.set()
                self.finished.set()


@pytest.mark.parametrize("known,missing", [([], 3), ([("m0", "1")], 2),
    ([(f"m{i}", "1") for i in range(3)], 0), ([("m1", "old")], 3), (None, 0), ("rotate", 3)])
def test_active_session_only(tmp_path, monkeypatch, known, missing):
    from inkbox_claude.config import BridgeConfig
    from inkbox_claude.gateway import InkboxGateway
    from inkbox_claude.sessions import ContactSession
    from inkbox_claude import managed_work
    from inkbox_claude.sessions import ClaudeSDKClient
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("INKBOX_CLAUDE_HOME", str(tmp_path))
    monkeypatch.chdir(tmp_path)
    envelope, bundle, binding = delivery("persistent")
    envelope["data"]["message"].update(remote_number="+15550100001")
    bundle["memories"] = ["temporary"]
    bundle["history"][0]["direction"] = "outbound"
    monkeypatch.setenv("INKBOX_HOSTED_ACTIVATION_ID", binding["activation_id"])

    async def scenario():
        cfg = BridgeConfig(identity="agent", signing_key="example", imessage_threaded_replies=True)
        gateway = InkboxGateway(cfg, conversation_socket="model.sock")
        gateway._identity = SimpleNamespace(id="agent")
        gateway._lookup_imessage_conversation_summary = AsyncMock(return_value=None)
        gateway._resolve_contact_full = AsyncMock(return_value={"id": "chat", "name": "PrivateName"})
        proxy = ModelSocket(known)
        proxy.session_id, proxy.turn_id = str(uuid4()), str(uuid4())
        send = AsyncMock()
        resume = proxy.session_id if known else None
        session = ContactSession("chat", cfg, send, {}, [], {}, resume_session_id=resume,
                                 receipt_fn=gateway._channel_receipt)

        async def write(raw):
            message = json.loads(raw)
            assert message["session_id"] == proxy.session_id
            proxy.turn_id = message["uuid"]
            proxy.native.append(message["message"]["content"])

        async def response():
            await proxy.ready.wait()
            yield dict(type="result", subtype="success", duration_ms=1, duration_api_ms=1,
                       is_error=False, num_turns=1, session_id=proxy.session_id, result="Answer")

        async def connect(client):
            expected = None if hasattr(proxy, "previous") else resume
            assert client.options.resume == expected
            if expected is None:
                assert client.options.session_id
                proxy.session_id = client.options.session_id
            else:
                assert client.options.session_id is None
            client._transport = SimpleNamespace(write=write)
            client._query = SimpleNamespace(receive_messages=response, track_prompt=lambda msg: msg, read_until_idle=False)

        monkeypatch.setattr(ClaudeSDKClient, "connect", connect)
        monkeypatch.setattr(ClaudeSDKClient, "disconnect", AsyncMock())
        session._context = [{"id": "legacy", "text": "legacy context"}]
        gateway.sessions = SimpleNamespace(get=lambda key: session if key == "chat" else None)
        async with await asyncio.start_unix_server(proxy.serve, "model.sock"):
            async with asyncio.timeout(5):
                work = managed_work.DeliveryWork()
                with managed_work.scope([work]):
                    result = await gateway._handle_webhook(signed_request(envelope, b"example"))
                    assert result.status == 200
                    duplicate = await gateway._handle_webhook(signed_request(envelope, b"example"))
                    assert duplicate.status == 200
                work.seal()
                if known is None:
                    assert not await work.done and work.failure == "native_dispatch_failed"
                    assert not work.uncertain and not proxy.errors and not proxy.native
                    send.assert_not_awaited()
                    return
                assert await work.done, proxy.errors
                await session._worker
                await proxy.finished.wait()
                assert not proxy.errors, proxy.errors
        assert len(proxy.native) == 1 and "Question" in proxy.native[0]
        assert "legacy context" not in proxy.native[0]
        assert len(proxy.inputs) == 2
        for context, live in proxy.inputs:
            assert live["content"] == proxy.native[0]
            assert "temporary" in context["content"] and "Question" not in context["content"]
            assert context["content"].count("Same") == missing
            if missing:
                history = json.loads(context["content"].splitlines()[2])
                assert [item["id"] for item in history] == [f"m{i}" for i in range(3 - missing, 3)]
                assert history[-1]["speaker"] == "C"
                if missing == 3:
                    assert history[0]["direction"] == "outbound"
            assert "temporary" not in live["content"] and "PrivateName" not in live["content"]
        send.assert_awaited_once()
        chat, reply, channel, meta = send.await_args.args
        assert (chat, reply, channel) == ("chat", "Answer", "imessage")
        assert meta["imessage_reply_target"] == "m3" and "temporary" not in str(meta)
        for path in tmp_path.rglob("*"):
            if path.is_file():
                assert b"temporary" not in path.read_bytes()
                assert b"Same" not in path.read_bytes()

    asyncio.run(scenario())


def test_current_session_without_hints_has_no_patch(tmp_path, monkeypatch):
    from inkbox_claude.persistent import NativeTurn

    monkeypatch.chdir(tmp_path)
    _, bundle, _ = delivery("persistent")

    async def scenario():
        proxy = ModelSocket([(f"m{i}", "1") for i in range(3)])
        proxy.session_id, proxy.turn_id = str(uuid4()), str(uuid4())
        proxy.native.append("Question")
        turn = NativeTurn("model.sock", "k" * 64, bundle)
        async with await asyncio.start_unix_server(proxy.serve, "model.sock"):
            async with asyncio.timeout(5):
                async with turn.open(proxy.session_id, "Question") as model_input:
                    model_input.bind(proxy.session_id, proxy.turn_id)
                    await proxy.ready.wait()
                await proxy.finished.wait()
                assert not proxy.errors
                assert proxy.inputs == [[{"role": "user", "content": "Question"}]] * 2

    asyncio.run(scenario())


@pytest.mark.parametrize("change", [
    lambda f: f["binding"].update(session_id="other"),
    lambda f: f["binding"].update(turn_id="other"),
    lambda f: f["binding"].update(generation="other"),
    lambda f: f.update(purpose="summary"),
    lambda f: f.update(sequence=2),
    lambda f: f.update(known_ids=["broken"]),
])
def test_no_patch_for_unverified_request(tmp_path, monkeypatch, change):
    from inkbox_claude.persistent import NativeTurn

    monkeypatch.chdir(tmp_path)
    _, bundle, _ = delivery("persistent")

    async def scenario():
        proxy = ModelSocket([], change)
        proxy.session_id, proxy.turn_id = str(uuid4()), str(uuid4())
        proxy.native.append("Question")
        turn = NativeTurn("model.sock", "k" * 64, bundle)
        async with await asyncio.start_unix_server(proxy.serve, "model.sock"):
            async with asyncio.timeout(5):
                with pytest.raises(ValueError):
                    async with turn.open(proxy.session_id, "Question") as model_input:
                        model_input.bind(proxy.session_id, proxy.turn_id)
                        await proxy.finished.wait()
                assert not proxy.errors and not proxy.inputs
                with pytest.raises(InvalidConversation):
                    async with turn.open(proxy.session_id, "Question"):
                        pytest.fail("A turn cannot be reopened")
    asyncio.run(scenario())


@pytest.mark.parametrize("fault", ["known", "refused", "lost", "cancelled"])
def test_admission_and_close_failures(tmp_path, monkeypatch, fault):
    from inkbox_claude.persistent import NativeTurn

    monkeypatch.chdir(tmp_path)
    _, bundle, _ = delivery("persistent")

    async def scenario():
        closed = asyncio.Event()
        frames = []

        async def serve(reader, writer):
            try:
                message = json.loads(await reader.readline())
                ready = dict(op="ready", binding=message["binding"], generation="one",
                             known_ids=[["m3", "1"]] if fault == "known" else [],
                             admitted=fault != "refused")
                writer.write(json.dumps(ready).encode() + b"\n")
                while line := await reader.readline():
                    frames.append(json.loads(line)["op"])
                    if frames[-1] == "finish":
                        return
            finally:
                writer.close()
                closed.set()

        turn = NativeTurn("model.sock", "k" * 64, bundle)
        async with await asyncio.start_unix_server(serve, "model.sock"):
            async with asyncio.timeout(5):
                expected = asyncio.CancelledError if fault == "cancelled" else EOFError if fault == "lost" else ValueError
                with pytest.raises(expected):
                    async with turn.open("session", "live") as model_input:
                        assert fault in {"lost", "cancelled"}
                        model_input.bind("session", "turn")
                        if fault == "cancelled":
                            raise asyncio.CancelledError
                await closed.wait()
                assert (turn.bundle is None) == (fault in {"lost", "cancelled"})
                if fault == "lost":
                    assert frames == ["bind", "finish"]
                elif fault == "cancelled":
                    assert frames == ["bind"]
                else:
                    assert not frames

    asyncio.run(scenario())


def test_group_background_omits_private_hints():
    from inkbox_claude.persistent import NativeTurn, turn_options

    _, bundle, _ = delivery("persistent")
    bundle.update(facts=["private"], memories=["private"], recent=[{"id": "other"}])
    turn = NativeTurn("model.sock", "k" * 64, bundle)
    meta = {"conversation_kind": "group", "contact": {"name": "private"}, "contact_memories": ["private"]}
    assert turn_options(turn, meta) == {"conversation": turn}
    assert "private" not in str(meta)
    assert not any(turn.bundle[key] for key in ("facts", "memories", "recent"))


def test_pending_conversation_is_not_replayed(tmp_path, monkeypatch):
    from inkbox_claude.config import BridgeConfig
    from inkbox_claude.imessage import IMessageState

    monkeypatch.setenv("INKBOX_CLAUDE_HOME", str(tmp_path))
    store = IMessageState(BridgeConfig(identity="agent"))
    assert store.admit("room", "original", {"message_id": "1", "requires_conversation": True})
    assert store.admit("room", "ordinary", {"message_id": "2"})
    for _ in range(2):
        assert [m["text"] for m in store.replay_pending()] == ["ordinary"]
        [notice] = store.pending_replies()
        assert notice["text"] == "original" and "send it again" in notice["reply"]
    store.mark(notice["meta"], "done")
    assert not store.pending_replies()


def companion_delivery(phase="live", channel="imessage"):
    envelope, bundle, binding = delivery()
    conversation = str(uuid4())
    bundle.update(channel=channel, conversation_id=conversation)
    meta = dict(scope_id=str(uuid4()), conversation_id=conversation, phase=phase, sequence=2,
                channel={"email": "mail", "sms": "phone"}.get(channel, channel))
    if phase != "ordinary":
        meta["activation_id"] = str(uuid4())
    envelope["companion"] = meta
    if channel == "slack":
        bundle["conversation_id"] += ":123.456"
        envelope.update(event_type="slack.thread_reply_received", data=dict(
            identity_id="agent", message_id="m3", conversation_id="C123", thread_ts="123.456",
            message_ts="123.789", event={"text": "Question"}))
    else:
        envelope["event_type"] = {"email": "message", "sms": "text"}.get(channel, channel) + ".received"
        message = {"id": "m3", "direction": "inbound",
                   "thread_id" if channel == "email" else "conversation_id": conversation,
                   {"email": "body", "sms": "text"}.get(channel, "content"): "Question"}
        if channel in ("imessage", "whatsapp"):
            message["is_group"] = True
        envelope["data"] = {"text_message" if channel == "sms" else "message": message}
    return envelope, bundle, binding


@pytest.mark.parametrize("phase", ["ordinary", "initialization", "live"])
@pytest.mark.parametrize("channel", ["email", "sms", "imessage", "whatsapp", "slack"])
def test_companion_uses_only_scoped_history(phase, channel):
    envelope, _, binding = companion_delivery(phase, channel)
    run = AsyncMock()
    asyncio.run(run_isolated(envelope, **binding, run_turn=run, broker=broker("reply")))
    run.assert_awaited_once()
    request = run.await_args.args[0]
    assert request["context"].count("Same") == 3 and "Question" not in request["context"]
    assert request["live"] == {k: envelope[k] for k in ("id", "event_type", "data")}
    assert json.dumps(request).count("Question") == 1


@pytest.mark.parametrize("patch", [
    {"history": []}, {"history_complete": False}, {"history_next_cursor": None}, {"reply_context": {}},
    {"channel": "phone"}, {"phase": "unknown"}, {"phase": "ordinary"}, {"sequence": True},
    {"sequence": 0}, {"scope_id": ""}, {"activation_id": None}, {"conversation_id": str(uuid4())},
])
def test_companion_rejects_conflicting_metadata(patch):
    envelope, _, binding = companion_delivery("initialization")
    envelope["companion"].update(patch)
    run, call = AsyncMock(), broker()
    with pytest.raises(InvalidConversation):
        asyncio.run(run_isolated(envelope, **binding, run_turn=run, broker=call))
    run.assert_not_called()
    call.assert_not_called()


@pytest.mark.parametrize("channel,section,patch", [
    ("imessage", "data", {"context": {"history": []}}),
    ("imessage", "message", {"direction": "outbound"}),
    ("imessage", "message", {"is_group": False}),
    ("imessage", "bundle", {"memories": ["private"]}),
    ("imessage", "bundle", {"live_ids": ["m2", "m3"]}),
    ("whatsapp", "message", {"agent_identity_id": "other"}),
    ("email", "message", {"reply_to": "other@example.com"}),
    ("sms", "data", {"contacts": [{"name": "private"}]}),
    ("slack", "data", {"thread_ts": "123.999"}),
    ("slack", "event", {"history": []}),
])
def test_companion_rejects_unscoped_input(channel, section, patch):
    envelope, bundle, binding = companion_delivery(channel=channel)
    data = envelope["data"]
    {"bundle": bundle, "data": data, **data}[section].update(patch)
    run, call = AsyncMock(), broker()
    with pytest.raises(InvalidConversation):
        asyncio.run(run_isolated(envelope, **binding, run_turn=run, broker=call))
    run.assert_not_called()
    call.assert_not_called()


def test_active_companion_requires_activation_and_isolated_delivery():
    from inkbox_claude.conversation import dispatch_persistent

    envelope, bundle, binding = companion_delivery()
    bundle["mode"] = "persistent"
    gateway = SimpleNamespace(_identity=SimpleNamespace(id="agent"), conversation_runtime=AsyncMock())
    response = asyncio.run(dispatch_persistent(gateway, envelope, binding["activation_id"]))
    assert response.status == 409
    gateway.conversation_runtime.dispatch.assert_not_called()

    bundle["mode"] = "ephemeral"
    del envelope["companion"]["activation_id"]
    call = broker()
    with pytest.raises(InvalidConversation):
        asyncio.run(run_isolated(envelope, **binding, run_turn=AsyncMock(), broker=call))
    call.assert_not_called()


def test_temporary_context_and_scope_changes():
    envelope, bundle, binding = delivery()
    bundle["facts"] = ["transient"]
    run = AsyncMock()
    for revision in ("one", "two"):
        binding["scope_revision"] = bundle["scope_revision"] = revision
        asyncio.run(run_isolated(envelope, **binding, run_turn=run, broker=broker("history")))
    one, two = [call.args[0] for call in run.await_args_list]
    assert one["session_key"] != two["session_key"]
    assert one["context"].count("Same") == 3 and "transient" in one["context"]
    assert "transient" not in json.dumps(one["live"])
    assert one["tools"] == ["history"]
    with pytest.raises(InvalidConversation):
        asyncio.run(run.await_args.args[1]("late", "history", {}))


@pytest.mark.parametrize("bad", ["activation_id", "organization_id", "identity_id", "scope_revision", "execution_id"])
def test_mismatches_never_reach_tools_or_host(bad):
    envelope, _, binding = delivery()
    binding[bad] = str(uuid4())
    run, call = AsyncMock(), broker()
    with pytest.raises(InvalidConversation):
        asyncio.run(run_isolated(envelope, **binding, run_turn=run, broker=call))
    run.assert_not_called()
    call.assert_not_called()


@pytest.mark.parametrize("event", ["a2a.sent_task.updated", "a2a.task.canceled", "chat", "computer.failed",
                                    "slack.session_stopped"])
def test_non_turn_events(event):
    envelope, _, binding = delivery()
    envelope["event_type"] = event
    with pytest.raises(InvalidConversation):
        asyncio.run(run_isolated(envelope, **binding, run_turn=AsyncMock(), broker=broker()))


@pytest.mark.parametrize("state", ["completed", "failed", "input_required"])
def test_task_is_reply_only(state):
    envelope, bundle, binding = delivery()
    bundle.update(channel="a2a", conversation_id="task")
    envelope.update(event_type="a2a.task.message", data=dict(
        task_id="task", context_id="ctx", message_id="request", state="working",
        caller=dict(organization_id="example", identity_id="caller"),
        sender=dict(organization_id="example", identity_id="caller")))
    call = broker("task_read", "task_reply", "schedule", "mcp_other", "reply")

    async def run(request, invoke):
        assert request["tools"] == ["task_read", "task_reply"]
        for name in ("reply", "schedule", "task_send", "mcp_other", "mcp"):
            with pytest.raises(InvalidConversation):
                await invoke("bad", name, {})
        args = dict(task_id="task", state=state, text="Done")
        with pytest.raises(InvalidConversation):
            await invoke("bad", "task_reply", {**args, "task_id": "sibling"})
        await invoke("answer", "task_reply", args)
        with pytest.raises(InvalidConversation):
            await invoke("answer", "task_reply", args)
        with pytest.raises(InvalidConversation):
            await invoke("again", "task_reply", args)

    asyncio.run(run_isolated(envelope, **binding, run_turn=run, broker=call))
    assert call.await_count == 2 and call.await_args.args[1] == "task_reply"


def test_only_selected_tools():
    envelope, _, binding = delivery()
    call = broker("schedule", "private_reply", "mcp_selected", "task_reply")

    async def run(request, invoke):
        for name, args in [
            ("private_reply", dict(source_message_id="m0", channel="sms", text="Hi")),
            ("schedule", {}),
            ("mcp", {"name": "task_reply"}), ("task_reply", {}), ("mcp_unlisted", {}),
        ]:
            with pytest.raises(InvalidConversation):
                await invoke("bad", name, args)
        await invoke("selected", "mcp_selected", {})

    asyncio.run(run_isolated(envelope, **binding, run_turn=run, broker=call))
    assert call.await_count == 2
    assert call.await_args.args[1:] == ("mcp", {"name": "mcp_selected", "arguments": {}})


def test_gateway_checks_source_and_mode(monkeypatch):
    from inkbox_claude.gateway import InkboxGateway

    envelope, bundle, binding = delivery("persistent")
    gateway = SimpleNamespace(_identity=SimpleNamespace(id="agent"))
    monkeypatch.setenv("INKBOX_HOSTED_ACTIVATION_ID", binding["activation_id"])

    def dispatch(source):
        return asyncio.run(InkboxGateway._dispatch_verified(gateway, envelope, source, envelope["id"]))

    assert dispatch("github").status == 401
    assert dispatch("inkbox").status == 503
    bundle["mode"] = "ephemeral"
    assert dispatch("inkbox").status == 409


@pytest.mark.parametrize("channel", ["inbound", "schedule"])
def test_reject_owner_delivery(channel):
    envelope, bundle, binding = delivery()
    bundle.update(channel=channel, live_ids=[envelope["id"]], history=[])
    execution = binding["execution_id"]
    if channel == "schedule":
        envelope.update(event_type="schedule.fired", data=dict(
            schedule_id="room", occurrence_id=execution, name="Daily", prompt="Check progress",
            intended_due_at="2026-01-01T00:00:00Z"))
    else:
        envelope.update(event_type="inbound.received", data=dict(
            source={"id": "inbsrc_room"}, delivery_id=execution, handler={"type": "agent"}))
    run = AsyncMock()
    call = broker("history", "private_reply", "task_reply")
    with pytest.raises(InvalidConversation):
        asyncio.run(run_isolated(envelope, **binding, run_turn=run, broker=call))
    call.assert_not_awaited()
    run.assert_not_awaited()


def test_slack_uses_retained_message_id():
    envelope, bundle, binding = delivery()
    bundle.update(channel="slack")
    envelope.update(event_type="slack.thread_reply_received", data=dict(
        identity_id="agent", message_id="m3", conversation_id="channel"))
    run = AsyncMock()
    call = broker("reply")
    asyncio.run(run_isolated(envelope, **binding, run_turn=run, broker=call))
    envelope["data"]["message_id"] = "m0"
    with pytest.raises(InvalidConversation):
        asyncio.run(run_isolated(envelope, **binding, run_turn=run, broker=call))
    call.assert_awaited_once()


@pytest.mark.parametrize("change", ["state", "caller", "context", "task"])
def test_unrelated_task_never_reaches_model(change):
    envelope, bundle, binding = delivery()
    bundle.update(channel="a2a", conversation_id="task")
    data = dict(task_id="task", context_id="ctx", state="working",
                caller=dict(organization_id="example", identity_id="caller"),
                sender=dict(organization_id="example", identity_id="caller"))
    if change == "state":
        data["state"] = "completed"
    elif change == "caller":
        data["caller"]["organization_id"] = "another"
    elif change == "context":
        del data["context_id"]
    else:
        data["task_id"] = "sibling"
    envelope.update(event_type="a2a.task.created", data=data)
    call, run = broker("task_read"), AsyncMock()
    with pytest.raises(InvalidConversation):
        asyncio.run(run_isolated(envelope, **binding, run_turn=run, broker=call))
    call.assert_not_called()
    run.assert_not_called()


def signed_request(envelope, key):
    body = json.dumps(envelope).encode()
    prefix = (envelope["id"] + ".1.").encode()
    headers = {
        "X-Inkbox-Request-Id": envelope["id"],
        "X-Inkbox-Timestamp": "1",
        "X-Inkbox-Signature": "sha256=" + hmac.digest(key, prefix + body, "sha256").hex(),
    }
    return SimpleNamespace(read=AsyncMock(return_value=body), headers=headers,
                           url="https://receiver.example.test/webhook")


def test_webhook_requires_verified_delivery(monkeypatch):
    import inkbox_claude.gateway as module

    envelope, _, binding = delivery("persistent")
    monkeypatch.setenv("INKBOX_HOSTED_ACTIVATION_ID", binding["activation_id"])
    gateway = object.__new__(module.InkboxGateway)
    gateway.cfg = SimpleNamespace(require_signature=False, signing_key="example")
    gateway._identity = SimpleNamespace(id="agent")
    gateway._companion = None
    request = signed_request(envelope, b"wrong")
    assert asyncio.run(gateway._handle_webhook(request)).status == 401
    request = signed_request(envelope, b"example")
    assert asyncio.run(gateway._handle_webhook(request)).status == 503


@pytest.mark.parametrize("response_times", [(0, 0), (16, 16, 16)])
def test_lost_open_reuses_reservation_only_before_submission(tmp_path, monkeypatch, response_times):
    from inkbox_claude.persistent import NativeTurn

    monkeypatch.chdir(tmp_path)
    _, bundle, _ = delivery("persistent")

    async def scenario():
        attempts = []
        loop = asyncio.get_running_loop()
        clock = loop.time
        elapsed = 0
        monkeypatch.setattr(loop, "time", lambda: clock() + elapsed)

        async def serve(reader, writer):
            nonlocal elapsed
            try:
                frame = json.loads(await reader.readline())
                attempts.append(frame["binding"])
                elapsed += response_times[len(attempts) - 1]
                await asyncio.sleep(0)
                if len(attempts) == len(response_times):
                    ready = dict(op="ready", binding=frame["binding"], generation="one",
                                 known_ids=[], admitted=True)
                    writer.write(json.dumps(ready).encode() + b"\n")
                    await writer.drain()
            finally:
                writer.close()

        turn = NativeTurn("model.sock", "k" * 64, bundle)
        async with await asyncio.start_unix_server(serve, "model.sock"):
            with pytest.raises(OSError, match="after admission"):
                async with turn.open("session", "live"):
                    raise OSError("after admission")
        assert len(attempts) == len(response_times)
        assert all(binding == attempts[0] for binding in attempts)
        assert turn.bundle is None

    asyncio.run(scenario())

def test_retry_and_renewal_before_native_submission(tmp_path, monkeypatch):
    from inkbox_claude.persistent import FreshSessionRequired, NativeTurn

    monkeypatch.chdir(tmp_path)
    _, bundle, _ = delivery("persistent")

    async def scenario():
        requests = []

        async def respond(reader, writer):
            try:
                request = json.loads(await reader.readline())
                requests.append(request)
                if len(requests) < 4:
                    return
                data = dict(op="ready", binding=request["binding"], admitted=False, reason="fresh_session")
                if len(requests) == 5:
                    data.update(admitted=True, generation="fresh", known_ids=[])
                writer.write(json.dumps(data).encode() + b"\n")
                await writer.drain()
            finally:
                writer.close()

        turn = NativeTurn("model.sock", "a" * 64, bundle)
        async with await asyncio.start_unix_server(respond, "model.sock"):
            with pytest.raises(FreshSessionRequired):
                async with turn.open("original", "Question"):
                    pytest.fail("The original session must stay unused")
            assert requests == [requests[0]] * 4
            with pytest.raises(InvalidConversation):
                async with turn.open("original", "Question"):
                    pytest.fail("Reused the old session")
            with pytest.raises(OSError):
                async with turn.open("fresh", "Question"):
                    raise OSError("turn failed")
            assert len(requests) == 5
            assert requests[-1]["previous_session"] == "original"
            assert requests[-1]["binding"]["session_id"] == "fresh"
            assert turn.bundle is None

    asyncio.run(scenario())
