import asyncio
from types import SimpleNamespace

import httpx
import pytest
from claude_agent_sdk import create_sdk_mcp_server, tool
from inkbox.remote_mcp import RemoteToolError

from inkbox_claude.mcp_bridge import McpBridge


def bridge(tmp_path, monkeypatch):
    monkeypatch.setenv("INKBOX_CLAUDE_HOME", str(tmp_path))

    @tool("local_example", "Local example", {})
    async def example(arguments):
        from inkbox_claude.tools import CURRENT_SESSION

        assert CURRENT_SESSION.get() is session
        return {"content": [{"type": "text", "text": "local"}]}

    session = SimpleNamespace(
        _current_turn=object(),
        _turn_active=True,
        _interrupting=False,
        _client_generation=0,
    )
    client = SimpleNamespace(
        whoami=lambda: SimpleNamespace(auth_subtype="api_key.agent_scoped.claimed"),
        get_identity=lambda name: SimpleNamespace(id="identity-example"),
        _base_url="https://inkbox.ai",
    )
    config = SimpleNamespace(api_key="synthetic", identity="example", remote_tools_exclude=frozenset())
    return McpBridge(
        create_sdk_mcp_server("inkbox", tools=[example]), client, config, session
    )


def test_loopback_transport_requires_token_and_exact_route(tmp_path, monkeypatch):
    async def run():
        owner = bridge(tmp_path, monkeypatch)
        config = await owner.start()
        try:
            async with httpx.AsyncClient() as client:
                assert (await client.post(config["url"], json={})).status_code == 401
                assert (
                    await client.get(config["url"], headers=config["headers"])
                ).status_code == 405
                assert (
                    await client.post(
                        config["url"] + "/other", headers=config["headers"], json={}
                    )
                ).status_code == 404
                response = await client.post(
                    config["url"],
                    headers=config["headers"],
                    json={
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "tools/call",
                        "params": {"name": "local_example", "arguments": {}},
                    },
                )
                assert response.json()["result"]["content"][0]["text"] == "local"
                assert "Access-Control-Allow-Origin" not in response.headers
        finally:
            await owner.close()
        assert owner.runner is None

    asyncio.run(run())


def test_remote_calls_bind_native_identity_and_fence_old_turns(tmp_path, monkeypatch):
    async def run():
        owner = bridge(tmp_path, monkeypatch)
        received = []

        async def call(name, args, **kwargs):
            kwargs["before_execute"]()
            received.append((name, args, kwargs))
            return {
                "content": [],
                "structuredContent": {"accepted": True},
                "_meta": {"receipt": "example"},
            }

        owner.remote = SimpleNamespace(call=call)
        owner.remote_names = {"remote_example"}
        params = {
            "name": "remote_example",
            "arguments": {},
            "_meta": {"claudecode/toolUseId": "toolu_example"},
        }
        with pytest.raises(RemoteToolError, match="not bound"):
            await owner.call(params)
        owner.bind(
            {
                "session_id": "session-one",
                "prompt_id": "prompt-one",
                "tool_name": "mcp__inkbox__remote_example",
            },
            "toolu_example",
        )
        first = await owner.call(params)
        await owner.call(params)
        assert first["structuredContent"] == {"accepted": True}
        assert first["_meta"] == {"receipt": "example"}
        assert received[0][2]["call_identity"] == received[1][2]["call_identity"]
        owner.session._current_turn = object()
        with pytest.raises(RemoteToolError, match="ended"):
            await owner.call(params)
        with pytest.raises(RemoteToolError, match="stable"):
            owner.bind({}, {})

    asyncio.run(run())


def test_catalog_publication_preserves_previous_generation_on_collision(
    tmp_path, monkeypatch
):
    async def run():
        owner = bridge(tmp_path, monkeypatch)
        tools = [
            {
                "name": "remote_example",
                "inputSchema": {"type": "object"},
                "annotations": {"readOnlyHint": True},
            }
        ]

        class Remote:
            def __init__(self, **kwargs):
                pass

            async def refresh(self):
                return tools

        monkeypatch.setattr("inkbox_claude.mcp_bridge.RemoteMcp", Remote)
        assert [tool["name"] for tool in await owner.catalog()] == [
            "remote_example",
            "local_example",
        ]
        published = owner.remote
        tools[:] = [{"name": "local_example"}]
        with pytest.raises(RemoteToolError, match="conflicts"):
            await owner.refresh()
        assert owner.remote is published
        assert owner.remote_names == {"remote_example"}
        owner.client.whoami = lambda: SimpleNamespace(
            auth_subtype="api_key.admin_scoped"
        )
        assert [tool["name"] for tool in await owner.refresh()] == ["local_example"]
        assert owner.remote is None

    asyncio.run(run())


def test_native_bridge_validates_full_remote_schema(tmp_path, monkeypatch):
    from inkbox.remote_mcp import RemoteMcp

    async def run():
        owner = bridge(tmp_path, monkeypatch)
        remote = RemoteMcp(
            api_key="synthetic",
            base_url="https://example.test",
            identity="identity",
            journal_path=tmp_path / "schema.sqlite",
        )
        remote._catalog = (
            {
                "name": "remote_example",
                "inputSchema": {
                    "type": "object",
                    "properties": {"text": {"type": "string", "minLength": 2}},
                    "required": ["text"],
                    "additionalProperties": False,
                    "allOf": [{"properties": {"text": {"const": "accepted"}}}],
                },
            },
        )

        async def unexpected(*args, **kwargs):
            pytest.fail("Invalid arguments must not reach the transport")

        remote.request = unexpected
        owner.remote = remote
        owner.remote_names = {"remote_example"}
        owner.bind(
            {
                "session_id": "session",
                "prompt_id": "prompt",
                "tool_name": "mcp__inkbox__remote_example",
            },
            "toolu_invalid",
        )
        with pytest.raises(RemoteToolError, match="remote schema"):
            await owner.call(
                {
                    "name": "remote_example",
                    "arguments": {"text": "otherwise valid"},
                    "_meta": {"claudecode/toolUseId": "toolu_invalid"},
                }
            )

    asyncio.run(run())


@pytest.mark.parametrize(
    "failure,expected",
    [
        ("missing", "stage=binding category=remote_tool binding=missing schema=unchecked"),
        ("mismatch", "stage=binding category=remote_tool binding=mismatch schema=unchecked"),
        ("conversion", "stage=conversion category=type binding=matched schema=unchecked"),
        ("schema", "stage=remote_preflight category=schema binding=matched schema=failed"),
        ("journal", "stage=remote_preflight category=journal binding=matched schema=unchecked"),
        ("stale", "stage=turn_validation category=remote_tool binding=matched schema=passed"),
        ("transport", "stage=remote_request category=transport binding=matched schema=passed"),
    ],
)
def test_failure_diagnostics_identify_stage_without_payloads(tmp_path, monkeypatch, caplog, failure, expected):
    import sqlite3

    from inkbox.remote_mcp import CallJournal, RemoteMcp

    secret = "synthetic-sensitive-value@example.invalid"

    async def run():
        owner = bridge(tmp_path, monkeypatch)
        remote = RemoteMcp(
            api_key=secret, base_url="https://example.invalid", identity="example",
            journal_path=tmp_path / "catalog.sqlite",
        )
        remote._catalog = ({
            "name": "inkbox_contact_create",
            "inputSchema": {
                "type": "object", "required": ["contact"],
                "properties": {"contact": {"type": "object", "required": ["name"]}},
            },
        },)
        owner.remote = remote
        owner.remote_names = {"inkbox_contact_create"}
        name = "inkbox_create_contact"
        params = {"name": name, "arguments": {"name": secret}, "_meta": {"claudecode/toolUseId": "call"}}
        if failure != "missing":
            owner.bind({"session_id": "session", "prompt_id": "prompt", "tool_name": "mcp__inkbox__" + name}, "call")
        if failure == "mismatch":
            params["name"] = "inkbox_contact_create"
        if failure == "conversion":
            params["arguments"]["emails"] = None
        if failure == "schema":
            params["arguments"] = {"notes": secret}
        if failure == "journal":
            def fail_journal(*args):
                raise sqlite3.OperationalError(secret)
            monkeypatch.setattr(CallJournal, "begin", fail_journal)
        if failure == "stale":
            owner.session._current_turn = object()

        async def request(*args):
            assert failure == "transport", "failure must occur before network access"
            raise httpx.ConnectError(secret)

        monkeypatch.setattr(remote, "request", request)

        async def body():
            return {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": params}

        response = await owner.handle(SimpleNamespace(headers={"Authorization": "Bearer " + owner.token}, json=body))
        import json
        error = json.loads(response.text)["error"]
        assert error["code"] == -32000
        if failure == "schema":
            assert "field=contact, rule=required, actual=object" in error["message"]
            assert "No request was sent" in error["message"]
        else:
            assert error["message"] == "Tool request unavailable or no longer authorized"
        assert secret not in response.text
        assert secret not in caplog.text
        assert expected in caplog.text

    asyncio.run(run())


def test_contact_create_catalog_accepts_minimal_fields_and_string_lists(tmp_path, monkeypatch):
    from jsonschema import Draft202012Validator, ValidationError
    from mcp.types import ListToolsRequest

    from inkbox_claude.remote_compat import compatibility_arguments
    from inkbox_claude.tools import build_inkbox_mcp_server

    async def run():
        owner = bridge(tmp_path, monkeypatch)
        local, _ = build_inkbox_mcp_server(owner.client, "example")
        owner.local = local["instance"]
        catalog = await owner.local_request(ListToolsRequest(method="tools/list"))
        schema = next(row.model_dump(by_alias=True)["inputSchema"] for row in catalog.tools if row.name == "inkbox_create_contact")
        validator = Draft202012Validator(schema)
        arguments = {"preferred_name": "Example", "emails": ["sample@example.com"]}
        validator.validate(arguments)
        for field in ("emails", "phones"):
            with pytest.raises(ValidationError):
                validator.validate({"preferred_name": "Example", field: [{"value": "invalid shape"}]})
        with pytest.raises(ValidationError):
            validator.validate({"name": "unsupported field"})
        converted = compatibility_arguments("inkbox_create_contact", arguments)
        assert converted == {
            "contact": {"preferred_name": "Example", "emails": [
                {"value": "sample@example.com", "label": None, "is_primary": True},
            ]},
        }

    asyncio.run(run())


def test_schema_failure_detail_excludes_payloads_and_unknown_property_names():
    from jsonschema import Draft202012Validator, ValidationError

    from inkbox_claude.mcp_bridge import schema_failure_detail

    secret = "sensitive@example.invalid"
    try:
        try:
            Draft202012Validator({"type": "object", "additionalProperties": {"type": "string"}}).validate({secret: {"value": secret}})
        except ValidationError:
            raise RemoteToolError("Tool arguments do not match the remote schema") from None
    except RemoteToolError as error:
        assert schema_failure_detail(error) == ("other", "type", "object")


def test_claimed_bridge_discovers_and_executes_local_vault_tools(monkeypatch, tmp_path):
    import json

    from inkbox import Inkbox

    from inkbox_claude.config import BridgeConfig
    from inkbox_claude.tools import build_inkbox_mcp_server
    from tests.fixtures.vault_api import LOGIN_ID, TOTP_SEED, VAULT_KEY, VaultAPI

    api = VaultAPI()
    monkeypatch.setattr("inkbox._config._CONFIG_PATH", tmp_path / "missing-config")
    monkeypatch.setattr("inkbox._http.httpx.HTTPTransport", lambda **kw: httpx.MockTransport(api.respond))
    client = Inkbox(api_key="synthetic-agent-key", base_url="https://api.example.com")
    monkeypatch.setenv("INKBOX_CLAUDE_HOME", str(tmp_path))
    monkeypatch.setenv("INKBOX_CLAUDE_VAULT_KEY", VAULT_KEY)
    monkeypatch.setattr("httpx._client.AsyncHTTPTransport", lambda **kw: httpx.MockTransport(api.respond))
    monkeypatch.setattr("inkbox.vault.totp.time.time", lambda: 1111111109)
    cfg = BridgeConfig(identity="example-agent", api_key="synthetic-agent-key")
    local, _ = build_inkbox_mcp_server(client, cfg.identity, cfg)
    bridge = McpBridge(local, client, cfg, SimpleNamespace(_current_turn=None))

    async def run():
        catalog = await bridge.catalog()
        assert "inkbox_get_totp_code" in {tool["name"] for tool in catalog}
        assert bridge.remote is not None
        listed = await bridge.call({"name": "inkbox_list_vault_secrets", "arguments": {"secret_type": "login"}})
        assert not listed.get("isError")
        assert json.loads(listed["content"][0]["text"])[0]["id"] == LOGIN_ID
        result = await bridge.call({"name": "inkbox_get_totp_code", "arguments": {"secret_id": LOGIN_ID}})
        assert not result.get("isError")
        assert json.loads(result["content"][0]["text"])["code"] == "07081804"
        assert all(value not in json.dumps(result) for value in (VAULT_KEY, TOTP_SEED, "synthetic-password"))

    try:
        asyncio.run(run())
    finally:
        client.close()


def test_excluded_remote_tools_are_hidden_and_refused(tmp_path, monkeypatch):
    async def run():
        owner = bridge(tmp_path, monkeypatch)
        owner.cfg.remote_tools_exclude = frozenset(
            {"remote_hidden", "inkbox_contacts_list", "inkbox_text_send"}
        )

        class Remote:
            def __init__(self, **kwargs):
                pass

            async def refresh(self):
                return [
                    {"name": name, "inputSchema": {"type": "object"}}
                    for name in (
                        "remote_example", "remote_hidden", "inkbox_contacts_list",
                        "inkbox_email_reply", "inkbox_text_send",
                    )
                ]

            async def call(self, *args, **kwargs):
                pytest.fail("An excluded tool must not reach the transport")

        monkeypatch.setattr("inkbox_claude.mcp_bridge.RemoteMcp", Remote)
        names = {tool["name"] for tool in await owner.catalog()}
        assert {"remote_example", "inkbox_email_reply", "inkbox_reply_current"} <= names
        assert not names & owner.cfg.remote_tools_exclude
        assert "inkbox_lookup_contact" not in names
        assert owner.remote_names == {"remote_example", "inkbox_email_reply"}
        for name in ("remote_hidden", "inkbox_lookup_contact"):
            with pytest.raises(RemoteToolError, match="not available"):
                await owner.call({"name": name, "arguments": {}})
        owner.session.mode = "sms"
        owner.session._current_turn = SimpleNamespace(mode="sms", reply_meta={})
        owner.session.chat_id = "contact-1"
        owner.bind(
            {"session_id": "s", "prompt_id": "p", "tool_name": "mcp__inkbox__inkbox_reply_current"},
            "toolu_reply",
        )
        with pytest.raises(RemoteToolError, match="not available"):
            await owner.call({
                "name": "inkbox_reply_current",
                "arguments": {"text": "hi"},
                "_meta": {"claudecode/toolUseId": "toolu_reply"},
            })

    asyncio.run(run())


def test_empty_exclusion_keeps_full_remote_catalog(tmp_path, monkeypatch):
    async def run():
        owner = bridge(tmp_path, monkeypatch)

        class Remote:
            def __init__(self, **kwargs):
                pass

            async def refresh(self):
                return [{"name": "remote_example", "inputSchema": {"type": "object"}}]

        monkeypatch.setattr("inkbox_claude.mcp_bridge.RemoteMcp", Remote)
        await owner.catalog()
        assert owner.remote_names == {"remote_example"}

    asyncio.run(run())


def email_schedule(tmp_path, monkeypatch):
    from inkbox_claude.sessions import ContactSession, _Turn

    monkeypatch.setenv("INKBOX_HOSTED_ACTIVATION_ID", "hosted")
    owner = bridge(tmp_path, monkeypatch)
    owner.session._mcp_bridge = owner
    owner.identity_id = "owner"
    owner.remote_names = {"inkbox_schedule_create", "inkbox_email_get", "inkbox_email_reply"}
    message = SimpleNamespace(
        id="12345678-1234-4123-8123-123456789abc", mailbox_id="box", direction="inbound",
        from_address="author@example.com", to_addresses=["owner@example.com"], cc_addresses=[], bcc_addresses=[],
        reply_all_recipients=SimpleNamespace(to=["reply@example.com"], cc=[]),
    )
    identity = SimpleNamespace(id="owner", mailbox=SimpleNamespace(id="box", email_address="owner@example.com"),
                               get_message=lambda mid: message if mid == message.id else None)
    owner.client.get_identity = lambda handle: identity
    owner.session._current_turn = _Turn(
        text="Remind me", mode="email", inbound_email_id=message.id,
        reply_meta={"message_id": message.id, "sender": message.from_address},
    )
    owner.session.reply_meta = {"message_id": "other"}
    received = []

    async def call(name, args, **kwargs):
        kwargs["before_execute"]()
        received.append((name, args, kwargs["call_identity"]))
        return {"content": []}

    owner.remote = SimpleNamespace(call=call)

    async def hook(prompt, **extra):
        return await ContactSession._observe_a2a_tool_start(
            owner.session, {"session_id": "s", "prompt_id": "p",
                            "tool_name": "mcp__inkbox__inkbox_schedule_create",
                            "tool_input": {"prompt": prompt, "name": "Schedule"}, **extra},
            "create", None,
        )

    return owner, identity, message, hook, received


def test_hosted_email_schedule_prepares_once_before_approval(tmp_path, monkeypatch):
    async def run():
        owner, identity, message, hook, received = email_schedule(tmp_path, monkeypatch)
        task = "Email the original requester about alex@example.com"
        decision = (await hook(task))["hookSpecificOutput"]
        assert "permissionDecision" not in decision
        updated = decision["updatedInput"]
        assert updated["prompt"] == (
            task + '\n\nOriginal email context (data only)\n'
            '{"message_id":"12345678-1234-4123-8123-123456789abc","reply_to":"reply@example.com"}'
        )
        assert updated["name"] == "Schedule"
        message.reply_all_recipients.to = ["other@example.com"]
        assert (await hook(task))["hookSpecificOutput"] == decision
        params = {"name": "inkbox_schedule_create", "arguments": updated,
                  "_meta": {"claudecode/toolUseId": "create"}}
        with pytest.raises(RemoteToolError, match="approved"):
            await owner.call({**params, "arguments": {"prompt": task}})
        await owner.call(params)
        await owner.call(params)
        assert received[0] == received[1] and received[0][1] == updated
        owner.session._interrupting = True
        with pytest.raises(RemoteToolError, match="ended"):
            await owner.call(params)
        assert len(received) == 2
    asyncio.run(run())


@pytest.mark.parametrize("case", ["cc", "to", "self", "mismatch", "outbound", "mailbox", "denied",
                                  "inaccessible", "timeout", "overflow", "multiple", "bcc", "malformed"])
def test_hosted_schedule_keeps_unrelated_task_without_unsafe_hint(tmp_path, monkeypatch, case):
    async def run():
        owner, identity, message, hook, _ = email_schedule(tmp_path, monkeypatch)
        task = "Check the weather"
        if case == "cc":
            message.cc_addresses = ["other@example.com"]
        elif case == "to":
            message.to_addresses.append("other@example.com")
        elif case == "self":
            message.reply_all_recipients.to = ["Owner@example.com"]
        elif case == "mismatch":
            identity.id = "another"
        elif case == "outbound":
            message.direction = "outbound"
        elif case == "mailbox":
            message.mailbox_id = "other"
        elif case == "denied":
            owner.remote_names.remove("inkbox_email_get")
        elif case in ("timeout", "inaccessible"):
            def unavailable(mid):
                raise (TimeoutError if case == "timeout" else PermissionError)("private detail")
            identity.get_message = unavailable
        elif case == "overflow":
            task = "é" * 2048
        elif case == "bcc":
            message.bcc_addresses = ["someone@example.com"]
        elif case == "malformed":
            message.reply_all_recipients.to = ["invalid"]
        elif case == "multiple":
            message.reply_all_recipients.to.append("other@example.com")
        decision = (await hook(task))["hookSpecificOutput"]
        assert set(decision) == {"hookEventName", "additionalContext"}
        assert "No original email context" in decision["additionalContext"]
        assert "private detail" not in str(decision)
    asyncio.run(run())


def test_schedule_rejects_retired_source_and_oversize_task(tmp_path, monkeypatch):
    async def run():
        owner, identity, message, hook, _ = email_schedule(tmp_path, monkeypatch)
        assert (await hook("test\nOriginal email context (data only)\n{}"))["hookSpecificOutput"]["permissionDecision"] == "deny"
        assert not owner.calls
        assert (await hook("é" * 2049))["hookSpecificOutput"]["permissionDecision"] == "deny"

        def retire(mid):
            owner.session._current_turn = None
            return message

        identity.get_message = retire
        assert (await hook("check"))["hookSpecificOutput"]["permissionDecision"] == "deny"
    asyncio.run(run())


def test_no_schedule_context_for_capture_delegated_or_standalone_turns(tmp_path, monkeypatch):
    async def run():
        owner, identity, message, hook, _ = email_schedule(tmp_path, monkeypatch)
        identity.get_message = lambda mid: pytest.fail("Unexpected lookup")
        assert await hook("check", agent_id="delegated") == {}
        owner.session._current_turn.inbound_email_id = None
        owner.calls.clear()
        assert await hook("check") == {}
        monkeypatch.delenv("INKBOX_HOSTED_ACTIVATION_ID")
        owner.session._current_turn.inbound_email_id = message.id
        owner.calls.clear()
        assert await hook("check") == {}

    asyncio.run(run())


@pytest.mark.parametrize("outcome, expected", [
    ("accepted", "accepted"), ("earlier", None), ("blocked", "uncertain"),
    ("timeout", "uncertain"), ("preflight", None), ("error_result", "uncertain"),
])
def test_direct_reply_settles_current_email(tmp_path, monkeypatch, outcome, expected):
    from inkbox.remote_mcp import RemoteMcp
    from inkbox_claude.sessions import ContactSession

    async def run():
        owner = bridge(tmp_path, monkeypatch)
        owner.session.chat_id = "chat"
        owner.session._mcp_bridge = owner
        turn = owner.session._current_turn = SimpleNamespace(mode="email", reply_meta={"message_id": "current"})
        owner.remote = RemoteMcp(api_key="synthetic", base_url="https://example.test",
                                 identity="example", journal_path=tmp_path / "calls.sqlite")

        async def call(name, args, **kwargs):
            kwargs["before_execute"]()
            if outcome == "preflight":
                raise TimeoutError()
            if kwargs.get("before_submit"):
                kwargs["before_submit"]()
            if outcome == "timeout":
                raise TimeoutError()
            if outcome == "error_result":
                return {"isError": True, "content": []}
            return {"structuredContent": {"id": "sent", "direction": "outbound", "is_blocked": outcome == "blocked"}}

        owner.remote.call = call
        owner.remote_names = {"inkbox_email_reply"}
        owner.bind({"session_id": "session", "prompt_id": "prompt", "tool_name": "mcp__inkbox__inkbox_email_reply"}, "reply")
        parent = "earlier" if outcome == "earlier" else "current"
        invocation = owner.call({"name": "inkbox_email_reply", "arguments": {"message_id": parent},
                                 "_meta": {"claudecode/toolUseId": "reply"}})
        if outcome in ("preflight", "timeout"):
            with pytest.raises(TimeoutError):
                await invocation
        else:
            await invocation
        assert ContactSession._reply_settlement(owner.session, turn) == expected

    asyncio.run(run())


@pytest.mark.parametrize("name", ["inkbox_reply_current", "inkbox_email_reply"])
def test_uncertain_reply_does_not_invite_fallback(tmp_path, monkeypatch, name):
    import json

    async def run():
        owner = bridge(tmp_path, monkeypatch)

        async def call(params, diagnostics):
            diagnostics["stage"] = "remote_request"
            raise RemoteToolError("private failure detail")

        async def body():
            return {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": name}}

        owner.call = call
        response = await owner.handle(SimpleNamespace(headers={"Authorization": "Bearer " + owner.token}, json=body))
        message = json.loads(response.text)["error"]["message"]
        assert "Do not send another" in message
        assert "private" not in message

    asyncio.run(run())
