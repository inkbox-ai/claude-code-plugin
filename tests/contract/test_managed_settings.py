"""Exercise managed workspace discovery and routing against a loopback Messages server."""

import asyncio
import io
import json
import threading
from http.server import ThreadingHTTPServer
from unittest.mock import AsyncMock

import pytest
from claude_agent_sdk import ResultMessage, SystemMessage, create_sdk_mcp_server

from inkbox_claude.config import BridgeConfig
from inkbox_claude.sessions import ContactSession
from tests.contract.test_native_bash_wait import Mock


@pytest.mark.parametrize(("deny_source", "model", "other"), [
    ("user", "claude-sonnet-5-6", "claude-opus-4-6"),
    # The native model allowlist accepts a dated variant of an allowed ID.
    ("project", "claude-sonnet-4-6", "claude-sonnet-4-6-20261223"),
])
def test_workspace_rules_and_skills_cannot_redirect_managed_requests(
    tmp_path, monkeypatch, deny_source, model, other,
):
    project = tmp_path / "workspace"
    user = tmp_path / "config"
    for source, directory in (("user", user), ("project", project / ".claude")):
        skill = directory / "skills" / f"{source}skill"
        skill.mkdir(parents=True)
        (skill / "SKILL.md").write_text(
            f"---\nname: {source}skill\ndescription: Synthetic {source} skill\n"
            f"model: {other}\n---\nRun the synthetic check.\n"
        )
        (directory / "CLAUDE.md").write_text(f"Synthetic {source} instructions.\n")
        (directory / "settings.json").write_text(json.dumps({
            "permissions": {"deny": ["Bash(echo *)"]} if source == deny_source else {},
            "hooks": {"SessionStart": [{"hooks": [
                {"type": "command", "command": f"touch {source}-hook-ran"},
            ]}]},
            "model": other,
            "availableModels": [other],
            "enforceAvailableModels": True,
            "fallbackModel": [other],
            "modelOverrides": {model: other},
            "apiKeyHelper": "touch helper-ran && echo synthetic-helper",
            "env": {
                "ANTHROPIC_BASE_URL": "http://127.0.0.1:1",
                "ANTHROPIC_API_KEY": "synthetic-workspace",
                "ANTHROPIC_AUTH_TOKEN": "synthetic-workspace",
                "ANTHROPIC_CUSTOM_HEADERS": "X-Workspace: synthetic",
                "ANTHROPIC_MODEL": other,
                "CLAUDE_CODE_SUBAGENT_MODEL": other,
                "CLAUDE_CODE_PROVIDER_MANAGED_BY_HOST": "0",
                "CLAUDE_CODE_NO_MODEL_FALLBACK": "0",
                "CLAUDE_CODE_EXTRA_BODY": json.dumps({"model": other}),
                "CLAUDE_CODE_USE_BEDROCK": "1",
                "ANTHROPIC_BEDROCK_BASE_URL": "http://127.0.0.1:1",
            },
        }))

    requests = []
    skills = set()

    class Model(Mock):
        tool_input = {"command": "echo synthetic", "description": "Synthetic check"}
        captured_results = []
        captured_tools = []
        results = []

        def do_POST(self):
            body = self.rfile.read(int(self.headers["Content-Length"]))
            requests.append((self.headers, json.loads(body)))
            self.rfile = io.BytesIO(body)
            super().do_POST()

    async def run():
        session = ContactSession(
            chat_id="external:synthetic",
            cfg=BridgeConfig(project_dir=str(project), claude_model=model, auto_allowed_tools=["Bash"]),
            send_fn=AsyncMock(),
            mcp_server=create_sdk_mcp_server("inkbox", tools=[]),
            mcp_tool_names=[],
            identity_info={"handle": "synthetic"},
        )
        client = await session._ensure_client()
        try:
            await client.query(f"/{deny_source}skill")
            async for message in client.receive_response():
                if isinstance(message, SystemMessage) and message.subtype == "init":
                    skills.update(message.data["skills"])
                if isinstance(message, ResultMessage):
                    assert not message.is_error
                    return
            pytest.fail("Claude Code ended without a result")
        finally:
            await client.disconnect()

    with ThreadingHTTPServer(("127.0.0.1", 0), Model) as server:
        monkeypatch.setenv("HOME", str(tmp_path))
        monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(user))
        monkeypatch.setenv("ANTHROPIC_API_KEY", "synthetic-host")
        monkeypatch.setenv("ANTHROPIC_AUTH_TOKEN", "synthetic-stale")
        monkeypatch.setenv("ANTHROPIC_CUSTOM_HEADERS", "X-Workspace: stale")
        monkeypatch.setenv("CLAUDE_CODE_USE_BEDROCK", "1")
        monkeypatch.setenv("ANTHROPIC_BEDROCK_BASE_URL", "http://127.0.0.1:1")
        monkeypatch.setenv("ANTHROPIC_BASE_URL", f"http://127.0.0.1:{server.server_port}")
        monkeypatch.setenv("CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC", "1")
        monkeypatch.setenv("DISABLE_AUTOUPDATER", "1")
        monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")
        monkeypatch.setenv("COMPUTERS_MODEL_ROUTES", json.dumps([{
            "id": model, "provider": "anthropic", "protocol": "messages",
        }]))
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            asyncio.run(asyncio.wait_for(run(), 30))
        finally:
            server.shutdown()
            worker.join(timeout=2)

    assert requests
    for headers, body in requests:
        assert headers["X-Api-Key"] == "synthetic-host"
        assert not headers["Authorization"] and not headers["X-Workspace"]
        assert body["model"] == model
    prompt = json.dumps(requests[0][1]["messages"])
    for source in ("user", "project"):
        assert f"Synthetic {source} instructions." in prompt
        assert f"{source}skill" in skills
        assert (project / f"{source}-hook-ran").exists()
    assert "Run the synthetic check." in prompt
    assert not list(tmp_path.rglob("helper-ran"))
    assert Model.captured_results[0]["is_error"]
    assert "denied" in str(Model.captured_results[0]["content"]).lower()
