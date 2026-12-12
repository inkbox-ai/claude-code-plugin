import json

import pytest

from inkbox_claude.config import VoiceStack, read_config, resolve_voice_stack


def test_read_config_defaults(monkeypatch):
    for var in (
        "INKBOX_API_KEY", "INKBOX_IDENTITY", "INKBOX_ALLOW_ALL_USERS",
        "INKBOX_ALLOWED_USERS", "INKBOX_AUTO_ALLOWED_TOOLS", "INKBOX_BASE_URL",
        "INKBOX_CONTACT_MEMORIES_ENABLED",
        "INKBOX_A2A_PROGRESS_INTERVAL_SECONDS",
    ):
        monkeypatch.delenv(var, raising=False)
    cfg = read_config()
    assert cfg.base_url == ""
    assert cfg.require_signature is True
    assert cfg.contact_memories_enabled is True
    assert cfg.a2a_progress_interval_seconds == 180
    assert "Read" in cfg.auto_allowed_tools
    assert "Bash" not in cfg.auto_allowed_tools


def test_read_config_env(monkeypatch):
    monkeypatch.setenv("INKBOX_API_KEY", "ApiKey_test")
    monkeypatch.setenv("INKBOX_IDENTITY", "code-agent")
    monkeypatch.setenv("INKBOX_BASE_URL", "https://proxy.example")
    monkeypatch.setenv("INKBOX_ALLOWED_USERS", "+15551234567, me@example.com")
    monkeypatch.setenv("INKBOX_AUTO_ALLOWED_TOOLS", "Read,Grep")
    cfg = read_config()
    assert cfg.api_key == "ApiKey_test"
    assert cfg.base_url == "https://proxy.example"
    assert cfg.allowed_users == ["+15551234567", "me@example.com"]
    assert cfg.auto_allowed_tools == ["Read", "Grep"]


def test_contact_memories_can_be_disabled(monkeypatch):
    monkeypatch.setenv("INKBOX_CONTACT_MEMORIES_ENABLED", "false")
    assert read_config().contact_memories_enabled is False


def test_a2a_progress_interval_can_be_configured(monkeypatch):
    monkeypatch.setenv("INKBOX_A2A_PROGRESS_INTERVAL_SECONDS", "60")
    assert read_config().a2a_progress_interval_seconds == 60


def _clear_realtime_env(monkeypatch):
    for var in (
        "INKBOX_REALTIME_ENABLED", "INKBOX_REALTIME_API_KEY", "OPENAI_API_KEY",
        "INKBOX_REALTIME_MODEL", "INKBOX_REALTIME_VOICE",
        "INKBOX_REALTIME_FALLBACK_TO_INKBOX_STT_TTS",
    ):
        monkeypatch.delenv(var, raising=False)


def test_realtime_disabled_by_default(monkeypatch):
    _clear_realtime_env(monkeypatch)
    assert read_config().realtime.enabled is False


def test_realtime_needs_both_flag_and_key(monkeypatch):
    # Flag on but no key → still disabled (gateway would have nothing to dial).
    _clear_realtime_env(monkeypatch)
    monkeypatch.setenv("INKBOX_REALTIME_ENABLED", "true")
    assert read_config().realtime.enabled is False

    # Flag on + key → enabled.
    monkeypatch.setenv("INKBOX_REALTIME_API_KEY", "sk-rt")
    cfg = read_config()
    assert cfg.realtime.enabled is True
    assert cfg.realtime.api_key == "sk-rt"


def test_realtime_key_falls_back_to_openai_env(monkeypatch):
    _clear_realtime_env(monkeypatch)
    monkeypatch.setenv("INKBOX_REALTIME_ENABLED", "1")
    monkeypatch.setenv("OPENAI_API_KEY", "sk-openai")
    cfg = read_config()
    assert cfg.realtime.enabled is True
    assert cfg.realtime.api_key == "sk-openai"


def test_canonical_voice_stack_wins_over_legacy_realtime(monkeypatch):
    _clear_realtime_env(monkeypatch)
    monkeypatch.setenv("INKBOX_REALTIME_ENABLED", "true")
    monkeypatch.setenv("INKBOX_REALTIME_API_KEY", "sk-old")
    monkeypatch.setenv("INKBOX_VOICE_STACK", "inkbox_voice_ai")
    cfg = read_config()
    assert cfg.voice_stack is VoiceStack.INKBOX_VOICE_AI


def test_legacy_realtime_install_resolves_to_realtime(monkeypatch):
    _clear_realtime_env(monkeypatch)
    monkeypatch.delenv("INKBOX_VOICE_STACK", raising=False)
    monkeypatch.setenv("INKBOX_REALTIME_ENABLED", "true")
    monkeypatch.setenv("INKBOX_REALTIME_API_KEY", "sk-old")
    assert read_config().voice_stack is VoiceStack.OPENAI_REALTIME


def test_invalid_voice_stack_fails_closed_to_local_and_is_reported(monkeypatch):
    monkeypatch.setenv("INKBOX_VOICE_STACK", "magic")
    cfg = read_config()
    assert cfg.voice_stack is VoiceStack.INKBOX_TTS_STT
    assert cfg.voice_stack_invalid_value == "magic"


def test_voice_authority_and_voicemail_config(monkeypatch):
    monkeypatch.setenv("INKBOX_VOICE_AI_AUTHORITY_MODE", "yolo")
    monkeypatch.setenv("INKBOX_VOICEMAIL_DETECTION", "disabled")
    cfg = read_config()
    assert cfg.voice_ai_authority_mode == "yolo"
    assert cfg.voicemail_detection == "disabled"


def test_resolve_voice_stack_defaults_to_tts_stt():
    assert resolve_voice_stack(None) == (VoiceStack.INKBOX_TTS_STT, "")


def test_inbound_tool_policy(monkeypatch):
    monkeypatch.delenv("INKBOX_INBOUND_TOOL_POLICY", raising=False)
    assert read_config().inbound_tool_policy == "ask"
    monkeypatch.setenv("INKBOX_INBOUND_TOOL_POLICY", "AUTO")
    assert read_config().inbound_tool_policy == "auto"
    monkeypatch.setenv("INKBOX_INBOUND_TOOL_POLICY", "always")
    with pytest.raises(ValueError, match="INKBOX_INBOUND_TOOL_POLICY"):
        read_config()


def test_extra_mcp_servers(monkeypatch):
    monkeypatch.delenv("INKBOX_EXTRA_MCP_SERVERS", raising=False)
    assert read_config().extra_mcp_servers == {}
    servers = {
        "remote": {"type": "http", "url": "https://mcp.example.test", "headers": {"Authorization": "Bearer ${TOKEN}"}},
        "local": {"command": "example-mcp", "args": ["--stdio"]},
    }
    monkeypatch.setenv("INKBOX_EXTRA_MCP_SERVERS", json.dumps(servers))
    cfg = read_config()
    assert cfg.extra_mcp_servers == servers
    assert "Bearer" not in repr(cfg)


@pytest.mark.parametrize("raw", [
    "not json",
    "[]",
    '{"inkbox": {"type": "http", "url": "https://mcp.example.test"}}',
    '{"x": "https://mcp.example.test"}',
    '{"x": {"type": "ws", "url": "wss://mcp.example.test"}}',
    '{"x": {"type": ["http"], "url": "https://mcp.example.test"}}',
    '{"x": {"type": {"http": 1}, "url": "https://mcp.example.test"}}',
    '{"x": {"type": "http"}}',
    '{"x": {"type": "http", "url": "https://mcp.example.test", "headers": {"Authorization": 1}}}',
])
def test_invalid_extra_mcp_servers_fail_without_echoing_values(monkeypatch, raw):
    monkeypatch.setenv("INKBOX_EXTRA_MCP_SERVERS", raw)
    with pytest.raises(ValueError, match="INKBOX_EXTRA_MCP_SERVERS") as error:
        read_config()
    assert "example.test" not in str(error.value)


def test_remote_tools_exclude(monkeypatch):
    monkeypatch.delenv("INKBOX_REMOTE_TOOLS_EXCLUDE", raising=False)
    assert read_config().remote_tools_exclude == frozenset()
    monkeypatch.setenv("INKBOX_REMOTE_TOOLS_EXCLUDE", " inkbox_a, ,inkbox_b ")
    assert read_config().remote_tools_exclude == {"inkbox_a", "inkbox_b"}
