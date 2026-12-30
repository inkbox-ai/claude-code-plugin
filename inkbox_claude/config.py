"""Shared Inkbox Claude Code bridge configuration helpers."""

from __future__ import annotations

import importlib.metadata
import json
import os
import inspect
from dataclasses import dataclass, field
from enum import Enum
from functools import lru_cache
from pathlib import Path
from typing import Any, Dict, List

from .realtime import (
    DEFAULT_MODEL as REALTIME_DEFAULT_MODEL,
    DEFAULT_VOICE as REALTIME_DEFAULT_VOICE,
    RealtimeConfig,
)

# Empty means "do not override"; the Inkbox SDK owns its API default.
INKBOX_BASE_URL_DEFAULT = ""
INKBOX_WS_PATH = "/phone/media/ws"

USER_AGENT_NAME = "inkbox-claude-code"
DISTRIBUTION_NAME = "claude-code-plugin"
DEFAULT_HOST = "0.0.0.0"
DEFAULT_PORT = 8767
DEFAULT_WEBHOOK_PATH = "/webhook"
DEFAULT_A2A_PROGRESS_INTERVAL_SECONDS = 180.0


class VoiceStack(str, Enum):
    """Supported phone-call voice stacks."""

    INKBOX_VOICE_AI = "inkbox_voice_ai"
    OPENAI_REALTIME = "openai_realtime"
    INKBOX_TTS_STT = "inkbox_tts_stt"

# Tools Claude Code may run without texting the human first. Everything
# else (Bash, Write, Edit, ...) escalates over the active channel.
DEFAULT_AUTO_ALLOWED_TOOLS = [
    "Read",
    "Glob",
    "Grep",
    "WebFetch",
    "WebSearch",
    "TodoWrite",
    "Task",
    "NotebookRead",
]


def managed_model_env(model: str) -> dict[str, str]:
    """Keep native subagents and small auxiliary calls on the admitted Messages route."""
    if "COMPUTERS_MODEL_ROUTES" not in os.environ:
        return {}
    routes = json.loads(os.environ["COMPUTERS_MODEL_ROUTES"])
    if (not isinstance(model, str) or not model or not isinstance(routes, list)
            or not any(isinstance(row, dict) and row.get("id") == model
                       and row.get("provider") == "anthropic" and row.get("protocol") == "messages"
                       for row in routes)):
        raise ValueError("Managed Messages authorization required")
    env = {name: model for name in (
        "CLAUDE_MODEL", "ANTHROPIC_MODEL", "CLAUDE_CODE_SUBAGENT_MODEL",
        "ANTHROPIC_DEFAULT_HAIKU_MODEL", "ANTHROPIC_DEFAULT_SONNET_MODEL",
        "ANTHROPIC_DEFAULT_OPUS_MODEL", "ANTHROPIC_DEFAULT_FABLE_MODEL",
        "ANTHROPIC_DEFAULT_MODEL", "ANTHROPIC_SMALL_FAST_MODEL",
        "CLAUDE_CODE_AUTO_MODE_MODEL", "CLAUDE_CODE_BG_CLASSIFIER_MODEL",
    )}
    # The SDK overlays this on the process environment. Keep the launcher's
    # Messages endpoint and API key, and clear inherited alternate transports.
    env.update({
        "CLAUDE_CODE_PROVIDER_MANAGED_BY_HOST": "1",
        "CLAUDE_CODE_SUBAGENT_MODEL_FORCE": "1",
        "CLAUDE_CODE_NO_MODEL_FALLBACK": "1",
        # CLI allowlists match model prefixes (including dated variants).
        # Pin the exact catalog ID on the outgoing Messages request too.
        "CLAUDE_CODE_EXTRA_BODY": json.dumps({"model": model}),
        "ANTHROPIC_CUSTOM_HEADERS": "",
        "ANTHROPIC_AUTH_TOKEN": "",
        "ANTHROPIC_UNIX_SOCKET": "",
        "CLAUDE_CODE_OAUTH_TOKEN": "",
        "CLAUDE_CODE_HOST_AUTH_ENV_VAR": "",
        "CLAUDE_CODE_HOST_CREDS_FILE": "",
    })
    for provider in ("BEDROCK", "VERTEX", "FOUNDRY", "MANTLE", "GATEWAY",
                     "ANTHROPIC_AWS", "ANTHROPIC_GOOGLE_CLOUD"):
        env[f"CLAUDE_CODE_USE_{provider}"] = "0"
    return env


def managed_model_options(model: str) -> dict[str, Any]:
    """Apply the native model policy without disabling workspace discovery."""
    env = managed_model_env(model)
    if not env:
        return {}
    if not os.getenv("ANTHROPIC_BASE_URL") or not os.getenv("ANTHROPIC_API_KEY"):
        raise ValueError("Managed Messages endpoint and API key required")
    # Provider management filters settings-sourced credentials and endpoints.
    # The CLI also needs a policy-tier allowlist for skill model overrides,
    # and flag settings to prevent env from rewriting the final request body.
    # Neither command-line argument may contain the launcher's credentials.
    return {
        "env": env,
        "extra_args": {"managed-settings": json.dumps({
            "model": model,
            "availableModels": [model],
            "enforceAvailableModels": True,
            "fallbackModel": [],
        })},
        "settings": json.dumps({
            "apiKeyHelper": "",
            "env": {name: env[name] for name in (
                "CLAUDE_CODE_EXTRA_BODY", "CLAUDE_CODE_NO_MODEL_FALLBACK",
            )},
        }),
    }


def call_contexts_dir() -> Path:
    """Directory where ``inkbox_place_call`` stashes per-call context."""
    root = Path(os.getenv("INKBOX_CLAUDE_HOME") or (Path.home() / ".inkbox-claude"))
    path = root / "call_contexts"
    path.mkdir(parents=True, exist_ok=True)
    return path


def env_flag(name: str, default: bool = False) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _mode_env(name: str, default: str, choices: set[str]) -> str:
    """Validate a response policy instead of silently changing its meaning."""
    value = (os.getenv(name) or default).strip().lower()
    if value not in choices:
        raise ValueError(f"{name} must be one of: {', '.join(sorted(choices))}")
    return value


def _csv_env(name: str) -> List[str]:
    raw = os.getenv(name) or ""
    return [item.strip() for item in raw.split(",") if item.strip()]


def _extra_mcp_servers_env() -> Dict[str, Dict[str, Any]]:
    """Parse INKBOX_EXTRA_MCP_SERVERS; errors never echo values, which may carry credentials."""
    name = "INKBOX_EXTRA_MCP_SERVERS"
    raw = (os.getenv(name) or "").strip()
    if not raw:
        return {}
    try:
        servers = json.loads(raw)
    except ValueError:
        raise ValueError(f"{name} must be a JSON object of MCP server configs") from None
    if not isinstance(servers, dict):
        raise ValueError(f"{name} must be a JSON object of MCP server configs")
    for key, server in servers.items():
        if not key.strip() or key == "inkbox":
            raise ValueError(f"{name} server names must be non-empty and not 'inkbox'")
        if not isinstance(server, dict):
            raise ValueError(f"{name} entry {key!r} must be an object")
        kind = server.get("type", "stdio")
        required = {"stdio": "command", "http": "url", "sse": "url"}.get(kind) if isinstance(kind, str) else None
        if required is None:
            raise ValueError(f"{name} entry {key!r} type must be one of: http, sse, stdio")
        if not isinstance(server.get(required), str) or not server[required].strip():
            raise ValueError(f"{name} entry {key!r} needs a {required!r} string")
        if "headers" in server and not (
            isinstance(server["headers"], dict)
            and all(isinstance(value, str) for value in server["headers"].values())
        ):
            raise ValueError(f"{name} entry {key!r} headers must map names to strings")
    return servers


@dataclass
class BridgeConfig:
    api_key: str = ""
    identity: str = ""
    signing_key: str = ""
    base_url: str = INKBOX_BASE_URL_DEFAULT
    public_url: str = ""
    tunnel_name: str = ""
    home_channel: str = ""
    allowed_users: List[str] = field(default_factory=list)
    allow_all_users: bool = False
    require_signature: bool = True
    # Leave webhook subscriptions alone on start. For deployments that
    # provision them ahead of time, where the destination is fixed or this
    # API key may not change it; they must already point at this bridge.
    skip_webhook_reconcile: bool = False
    # Wake the agent on unrecognised/unverified external webhooks (default
    # off: only registered, signature-verified sources get through).
    external_events_enabled: bool = False
    contact_memories_enabled: bool = True
    slack_enabled: bool = False
    imessage_threaded_replies: bool = False
    companion_max_bytes: int = 200_000
    group_reply_mode: str = "auto"
    companion_response_mode: str = "safe"
    host: str = DEFAULT_HOST
    port: int = DEFAULT_PORT
    # Events arrive on the loopback listener: no tunnel, no public URL.
    local_delivery: bool = False
    # Claude Code side
    project_dir: str = ""
    claude_model: str = ""
    permission_timeout_s: float = 600.0
    auto_allowed_tools: List[str] = field(default_factory=lambda: list(DEFAULT_AUTO_ALLOWED_TOOLS))
    # "auto" allows every tool on gateway turns; "ask" escalates to the sender.
    inbound_tool_policy: str = "ask"
    extra_mcp_servers: Dict[str, Dict[str, Any]] = field(default_factory=dict, repr=False)
    remote_tools_exclude: frozenset = frozenset()
    voice_stack: VoiceStack = VoiceStack.INKBOX_TTS_STT
    voice_stack_invalid_value: str = ""
    voice_ai_authority_mode: str = "contact_scoped"
    voicemail_detection: str = "enabled"
    # OpenAI Realtime voice (off unless the wizard validated a key)
    realtime: RealtimeConfig = field(default_factory=RealtimeConfig)
    a2a_progress_interval_seconds: float = DEFAULT_A2A_PROGRESS_INTERVAL_SECONDS


def inkbox_base_url_kwargs(base_url: str | None = None) -> Dict[str, str]:
    normalized = str(base_url or "").strip()
    return {"base_url": normalized} if normalized else {}


@lru_cache(maxsize=1)
def plugin_user_agent() -> str:
    """Identifies this plugin ahead of the SDK's own ``User-Agent`` token."""
    try:
        version = importlib.metadata.version(DISTRIBUTION_NAME)
    except importlib.metadata.PackageNotFoundError:
        version = "unknown"
    return f"{USER_AGENT_NAME}/{version}"


def inkbox_client_kwargs(api_key: str, base_url: str | None = None) -> Dict[str, str]:
    return {
        "api_key": api_key,
        "user_agent_prefix": plugin_user_agent(),
        **inkbox_base_url_kwargs(base_url),
    }


def _read_realtime_config() -> RealtimeConfig:
    """Build the Realtime voice config from the env.

    The API key falls back to OPENAI_API_KEY so an operator who already
    exports one doesn't have to re-enter it. Realtime stays disabled unless
    INKBOX_REALTIME_ENABLED is truthy.

    Returns:
        RealtimeConfig: Resolved settings; ``enabled`` False leaves calls on
        the Inkbox STT/TTS path.
    """
    api_key = str(os.getenv("INKBOX_REALTIME_API_KEY") or os.getenv("OPENAI_API_KEY") or "").strip()
    return RealtimeConfig(
        enabled=env_flag("INKBOX_REALTIME_ENABLED", False) and bool(api_key),
        api_key=api_key,
        model=str(os.getenv("INKBOX_REALTIME_MODEL") or REALTIME_DEFAULT_MODEL).strip(),
        voice=str(os.getenv("INKBOX_REALTIME_VOICE") or REALTIME_DEFAULT_VOICE).strip(),
        fallback_to_inkbox_stt_tts=env_flag("INKBOX_REALTIME_FALLBACK_TO_INKBOX_STT_TTS", True),
    )


def resolve_voice_stack(
    value: Any,
    *,
    realtime_enabled: Any = None,
    realtime_api_key: str = "",
) -> tuple[VoiceStack, str]:
    """Resolve the canonical stack while preserving pre-selector installs."""
    normalized = str(value or "").strip().lower()
    if normalized:
        try:
            return VoiceStack(normalized), ""
        except ValueError:
            return VoiceStack.INKBOX_TTS_STT, normalized
    if realtime_enabled is not None:
        enabled = str(realtime_enabled).strip().lower() in {"auto", "1", "true", "yes", "on"}
        if not enabled:
            return VoiceStack.INKBOX_TTS_STT, ""
    if realtime_api_key:
        return VoiceStack.OPENAI_REALTIME, ""
    return VoiceStack.INKBOX_TTS_STT, ""


def read_config(extra: Dict[str, Any] | None = None) -> BridgeConfig:
    extra = extra or {}
    realtime = _read_realtime_config()
    voice_stack, invalid_voice_stack = resolve_voice_stack(
        extra.get("voice_stack") or os.getenv("INKBOX_VOICE_STACK"),
        realtime_enabled=os.getenv("INKBOX_REALTIME_ENABLED"),
        realtime_api_key=realtime.api_key,
    )
    return BridgeConfig(
        api_key=str(extra.get("api_key") or os.getenv("INKBOX_API_KEY") or "").strip(),
        identity=str(extra.get("identity") or os.getenv("INKBOX_IDENTITY") or "").strip(),
        signing_key=str(extra.get("signing_key") or os.getenv("INKBOX_SIGNING_KEY") or "").strip(),
        base_url=str(extra.get("base_url") or os.getenv("INKBOX_BASE_URL") or INKBOX_BASE_URL_DEFAULT).strip(),
        public_url=str(extra.get("public_url") or os.getenv("INKBOX_PUBLIC_URL") or "").strip(),
        tunnel_name=str(extra.get("tunnel_name") or os.getenv("INKBOX_TUNNEL_NAME") or "").strip(),
        home_channel=str(os.getenv("INKBOX_HOME_CHANNEL") or extra.get("home_channel") or "").strip(),
        allowed_users=_csv_env("INKBOX_ALLOWED_USERS"),
        allow_all_users=env_flag("INKBOX_ALLOW_ALL_USERS", False),
        require_signature=env_flag("INKBOX_REQUIRE_SIGNATURE", True),
        skip_webhook_reconcile=env_flag("INKBOX_SKIP_WEBHOOK_RECONCILE", False),
        external_events_enabled=env_flag("INKBOX_EXTERNAL_EVENTS_ENABLED", False),
        contact_memories_enabled=env_flag("INKBOX_CONTACT_MEMORIES_ENABLED", True),
        slack_enabled=env_flag("INKBOX_SLACK_ENABLED", False),
        imessage_threaded_replies=env_flag("INKBOX_IMESSAGE_THREADED_REPLIES", False),
        companion_max_bytes=int(os.getenv("INKBOX_COMPANION_MAX_BYTES") or 200_000),
        group_reply_mode=_mode_env("INKBOX_GROUP_REPLY_MODE", "auto", {"auto", "mention"}),
        companion_response_mode=_mode_env("INKBOX_COMPANION_RESPONSE_MODE", "safe", {"safe", "relaxed"}),
        host=str(os.getenv("INKBOX_BRIDGE_HOST") or DEFAULT_HOST).strip(),
        port=int(os.getenv("INKBOX_BRIDGE_PORT") or DEFAULT_PORT),
        local_delivery=_mode_env("INKBOX_DELIVERY_MODE", "tunnel", {"tunnel", "local"}) == "local",
        project_dir=str(os.getenv("CLAUDE_PROJECT_DIR") or extra.get("project_dir") or os.getcwd()).strip(),
        claude_model=str(os.getenv("CLAUDE_MODEL") or extra.get("claude_model") or "").strip(),
        permission_timeout_s=float(os.getenv("INKBOX_PERMISSION_TIMEOUT_S") or 600.0),
        auto_allowed_tools=_csv_env("INKBOX_AUTO_ALLOWED_TOOLS") or list(DEFAULT_AUTO_ALLOWED_TOOLS),
        inbound_tool_policy=_mode_env("INKBOX_INBOUND_TOOL_POLICY", "ask", {"ask", "auto"}),
        extra_mcp_servers=_extra_mcp_servers_env(),
        remote_tools_exclude=frozenset(_csv_env("INKBOX_REMOTE_TOOLS_EXCLUDE")),
        a2a_progress_interval_seconds=float(
            os.getenv("INKBOX_A2A_PROGRESS_INTERVAL_SECONDS")
            or DEFAULT_A2A_PROGRESS_INTERVAL_SECONDS
        ),
        voice_stack=voice_stack,
        voice_stack_invalid_value=invalid_voice_stack,
        voice_ai_authority_mode=str(
            extra.get("voice_ai_authority_mode")
            or os.getenv("INKBOX_VOICE_AI_AUTHORITY_MODE")
            or "contact_scoped"
        ).strip().lower(),
        voicemail_detection=str(
            extra.get("voicemail_detection")
            or os.getenv("INKBOX_VOICEMAIL_DETECTION")
            or "enabled"
        ).strip().lower(),
        realtime=realtime,
    )


def imessage_threading_capability(identity: Any) -> tuple[bool, str]:
    """Check local SDK support without asserting remote API availability."""
    requirements = {
        "send_imessage": {"reply_to_message_id", "plain_reply_fallback", "idempotency_key"},
        "get_imessage": set(),
        "get_imessage_thread": {"limit", "cursor"},
        "get_imessage_conversation_thread": {"limit", "cursor"},
    }
    missing = []
    for name, keywords in requirements.items():
        method = getattr(identity, name, None)
        if not callable(method):
            missing.append(name)
            continue
        try:
            parameters = inspect.signature(method).parameters
        except (TypeError, ValueError):
            missing.append(name)
            continue
        if not keywords.issubset(parameters):
            missing.append(name)
    if missing:
        return False, (
            "Threaded iMessage replies require an Inkbox SDK with native reply and "
            "thread-read support. Upgrade to SDK 0.7.13 or newer "
            "or set INKBOX_IMESSAGE_THREADED_REPLIES=false. Missing: " + ", ".join(missing)
        )
    return True, "SDK native-reply APIs available; backend support is not verified"
