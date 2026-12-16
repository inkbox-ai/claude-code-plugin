"""Per-turn SDK observations. Never send prompts, tool contents or replies to logs."""

import asyncio
import json
import logging
import re
from contextlib import contextmanager
from dataclasses import dataclass, field

logger = logging.getLogger(__name__)


@dataclass
class WebhookTurn:
    # IDs are only used to correlate results in memory. Never log them.
    _pending: dict[str, bool] = field(default_factory=dict, repr=False)
    shell_successes: int = 0
    tool_requests: int = 0
    tool_successes: int = 0
    tool_errors: int = 0
    permission_denied: bool = False
    refused: bool = False
    has_text: bool = False
    completed: bool = False
    failed: bool = False

    def observe(self, message):
        # Normal messages and subagent messages share a stream. A nested result
        # must not stand in for the webhook's own tool result.
        from claude_agent_sdk import (
            AssistantMessage, ResultMessage, TextBlock, ToolResultBlock, ToolUseBlock, UserMessage,
        )

        if getattr(message, "parent_tool_use_id", None):
            return
        if isinstance(message, ResultMessage):
            self.completed = True
            self.failed = message.is_error or message.subtype != "success"
            self.permission_denied |= bool(message.permission_denials)
            self.refused |= message.stop_reason == "refusal"
            self.has_text |= isinstance(message.result, str) and bool(message.result.strip())
        elif isinstance(message, (AssistantMessage, UserMessage)) and isinstance(message.content, list):
            if isinstance(message, AssistantMessage):
                self.refused |= message.stop_reason == "refusal"
                self.has_text |= any(isinstance(b, TextBlock) and b.text.strip() for b in message.content)
            for block in message.content:
                if isinstance(message, AssistantMessage) and isinstance(block, ToolUseBlock):
                    self._pending[block.id] = block.name == "Bash"
                    self.tool_requests += 1
                elif isinstance(block, ToolResultBlock):
                    shell = self._pending.pop(block.tool_use_id, None)
                    if shell is None:
                        continue  # Replay or result from outside this turn.
                    if block.is_error:
                        self.tool_errors += 1
                    else:
                        self.tool_successes += 1
                        if shell:
                            self.shell_successes += 1

    def outcome(self):
        if self.permission_denied:
            return "permission_denied"
        if self.refused:
            return "model_refusal"
        if self.failed:
            return "turn_error"
        if not self.completed:
            return "unconfirmed"
        if self.tool_errors:
            return "tool_error"
        if self._pending:
            return "tool_unconfirmed"
        if self.tool_successes:
            return "tool_success"
        return "text_only" if self.has_text else "empty"


@contextmanager
def webhook_turn(kind, event_id=None):
    turn = WebhookTurn()
    status = "returned"
    try:
        yield turn
    except asyncio.CancelledError:
        status = "cancelled"
        raise
    except TimeoutError:
        status = "timeout"
        raise
    except Exception:
        status = "error"
        raise
    finally:
        record = {
            "event": "claude_webhook_turn",
            "kind": kind,
            "status": status,
            "outcome": turn.outcome(),
            "tool_requests": turn.tool_requests,
            "tool_successes": turn.tool_successes,
            "shell_successes": turn.shell_successes,
            "tool_errors": turn.tool_errors,
            "permission_denied": turn.permission_denied,
            "refused": turn.refused,
            "has_text": turn.has_text,
            "completed": turn.completed,
            "failed": turn.failed,
        }
        if event_id and re.fullmatch(r"inbev_[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}", event_id):
            record["event_id"] = event_id
        logger.info("%s", json.dumps(record, separators=(",", ":")))
