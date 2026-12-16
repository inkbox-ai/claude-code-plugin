import asyncio
import json
import logging

import pytest
from claude_agent_sdk import (
    AssistantMessage, ResultMessage, TextBlock, ToolResultBlock, ToolUseBlock, UserMessage,
)

from inkbox_claude.webhook_telemetry import WebhookTurn, webhook_turn


def result(**kwargs):
    return ResultMessage(subtype="success", duration_ms=2, duration_api_ms=1,
                         is_error=False, num_turns=1, session_id="private", **kwargs)


def tool_request():
    return AssistantMessage([ToolUseBlock("private-id", "private-tool", {"secret": "private"})], "model")


def tool_result(error=False):
    return UserMessage([ToolResultBlock("private-id", "private output", is_error=error)])


@pytest.mark.parametrize("messages, expected", [
    ([result(result="I refuse to do this")], "text_only"),
    ([AssistantMessage([TextBlock("private")], "model"), result()], "text_only"),
    ([result(stop_reason="refusal")], "model_refusal"),
    ([AssistantMessage([], "model", stop_reason="refusal"), result()], "model_refusal"),
    ([result(permission_denials=[{"tool_input": "private"}])], "permission_denied"),
    ([tool_request(), UserMessage([ToolResultBlock("other")]), result()], "tool_unconfirmed"),
    ([tool_request(), result()], "tool_unconfirmed"),
    ([tool_request(), tool_result(True), result()], "tool_error"),
    ([tool_request(), tool_result(), result()], "tool_success"),
    ([tool_request(), tool_result()], "unconfirmed"),
    ([UserMessage([ToolResultBlock("private")], parent_tool_use_id="nested"), result()], "empty"),
])
def test_sdk_outcomes(messages, expected, caplog):
    caplog.set_level(logging.INFO)
    with webhook_turn("external", "private\nforged") as turn:
        for message in messages:
            turn.observe(message)
    [line] = caplog.messages
    assert "private" not in line and "forged" not in line
    record = json.loads(line)
    assert record["outcome"] == expected
    assert record["status"] == "returned"


@pytest.mark.parametrize("exc, status", [(TimeoutError, "timeout"), (RuntimeError, "error"),
                                         (asyncio.CancelledError, "cancelled")])
def test_failures_propagate_without_logging_exception_text(exc, status, caplog):
    caplog.set_level(logging.INFO)
    with pytest.raises(exc), webhook_turn("inbound"):
        raise exc("private")
    [line] = caplog.messages
    assert "private" not in line
    assert json.loads(line)["status"] == status


def test_partial_execution_does_not_hide_denial():
    turn = WebhookTurn()
    for message in [tool_request(), tool_result(), result(permission_denials=[{}])]:
        turn.observe(message)
    assert turn.outcome() == "permission_denied"
    assert turn.tool_successes == 1
