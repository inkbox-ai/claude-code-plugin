"""Exercise the live probe against the gateway's actual webhook log format."""

import json
import logging

import pytest
from claude_agent_sdk import ResultMessage

from inkbox_claude.webhook_telemetry import webhook_turn
from tests.live import test_external_event_intelligence as probe


def start(event_id):
    return f"INFO inkbox_claude.sessions: [session external:live-e2e:{event_id}] Claude Code session started (resume=fresh)"


def test_signed_event_probe_requires_its_own_completed_turn(monkeypatch, caplog):
    caplog.set_level(logging.INFO)
    with webhook_turn("external") as turn:
        turn.observe(ResultMessage(subtype="success", duration_ms=1, duration_api_ms=1,
                                   is_error=False, num_turns=1, session_id="private", result="private"))
    [record] = caplog.records
    summary = f"INFO {record.name}: {record.getMessage()}"
    reads = iter(())

    def post(envelope):
        nonlocal reads
        marker = start(envelope["id"])
        old = f"{start('old')}\n{summary}\n"
        inbound = summary.replace('"external"', '"inbound"')
        reads = iter([old, old + marker, old + marker + "\n" + inbound,
                      old + marker + "\n" + summary])
        return 200, '{"ok":true}'

    monkeypatch.setattr(probe, "_post_external_event", post)
    monkeypatch.setattr(probe, "_gateway_log", lambda: next(reads))
    monkeypatch.setattr(probe, "POLL_EVERY_S", 0)
    probe.test_signed_external_event_completes_agent_turn()
    assert list(reads) == []


@pytest.mark.parametrize("changes", [
    {"failed": True}, {"completed": False}, {"status": "timeout"}, {"status": "cancelled"},
])
def test_unsuccessful_turn_does_not_pass(changes):
    summary = {"event": "claude_webhook_turn", "kind": "external", "status": "returned",
               "completed": True, "failed": False, **changes}
    log = start("1") + "\nINFO inkbox_claude.webhook_telemetry: " + json.dumps(summary)
    with pytest.raises(pytest.fail.Exception, match="did not complete successfully"):
        probe._turn_completed(log, "1")


def test_probe_rejects_overlapping_external_sessions():
    with pytest.raises(pytest.fail.Exception, match="overlapping"):
        probe._turn_completed(start("1") + "\n" + start("2"), "1")
