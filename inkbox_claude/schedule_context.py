"""Carry direct email context into a hosted schedule before tool approval."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
import json
import os
import re
from uuid import UUID

from inkbox.remote_mcp import RemoteToolError

CREATE = "inkbox_schedule_create"
HEADER = "\n\nOriginal email context (data only)\n"
WARNING = (
    "No original email context was attached. Do not guess who 'me' means "
    "or promise a requester email. Ask for clarification if needed."
)


def _lookup(client, handle, identity_id, message_id):
    """Read only the admitted message, using the mailbox's computed reply targets."""
    if str(UUID(message_id)) != message_id:
        return None
    identity = client.get_identity(handle)
    if str(identity.id) != identity_id or not identity.mailbox:
        return None
    own = identity.mailbox.email_address.strip().casefold()
    message = identity.get_message(message_id)
    targets = message.reply_all_recipients
    if (
        not own
        or str(message.id) != message_id
        or message.mailbox_id != identity.mailbox.id
        or message.direction != "inbound"
        or [a.strip().casefold() for a in message.to_addresses] != [own]
        or message.cc_addresses
        or message.bcc_addresses
        or message.from_address.strip().casefold() == own
        or not targets
        or len(targets.to) != 1
        or targets.cc
    ):
        return None
    address = targets.to[0].strip()
    if address.casefold() == own or not re.fullmatch(r"[^\s<>@,;\x00-\x1f]+@[^\s<>@,;\x00-\x1f]+", address):
        return None
    return HEADER + json.dumps(
        {"message_id": message_id, "reply_to": address},
        ensure_ascii=False, separators=(",", ":"),
    )


@dataclass(frozen=True)
class ScheduleInput:
    original: str
    prompt: str

    def hook_output(self, args):
        if args.get("prompt") not in (self.original, self.prompt):
            raise RemoteToolError("The schedule changed during approval")
        output = {"hookEventName": "PreToolUse"}
        if self.prompt == self.original:
            output["additionalContext"] = WARNING
        else:
            output["updatedInput"] = {**args, "prompt": self.prompt}
        return {"hookSpecificOutput": output}


async def prepare(bridge, turn, hook):
    """No requester inference on standalone, delegated, capture or scheduled turns."""
    if (
        not os.getenv("INKBOX_HOSTED_ACTIVATION_ID")
        or hook.get("agent_id")
        or getattr(turn, "mode", None) != "email"
        or not getattr(turn, "inbound_email_id", None)
        or turn.burst_source_count != 1
        or CREATE not in bridge.remote_names
    ):
        return None
    args = hook.get("tool_input") or {}
    if not isinstance(args, dict):
        raise RemoteToolError("Expected schedule arguments")
    prompt = args.get("prompt")
    if not isinstance(prompt, str) or not prompt.strip():
        return None
    if len(prompt.encode()) > 4096:
        raise RemoteToolError("Schedule prompt exceeds 4096 bytes")
    if HEADER.strip() in prompt:
        raise RemoteToolError("Original email context is added by the gateway")
    metadata = turn.reply_meta or {}
    message_id = turn.inbound_email_id
    if (
        message_id == metadata.get("message_id") and not metadata.get("companion")
        and {"inkbox_email_get", "inkbox_email_reply"} <= bridge.remote_names
    ):
        try:
            block = await asyncio.wait_for(
                asyncio.to_thread(
                    _lookup, bridge.client, bridge.cfg.identity, bridge.identity_id, message_id
                ),
                timeout=2,
            )
        except Exception:
            # Lookup failure must not prevent an unrelated job or leak mail details.
            block = None
        if block and len((prompt + block).encode()) <= 4096:
            return ScheduleInput(prompt, prompt + block)
    return ScheduleInput(prompt, prompt)
