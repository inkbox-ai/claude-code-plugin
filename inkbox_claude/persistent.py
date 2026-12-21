"""Temporary model input for one native, serialized channel turn."""
from __future__ import annotations

import asyncio
import hashlib
import json
import sqlite3
from contextlib import asynccontextmanager
from uuid import uuid4

from .conversation import _context, _live, _require, _text
from .managed_work import ConversationRefused, FreshSessionRequired
from .voice_notes import message_for, pending


SOURCE = ("organization_id", "identity_id", "activation_id", "scope_revision",
          "execution_id", "trigger_id", "live_ids", "channel", "conversation_id")


class PersistentRuntime:
    """The embedding application supplies a trusted model transport socket."""

    def __init__(self, socket_path):
        self.socket_path = socket_path

    async def notify(self, op, bundle):
        if not bundle:
            return
        try:
            async with asyncio.timeout(3):
                reader, writer = await asyncio.open_unix_connection(self.socket_path)
                try:
                    frame = {"op": op, "source": {k: bundle[k] for k in SOURCE}}
                    writer.write(json.dumps(frame, separators=(",", ":")).encode() + b"\n")
                    await writer.drain()
                    await reader.readline()
                finally:
                    writer.close()
        except (OSError, ValueError, KeyError, TypeError):
            # A lost notification expires independently of delivery settlement.
            pass

    async def maintain(self, inbox):
        """Keep queued deliveries and running turns attached during long waits."""
        while True:
            await asyncio.sleep(90)
            try:
                rows = inbox.db.execute(
                    "SELECT json_extract(payload,'$.hosted_delivery.conversation') FROM deliveries "
                    "WHERE activation=? AND state IN ('pending','dispatching') "
                    "AND json_type(payload,'$.hosted_delivery.conversation')='object'",
                    (inbox.activation_id,),
                ).fetchall()
                for i in range(0, len(rows), 8):
                    await asyncio.gather(*(self.notify("hold", json.loads(row[0])) for row in rows[i:i + 8]))
            except (sqlite3.Error, ValueError):
                continue

    @staticmethod
    def supports(envelope, bundle):
        # Delayed transcriptions and separate snapshot owners must not lose
        # their boundary by going through an ordinary channel queue.
        return (bundle["channel"] in {"email", "sms", "imessage", "slack", "whatsapp"}
                and envelope.get("companion") is None and len(bundle["live_ids"]) == 1
                and not pending(message_for(envelope)))

    async def dispatch(self, gateway, envelope, bundle, key):
        from aiohttp import web
        from .whatsapp import receive

        if not self.supports(envelope, bundle):
            return web.Response(status=503, text="Conversation support unavailable")
        live = _live(envelope)
        if bundle["channel"] == "email":
            message = live["data"]["message"]
            if (message.get("is_group") or message.get("cc_addresses")
                    or message.get("bcc_addresses") or len(message.get("to_addresses") or []) > 1):
                bundle = {**bundle, "facts": [], "memories": [], "recent": []}
        if not gateway.cfg.contact_memories_enabled:
            bundle = {**bundle, "memories": []}
        conversation = NativeTurn(self.socket_path, key, bundle)
        event_key = "inkbox:event:" + bundle["trigger_id"]
        if gateway._dedup_begin(event_key):
            return web.json_response({"ok": True, "deduped": True})
        try:
            if bundle["channel"] == "whatsapp":
                response = await receive(gateway, live, turn_context=conversation)
            else:
                handler = {
                    "email": gateway._on_mail_received,
                    "sms": gateway._on_text_received,
                    "imessage": gateway._on_imessage_received,
                    "slack": gateway._on_slack_received,
                }[bundle["channel"]]
                response = await handler(live, conversation=conversation)
        except BaseException:
            gateway._dedup_rollback(event_key)
            raise
        gateway._dedup_commit(event_key)
        return response


def turn_options(conversation, meta):
    """Keep temporary fields out of reply metadata and saved channel input."""
    if conversation is None:
        return {}
    meta.update(contact=None, contact_memories=[], agent_identity=None, requires_conversation=True)
    if meta.get("conversation_kind") == "group":
        conversation.bundle = {**conversation.bundle, "facts": [], "memories": [], "recent": []}
    return {"conversation": conversation}


class NativeTurn:
    """One socket lifetime, one session generation and one native turn."""

    def __init__(self, socket_path, key, bundle):
        self.socket_path = socket_path
        self.key = key
        self.previous_session = None
        self.bundle = bundle

    @asynccontextmanager
    async def open(self, session_id, text):
        from inkbox.conversation import prepare_conversation

        _require(_text(session_id) and self.bundle is not None)
        bundle = self.bundle
        binding = dict(version=1, harness="claude", session_id=session_id,
                       session_key=self.key, nonce=str(uuid4()),
                       live_sha256=hashlib.sha256(text.encode()).hexdigest(),
                       context_sha256=hashlib.sha256(json.dumps(
                           bundle, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False,
                       ).encode()).hexdigest(),
                       omitted_hints=[k for k in ("facts", "memories", "recent") if not bundle[k]],
                       **{k: bundle[k] for k in SOURCE})
        _require(session_id != self.previous_session)
        # A lost acknowledgement may have reserved this nonce. Reconcile it
        # with the host before submission. Never retry the native turn itself.
        delays = (0.25, 0.5, 1, 2, 4, 6, 8)
        deadline = asyncio.get_running_loop().time() + 45
        for attempt in range(len(delays) + 1):
            writer = None
            try:
                async with asyncio.timeout_at(min(deadline, asyncio.get_running_loop().time() + 12)):
                    reader, writer = await asyncio.open_unix_connection(self.socket_path)
                    connection = ModelInput(reader, writer, binding, bundle)
                    connection.send("open", **({"previous_session": self.previous_session} if self.previous_session else {}))
                    ready = await connection.read()
                break
            except (OSError, EOFError):
                if writer:
                    writer.close()
                if attempt == len(delays) or asyncio.get_running_loop().time() + delays[attempt] >= deadline:
                    raise
                await asyncio.sleep(delays[attempt])
            except BaseException:
                if writer:
                    writer.close()
                raise
        try:
            if (ready.get("op") == "ready" and ready.get("admitted") is False
                    and ready.get("reason") == "fresh_session" and self.previous_session is None):
                self.previous_session = session_id
                raise FreshSessionRequired()
            if (ready.get("op") == "ready" and ready.get("admitted") is False
                    and ready.get("reason") == "context_changed"):
                raise ConversationRefused("Conversation changed before submission")
            _require(ready.get("op") == "ready" and ready.get("admitted") is True
                     and _text(ready.get("generation")))
            # Inspect before submission as well as at model time. A known
            # source cannot become a new trigger after a lost receipt.
            known = ready.get("known_ids")
            prepare_conversation(bundle, known_ids=known, budget=0)
            live = {binding["trigger_id"], *binding["live_ids"]}
            _require(all(source not in live for source, _ in known))
            binding["generation"] = ready["generation"]
            self.bundle = None
            try:
                yield connection
                async with asyncio.timeout(10):
                    await connection.finish()
            finally:
                await connection.close()
        finally:
            writer.close()


class ModelInput:
    """Respond only to requests attributed to the bound main turn."""

    def __init__(self, reader, writer, binding, bundle):
        self.reader = reader
        self.writer = writer
        self.binding = binding
        self.bundle = bundle
        self.worker = None
        self.finishing = False

    def send(self, op, **fields):
        data = {"op": op, "binding": self.binding, **fields}
        self.writer.write(json.dumps(data, separators=(",", ":")).encode() + b"\n")

    async def read(self):
        line = await self.reader.readline()
        if not line:
            raise EOFError("Conversation transport closed")
        data = json.loads(line)
        _require(isinstance(data, dict) and data.get("binding") == self.binding)
        return data

    def bind(self, session_id, turn_id):
        _require(self.bundle is not None and self.worker is None and _text(turn_id)
                 and session_id == self.binding["session_id"])
        self.binding["turn_id"] = turn_id
        self.send("bind")
        self.worker = asyncio.create_task(self._respond())

    async def _respond(self):
        from inkbox.conversation import prepare_conversation

        sequence = 0
        try:
            while True:
                request = await self.read()
                if request.get("op") == "closed":
                    _require(self.finishing and sequence > 0 and type(request.get("applied")) is int
                             and request["applied"] == sequence)
                    return
                index = request.get("live_index")
                _require(not self.finishing and request.get("op") == "input"
                         and request.get("purpose") == "main"
                         and type(index) is int and index >= 0
                         and type(request.get("sequence")) is int and request["sequence"] == sequence)
                prepared = prepare_conversation(
                    self.bundle, known_ids=request["known_ids"], budget=request["budget"],
                )
                context = _context(prepared)
                patch = []
                if context:
                    patch.append({"op": "add", "path": f"/messages/{index}",
                                  "value": {"role": "user", "content": context}})
                self.send("patch", sequence=sequence, patch=patch)
                sequence += 1
                await self.writer.drain()
        finally:
            self.writer.close()

    async def finish(self):
        _require(self.worker is not None)
        self.finishing = True
        if not self.worker.done():
            self.send("finish")
        await self.worker

    async def close(self):
        self.bundle = None
        if self.worker is not None:
            self.worker.cancel()
            await asyncio.gather(self.worker, return_exceptions=True)
