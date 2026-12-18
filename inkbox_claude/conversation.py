"""Bind authenticated conversation deliveries to the local runtime."""
from __future__ import annotations

try:
    from inkbox.conversation_delivery import (
        InvalidConversation,
        background as _context,
        bind_delivery as _bundle,
        live_event as _live,
        run_isolated,
    )
except ModuleNotFoundError as error:
    if error.name != "inkbox.conversation_delivery":
        raise

    class InvalidConversation(ValueError):
        """The installed SDK cannot validate a conversation."""

    def _unavailable(*args, **kwargs):
        raise ImportError("Conversation support unavailable")

    _context = _bundle = _live = run_isolated = _unavailable


__all__ = ["InvalidConversation", "dispatch_persistent", "run_isolated"]


def _require(condition):
    if not condition:
        raise InvalidConversation("Invalid conversation delivery")


def _text(value):
    return isinstance(value, str) and bool(value.strip())


async def dispatch_persistent(gateway, envelope, activation_id):
    """Validate before routing. The channel worker inspects the active native session."""
    from aiohttp import web

    try:
        identity = getattr(gateway, "_identity", None)
        bundle = _bundle(envelope, mode="persistent", activation_id=activation_id,
                         identity_id=str(identity.id) if identity else None)
        from inkbox.conversation import prepare_conversation

        key = prepare_conversation(bundle, budget=0)["session_key"]
    except InvalidConversation:
        return web.Response(status=409, text="Invalid conversation delivery")
    except ImportError:
        return web.Response(status=503, text="Conversation support unavailable")

    runtime = getattr(gateway, "conversation_runtime", None)
    if runtime is None:
        return web.Response(status=503, text="Conversation support unavailable")
    return await runtime.dispatch(gateway, envelope, bundle, key)
