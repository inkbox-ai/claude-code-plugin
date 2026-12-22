"""Associate asynchronous turns with their durable delivery receipt."""

from __future__ import annotations

import asyncio
from contextlib import contextmanager
from contextvars import ContextVar


class FreshSessionRequired(Exception):
    """The queued message can start only in a new session."""


class ConversationRefused(ValueError):
    """The current conversation is no longer eligible to start."""


_current = ContextVar("managed_deliveries", default=())


def model_failure(error=None, status=None, text=None):
    """Classify a model provider error that ended a turn, or None when it is not one."""
    text = (text or "").lower()
    if (error == "billing_error" or status == 402 or "credit balance" in text or "billing_error" in text
            or "insufficient_quota" in text or "payment_required" in text or "payment required" in text):
        return "model_quota_exceeded"
    if (error == "authentication_failed" or status in {401, 403}
            or "authentication_error" in text or "permission_error" in text):
        return "model_auth_failed"
    if (error in {"rate_limit", "server_error"} or status == 429 or (status or 0) >= 500
            or "overloaded_error" in text or "rate_limit_error" in text):
        return "model_unavailable"
    from inkbox.model_refusals import refusal_reason

    reason = refusal_reason(text)
    if reason:
        return "model_auth_failed" if reason == "customer_model_key_rejected" else "model_quota_exceeded"
    return None


class ModelTurnError(RuntimeError):
    """A turn ended with a classified model provider error; nothing is still running."""

    failure = None

    def __init__(self, message, failure=None, refusal_reply=None):
        super().__init__(message)
        self.failure = failure or self.failure
        self.refusal_reply = refusal_reply


class DeliveryWork:
    """``done`` resolves to success; on failure, ``failure`` holds a classified
    model error code and ``uncertain`` marks a part that failed without one."""

    def __init__(self):
        self.parts = set()
        self.failed = False
        self.uncertain = False
        self.failure = None
        self.sealed = False
        self.done = asyncio.get_running_loop().create_future()

    def add(self, part):
        if self.done.done():
            raise RuntimeError("Delivery work was already completed")
        self.parts.add(part)

    def finish(self, part, *, success, failure=None):
        self.failed |= not success
        self.uncertain |= not success and failure is None
        self.failure = failure or self.failure
        self.parts.discard(part)
        self.check()

    def seal(self):
        self.sealed = True
        self.check()

    def check(self):
        if self.sealed and not self.parts and not self.done.done():
            self.done.set_result(not self.failed)


@contextmanager
def scope(work):
    token = _current.set(tuple(work))
    try:
        yield
    finally:
        _current.reset(token)


def attach(turn):
    for work in _current.get():
        if work not in turn.managed_work:
            work.add(id(turn))
            turn.managed_work.append(work)


def finish(turn, outcome, failure=None):
    # A classified model error outranks completion, never cancellation.
    success = outcome == "cancelled" or (outcome == "completed" and failure is None)
    for work in turn.managed_work:
        work.finish(id(turn), success=success, failure=None if success else failure)
    turn.managed_work.clear()


class TurnQueue(asyncio.Queue):
    def put_nowait(self, turn):
        if not turn.managed_admitted:
            attach(turn)
            turn.managed_admitted = True
        super().put_nowait(turn)


def spawn(coroutine, **kwargs):
    task = asyncio.create_task(coroutine, **kwargs)
    owners = _current.get()
    for work in owners:
        work.add(task)

    def finished(done):
        error = None if done.cancelled() else done.exception()
        success = not done.cancelled() and error is None
        failure = error.failure if isinstance(error, ModelTurnError) else None
        for work in owners:
            work.finish(done, success=success, failure=failure)

    if owners:
        task.add_done_callback(finished)
    return task
