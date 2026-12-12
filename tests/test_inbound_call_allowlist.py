import asyncio
import types

import pytest

from inkbox_claude import gateway
from inkbox_claude.config import BridgeConfig
from inkbox_claude.realtime import RealtimeConfig
from tests.test_gateway_call_ws import (
    _FakeContactSession,
    _FakeRequest,
    _FakeSessions,
    _FakeTextMsg,
    _ScriptedWS,
)
from tests.test_hosted_call_completion import _drain, _gateway, _payload

ALLOWED = "+15551234567"
OTHER = "+15559990000"
SCRIPT = ['{"event":"start"}', '{"event":"transcript","text":"hello","is_final":true}', '{"event":"stop"}']


class _Bridge:
    ran = closed = False

    async def run(self, **_callbacks):
        self.ran = True

    async def close(self):
        self.closed = True


def _call(monkeypatch, cfg, *, remote=OTHER, direction="inbound", realtime=False, tmp_path=None):
    """Run one call upgrade; returns (response, ws, session, bridges opened)."""
    ws = _ScriptedWS([_FakeTextMsg(data) for data in SCRIPT])
    monkeypatch.setattr(gateway, "web", types.SimpleNamespace(
        WebSocketResponse=lambda: ws,
        Response=lambda status, text: types.SimpleNamespace(status=status, text=text),
    ))
    monkeypatch.setattr(gateway, "WSMsgType", types.SimpleNamespace(TEXT="text"))
    opened = []

    async def open_bridge(*, config, meta):
        opened.append(meta)
        return _Bridge()

    monkeypatch.setattr(gateway, "open_inkbox_realtime_bridge", open_bridge)
    if realtime:
        cfg.realtime = RealtimeConfig(enabled=True, api_key="synthetic")
    gw = gateway.InkboxGateway(cfg)
    session = _FakeContactSession()
    gw.sessions = _FakeSessions(session)
    request = _FakeRequest()
    if direction == "outbound":
        monkeypatch.setenv("INKBOX_CLAUDE_HOME", str(tmp_path))
        (tmp_path / "call_contexts").mkdir(exist_ok=True)
        (tmp_path / "call_contexts" / "tok-1.json").write_text(f'{{"purpose":"follow up","to_number":"{remote}"}}')
        request.query = {"context_token": "tok-1"}
    elif remote:
        request.headers = {"X-Call-Context": f'{{"call_id":"call-1","remote_phone_number":"{remote}","direction":"inbound"}}'}
    response = asyncio.run(gw._handle_call_ws(request))
    return response, ws, session, opened


def _allowlist():
    return BridgeConfig(require_signature=False, allowed_users=[ALLOWED])


@pytest.mark.parametrize("realtime", [False, True], ids=["stt_tts", "realtime"])
@pytest.mark.parametrize("remote", [OTHER, ""], ids=["not_listed", "unknown"])
def test_inbound_call_from_unlisted_caller_is_refused(monkeypatch, realtime, remote):
    response, ws, session, opened = _call(monkeypatch, _allowlist(), remote=remote, realtime=realtime)
    assert response.status == 403
    assert opened == [] and ws.prepared is False and ws.sent == []
    assert session.inbound == [] and session.consults == []


@pytest.mark.parametrize("realtime", [False, True], ids=["stt_tts", "realtime"])
def test_inbound_call_from_listed_caller_is_served(monkeypatch, realtime):
    _response, ws, session, opened = _call(monkeypatch, _allowlist(), remote=ALLOWED, realtime=realtime)
    assert ws.prepared is True
    if realtime:
        assert len(opened) == 1
    else:
        assert ws.sent and session.inbound[0][2]["sender"] == ALLOWED


@pytest.mark.parametrize("realtime", [False, True], ids=["stt_tts", "realtime"])
def test_outbound_call_is_served_without_allowlist_entry(monkeypatch, tmp_path, realtime):
    _response, ws, session, opened = _call(
        monkeypatch, _allowlist(), direction="outbound", realtime=realtime, tmp_path=tmp_path)
    assert ws.prepared is True
    if realtime:
        assert opened[0].direction == "outbound"
    else:
        assert session.inbound[0][2]["direction"] == "outbound"


@pytest.mark.parametrize("cfg", [
    {"allowed_users": []},
    {"allowed_users": [ALLOWED], "allow_all_users": True},
], ids=["empty_allowlist", "allow_all"])
@pytest.mark.parametrize("remote", [OTHER, ""], ids=["any_caller", "unknown"])
def test_every_caller_is_served_without_an_allowlist(monkeypatch, cfg, remote):
    _response, ws, session, _opened = _call(
        monkeypatch, BridgeConfig(require_signature=False, **cfg), remote=remote)
    assert ws.prepared is True
    assert len(session.inbound) == 1


def _hosted(tmp_path, *, direction, remote, **cfg):
    async def scenario():
        gw, prompts = _gateway(tmp_path)
        for key, value in cfg.items():
            setattr(gw.cfg, key, value)
        payload = _payload()
        payload["data"]["call"].update(direction=direction, remote_phone_number=remote)
        response = await gw._on_hosted_call_ended(payload)
        await _drain(gw)
        return response, prompts

    return asyncio.run(scenario())


def test_hosted_call_end_skips_unlisted_inbound_caller(tmp_path):
    response, prompts = _hosted(tmp_path, direction="inbound", remote=OTHER, allowed_users=[ALLOWED])
    assert response == {"ok": True, "ignored": "sender-not-allowed"}
    assert prompts == []
    assert not (tmp_path / "hosted.json").exists()


@pytest.mark.parametrize(("direction", "remote", "cfg"), [
    ("inbound", ALLOWED, {"allowed_users": [ALLOWED]}),
    ("outbound", OTHER, {"allowed_users": [ALLOWED]}),
    ("inbound", OTHER, {}),
    ("inbound", OTHER, {"allowed_users": [ALLOWED], "allow_all_users": True}),
], ids=["listed_inbound", "outbound", "empty_allowlist", "allow_all"])
def test_hosted_call_end_runs_for_permitted_calls(tmp_path, direction, remote, cfg):
    response, prompts = _hosted(tmp_path, direction=direction, remote=remote, **cfg)
    assert response == {"ok": True}
    assert len(prompts) == 1
