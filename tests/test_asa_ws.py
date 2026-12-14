"""Offline tests for the Agah push-server probe (agah/asa_ws.py)."""

import json

import pytest

import asa_ws


def _msg(subject: str, payload: bytes) -> bytes:
    return b"MSG %s 12 %d\r\n%s\r\n" % (subject.encode(), len(payload), payload)


def test_nats_parse_extracts_msg_subject_and_payload():
    buf = _msg("mdpThreshold.IRO1KSHJ0001", b"1,IRO1KSHJ0001,13000,12000")
    msgs, rest = asa_ws.nats_parse(buf)
    assert rest == b""
    (kind, subject, payload) = msgs[0]
    assert kind == "MSG" and subject == "mdpThreshold.IRO1KSHJ0001"
    assert payload == b"1,IRO1KSHJ0001,13000,12000"


def test_nats_parse_handles_multiple_chunks_and_ping():
    buf = (b"PING\r\n"
           b"MSG mdpMarketWatch.IRO1MSMI0001 11 4\r\nabcd\r\n"
           b"MSG mdpThreshold.IRO1MSMI0001 12 2\r\nxy\r\n")
    msgs, rest = asa_ws.nats_parse(buf)
    assert rest == b""
    assert [m[0] for m in msgs] == ["PING", "MSG", "MSG"]
    assert msgs[1][2] == b"abcd" and msgs[2][2] == b"xy"


def test_nats_parse_keeps_incomplete_and_unknown_framing_raw():
    # incomplete MSG (declared 99 bytes, only 3 present) → raw tail kept
    msgs, rest = asa_ws.nats_parse(b"MSG t 1 99\r\nabc")
    assert msgs == [] and rest.startswith(b"MSG")
    # unknown binary framing (the captured \x00\x00 style) → raw
    msgs, rest = asa_ws.nats_parse(b"\x00\x00.3,IRO1NOVN0001,1;24;5669536;4740;4750")
    assert msgs == [] and rest.startswith(b"\x00\x00")


def test_nats_parse_survives_error_lines():
    msgs, rest = asa_ws.nats_parse(b"-ERR 'Authorization Violation'\r\n")
    assert msgs and msgs[0][0] == "-ERR" and b"Authorization" in msgs[0][2]
    assert rest == b""


class _FakeWs:
    """Scripted WS: INFO first, then queued frames; raises on empty recv."""

    def __init__(self, frames):
        self._frames = list(frames)
        self.sent = []
        self.closed = False

    def send(self, data):
        self.sent.append(data)

    def recv(self):
        if not self._frames:
            raise TimeoutError("no more frames")
        return self._frames.pop(0)

    def close(self):
        self.closed = True


def test_collect_subscribes_and_parses_frames():
    payload = b"1,IRO1KSHJ0001,13000,12000"
    fake = _FakeWs([
        b'INFO {"server_id":"X","auth_required":true}\r\n',
        _msg("mdpThreshold.IRO1KSHJ0001", payload).decode(),
    ])
    out = asa_ws.collect("IRO1KSHJ0001", "jwt-token", seconds=0.01,
                         urls=["wss://fake/"], ws_factory=lambda url: fake)
    assert out["url"] == "wss://fake/"
    joins = "".join(fake.sent)
    assert "CONNECT" in joins and "jwt-token" in joins
    assert "SUB mdpThreshold.IRO1KSHJ0001" in joins
    assert "SUB mdpMarketWatch.IRO1KSHJ0001" in joins
    (frame,) = [f for f in out["frames"] if f["kind"] == "MSG"]
    assert frame["subject"] == "mdpThreshold.IRO1KSHJ0001"
    assert frame["text"] == "1,IRO1KSHJ0001,13000,12000"
    assert fake.closed


def test_collect_preserves_unknown_binary_frames_as_raw():
    raw = b"\x00\x00.3,IRO1NOVN0001,1;24;5669536;4740;4750"
    fake = _FakeWs([b"INFO {}\r\n", raw])
    out = asa_ws.collect("IRO1NOVN0001", "j", seconds=0.01,
                         urls=["wss://fake/"], ws_factory=lambda url: fake)
    recs = [f for f in out["frames"] if f["kind"] == "raw"]
    assert recs and recs[0]["hex"].startswith("00002e33")
    assert "IRO1NOVN0001" in recs[0]["text"]


def test_collect_rejects_empty_jwt():
    with pytest.raises(asa_ws.AsaWsError, match="accessToken2"):
        asa_ws.collect("IRO1KSHJ0001", "")


def test_collect_tries_next_node_on_failure():
    calls = []

    def factory(url):
        calls.append(url)
        if "101" in url:
            raise ConnectionRefusedError("down")
        return _FakeWs([b"INFO {}\r\n"])

    out = asa_ws.collect("IRO1KSHJ0001", "j", seconds=0.01,
                         urls=["wss://npush101/", "wss://npush102/"], ws_factory=factory)
    assert out["url"] == "wss://npush102/" and len(calls) == 2
