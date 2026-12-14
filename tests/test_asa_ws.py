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


# ── auth matrix (the live failure: {"jwt": ...} → Authorization Violation) ──
def test_auth_variants_cover_bearer_and_jwt_shapes():
    v = asa_ws.auth_variants({"accessToken2": "T2", "accessToken": "AT",
                              "refreshToken": "RT", "userIdentifier": "U1"})
    names = [n for n, _, _ in v]
    assert names[0] == "auth_token-accessToken2"  # bearer first — jwt-only fails live
    assert "jwt-accessToken2" in names
    assert ("userpass-uid-accessToken2", {"user": "U1", "pass": "T2"}, {}) in v
    assert ("header-bearer-accessToken2", {},
            {"Authorization": "Bearer T2"}) in v
    # missing tokens produce no variants
    assert asa_ws.auth_variants({}) == []


class _MatrixWs(_FakeWs):
    """INFO first; -ERR for any CONNECT except the `accept_field` one."""

    def __init__(self, accept_field):
        super().__init__([b"INFO {}\r\n"])
        self._accept = accept_field

    def send(self, data):
        self.sent.append(data)
        if data.startswith("CONNECT"):
            if self._accept in data:
                self._frames.append(
                    _msg("mdpThreshold.IRO1NOVN0001", b"1,IRO1NOVN0001,13000,12000"))
            else:
                self._frames.append(b"-ERR 'Authorization Violation'\r\n")


def test_probe_auth_accepts_working_variant_and_reports_attempts():
    # a FRESH connection per attempt — like the real probe
    rep = asa_ws.probe_auth("IRO1NOVN0001",
                            {"accessToken2": "T2", "accessToken": "AT"},
                            seconds=0.05, urls=["wss://fake/"],
                            ws_factory=lambda url: _MatrixWs(accept_field='"token"'))
    assert rep["accepted"] == "token-accessToken2"
    assert rep["attempts"][0]["result"].startswith("REJECTED")
    assert rep["attempts"][1]["result"].startswith("ok")
    kinds = [f["kind"] for f in rep["dump"]["frames"]]
    assert "MSG" in kinds and "-ERR" not in kinds


def test_probe_auth_reports_all_rejected():
    with pytest.raises(asa_ws.AsaWsError, match="No auth variant accepted") as ei:
        asa_ws.probe_auth("IRO1NOVN0001", {"accessToken2": "T2"}, seconds=0.05,
                          urls=["wss://fake/"],
                          ws_factory=lambda url: _MatrixWs(accept_field='"never-matches"'))
    msg = str(ei.value)
    assert "auth_token-accessToken2: REJECTED" in msg
    assert "jwt-accessToken2: REJECTED" in msg


# ── auth-check: which token does the REAL app send? ───────────────
def _ws_line(rtype, payload):
    return json.dumps({"ts": "x", "type": rtype,
                       "url": "wss://npush102.agah.ir/", "payload": payload})


def test_auth_check_matches_connect_field_to_session(tmp_path):
    cap = tmp_path / "asa-network.ndjson"
    cap.write_text(
        _ws_line("ws-sent", 'CONNECT {"protocol":1,"auth_token":"SECRETJWTVALUE"}\r\n') + "\n"
        + _ws_line("ws-recv", "PING nonce1\r\n") + "\n"
        + _ws_line("ws-sent", "PONG sig9\r\n") + "\n",
        encoding="utf-8")
    rep = asa_ws.auth_check(str(cap), {"accessToken2": "SECRETJWTVALUE"})
    assert rep["connect_found"] is True
    assert rep["matches"] == [{"connect_key": "auth_token", "session_key": "accessToken2"}]
    assert rep["server_challenge_nonce"] is True
    assert rep["pong_carried_signature"] is True
    assert "SECRETJWTVALUE" not in json.dumps(rep)  # values never leak


def test_auth_check_prefix_match_when_truncated(tmp_path):
    cap = tmp_path / "asa-network.ndjson"
    # capture cut the value mid-string (no closing quote / brace)
    cap.write_text(
        _ws_line("ws-sent", 'CONNECT {"protocol":1,"jwt":"VERYLONGTOKENPREFIX') + "\n",
        encoding="utf-8")
    rep = asa_ws.auth_check(str(cap), {"accessToken2": "VERYLONGTOKENPREFIX_AND_REST"})
    assert rep["connect_truncated"] is True
    assert rep["matches_by_prefix"] == [{"connect_key": "jwt", "session_key": "accessToken2"}]


def test_auth_check_no_match_and_missing_connect(tmp_path):
    cap = tmp_path / "asa-network.ndjson"
    cap.write_text(
        _ws_line("ws-sent", 'CONNECT {"protocol":1,"token":"AAA"}\r\n') + "\n"
        + _ws_line("ws-sent", "PONG\r\n") + "\n"  # bare keepalive — not a signature
        + _ws_line("ws-recv", "PING\r\n") + "\n",
        encoding="utf-8")
    rep = asa_ws.auth_check(str(cap), {"accessToken2": "BBB"})
    assert rep["matches"] == [] and rep["matches_by_prefix"] == []
    assert rep["server_challenge_nonce"] is False
    assert rep["pong_carried_signature"] is False

    empty = tmp_path / "empty.ndjson"
    empty.write_text(_ws_line("ws-recv", "INFO {}\r\n") + "\n", encoding="utf-8")
    rep2 = asa_ws.auth_check(str(empty), {})
    assert rep2["connect_found"] is False and rep2["note"]


# ── silence ≠ acceptance (live false positive: jwt-accessToken) ───
class _ClosedWs(_FakeWs):
    """INFO first, then the server drops the connection — no -ERR text
    (exactly what npush101 did live: WS close status 1008)."""

    def recv(self):
        if self._frames:
            return self._frames.pop(0)
        raise ConnectionError("close status: 1008")


def test_probe_auth_rejects_silently_closed_connection():
    """Regression: a CONNECT the server refuses with a bare 1008 close must
    NEVER count as accepted."""
    with pytest.raises(asa_ws.AsaWsError, match="No auth variant accepted") as ei:
        asa_ws.probe_auth("IRO1NOVN0001", {"accessToken2": "T2"}, seconds=0.05,
                          urls=["wss://fake/"],
                          ws_factory=lambda url: _ClosedWs([b"INFO {}\r\n"]))
    msg = str(ei.value)
    assert "CLOSED" in msg and "close status: 1008" in msg
    assert "ok (" not in msg  # nothing was accepted


def test_nats_parse_emits_pongs_for_liveness():
    msgs, rest = asa_ws.nats_parse(b"PONG\r\n+OK\r\nINFO {}\r\n")
    assert [m[0] for m in msgs] == ["PONG"] and rest == b""


def test_auth_check_finds_http_source_of_connect_token(tmp_path):
    """Where did the real app get its push token? — the scan reports the
    endpoint identity only, never the value."""
    cap = tmp_path / "asa-network.ndjson"
    cap.write_text(
        _ws_line("ws-sent", 'CONNECT {"protocol":1,"auth_token":"SECRETTOKEN123"}\r\n') + "\n"
        + json.dumps({"type": "response", "method": "POST",
                      "url": "https://tseonlineapi.agah.com/api/v1/users/authenticate?x=1",
                      "body": '{"pushToken":"SECRETTOKEN123"}'}) + "\n",
        encoding="utf-8")
    rep = asa_ws.auth_check(str(cap), {})
    assert rep["token_source_in_http"] == [{
        "connect_key": "auth_token", "where": "response", "method": "POST",
        "url": "https://tseonlineapi.agah.com/api/v1/users/authenticate"}]
    assert "SECRETTOKEN123" not in json.dumps(rep)


# ── auth-check CLI UX: no placeholders, one-command live capture ──
def test_auth_check_cli_missing_file_is_friendly(capsys):
    """The user once pasted 'artifacts\\asa-network-<ts>.ndjson' literally —
    that must fail with guidance, not a traceback."""
    rc = asa_ws.main(["auth-check", "--capture", "artifacts/asa-network-<ts>.ndjson"])
    out = capsys.readouterr().out
    assert rc == 2
    assert "not found" in out and "placeholder" in out.lower()
    assert "python agah/asa_ws.py auth-check" in out


class _LivePage:
    def __init__(self):
        self.handlers = []
        self.navigations = []

    def on(self, event, cb):
        self.handlers.append((event, cb))

    def goto(self, url, **_k):
        self.navigations.append(url)

    def wait_for_timeout(self, _ms):
        pass

    def evaluate(self, _js, arg=None):
        return [{"area": "localStorage", "key": "natSeed", "value": "TOPSECRET"}]


class _LiveCtx:
    def __init__(self, page):
        self.pages = [page]

    def close(self):
        pass


class _LivePW:
    def __init__(self, context):
        self.chromium = self
        self._ctx = context

    def launch_persistent_context(self, **_k):
        return self._ctx


class _LivePWCM:
    def __init__(self, context):
        self._pw = _LivePW(context)

    def __enter__(self):
        return self._pw

    def __exit__(self, *_a):
        return False


def test_capture_live_writes_ndjson(tmp_path, monkeypatch):
    monkeypatch.setattr("playwright.sync_api.sync_playwright",
                        lambda: _LivePWCM(_LiveCtx(_LivePage())))
    path = asa_ws.capture_live(seconds=0.01, out_dir=str(tmp_path))
    with open(path, encoding="utf-8") as f:
        content = f.read()
    # storage inventory recorded — key names only, values hashed away
    assert '"type": "storage"' in content and "natSeed" in content
    assert "TOPSECRET" not in content
    rep = asa_ws.auth_check(path, {})
    assert rep["connect_found"] is False and rep["note"]
    assert rep["storage"] == [{"area": "localStorage", "key": "natSeed",
                               "sha256_8": rep["storage"][0]["sha256_8"], "len": 9,
                               "contains": [], "json_keys": []}]


# ── self-diagnosis: what did the recording actually see? ──────────
def test_auth_check_decodes_bytes_payloads_and_counts_ws_events(tmp_path):
    """Binary WS frames are stored as Python bytes-literals — CONNECT must
    still be found, and ws_events must describe everything that was seen."""
    connect_bytes_literal = repr(b'CONNECT {"protocol":1,"auth_token":"BYTESSECRET"}\r\n')
    lines = [
        _ws_line("ws-open", ""),
        _ws_line("ws-sent", connect_bytes_literal),
        _ws_line("ws-sent", repr(b"PING\r\n")),
        _ws_line("ws-recv", repr(b"\x00\x00.3,IRO1NOVN0001,1;24")),
    ]
    cap = tmp_path / "asa-network.ndjson"
    cap.write_text("\n".join(lines) + "\n", encoding="utf-8")
    rep = asa_ws.auth_check(str(cap), {"accessToken2": "BYTESSECRET"})
    assert rep["ws_events"]["open"] == 1
    assert rep["ws_events"]["sent_kinds"] == {"CONNECT": 1, "PING": 1}
    assert rep["ws_events"]["recv_kinds"] == {"other": 1}
    assert rep["matches"] == [{"connect_key": "auth_token", "session_key": "accessToken2"}]
    assert "BYTESSECRET" not in json.dumps(rep)


def test_auth_check_note_explains_no_ws_at_all(tmp_path):
    cap = tmp_path / "asa-network.ndjson"
    cap.write_text(_ws_line("request", "") + "\n", encoding="utf-8")
    rep = asa_ws.auth_check(str(cap), {})
    assert rep["ws_events"]["open"] == 0
    assert "push client did not start" in rep["note"]
    assert "market hours" in rep["note"]


def test_auth_check_matches_storage_and_reports_band_fields(tmp_path):
    """The push key material in storage must be located by hash, and REST
    responses carrying price-band-ish field NAMES must be listed."""
    import hashlib

    secret = "SECRETJWTVALUE"
    digest = hashlib.sha256(secret.encode()).hexdigest()
    cap = tmp_path / "asa-network.ndjson"
    cap.write_text(
        _ws_line("ws-sent", f'CONNECT {{"protocol":1,"auth_token":"{secret}"}}\r\n') + "\n"
        + json.dumps({"type": "storage", "area": "localStorage",
                      "key": "natUserJwt", "sha256": digest, "len": len(secret)}) + "\n"
        + json.dumps({"type": "response", "method": "GET",
                      "url": "https://tseonlineapi.agah.com/api/v1/watch?x=1",
                      "body": '{"rows":[{"maxAllowedPrice":13000,"minAllowedPrice":12000}]}'
                      }) + "\n",
        encoding="utf-8")
    rep = asa_ws.auth_check(str(cap), {})
    assert rep["matches_storage"] == [
        {"connect_key": "auth_token", "area": "localStorage", "key": "natUserJwt"}]
    assert rep["http_band_field_hints"] == [{
        "method": "GET",
        "url": "https://tseonlineapi.agah.com/api/v1/watch",
        "fields": ["maxAllowedPrice", "minAllowedPrice"]}]
    assert secret not in json.dumps(rep)


def test_auth_check_detects_nonce_in_info_frame(tmp_path):
    """nkey auth signs the nonce that ships in the server's INFO frame."""
    cap = tmp_path / "asa-network.ndjson"
    cap.write_text(
        _ws_line("ws-recv", 'INFO {"server_id":"X","nonce":"abc123"}\r\n') + "\n",
        encoding="utf-8")
    rep = asa_ws.auth_check(str(cap), {})
    assert rep["server_challenge_nonce"] is True


# ── containment + structure of storage values (names only) ───────
class _StoragePage:
    def __init__(self, entries):
        self._entries = entries

    def evaluate(self, _js, arg=None):
        return self._entries


def test_storage_records_containment_and_json_keys():
    """A storage value that merely CONTAINS a CONNECT field must be flagged —
    and its JSON key names listed — without ever recording the value."""
    page = _StoragePage([{
        "area": "localStorage", "key": "__obfuscated__fv",
        "value": '{"natJwt":"NEEDLE123","nkey":"UABC"}'}])
    (rec,) = asa_ws._storage_records(page, {"jwt": "NEEDLE123", "sig": "OTHER"})
    assert rec["contains"] == ["jwt"]
    assert rec["json_keys"] == ["natJwt", "nkey"]
    assert "NEEDLE123" not in json.dumps(rec) and "UABC" not in json.dumps(rec)


def test_auth_check_reads_body_hints_records(tmp_path):
    """Full-body scan records (band + push-key field names) must surface."""
    cap = tmp_path / "asa-network.ndjson"
    cap.write_text(
        json.dumps({"type": "body-hints", "method": "GET",
                    "url": "https://tseonlineapi.agah.com/api/v1/instrument",
                    "band_fields": ["psGelStaMax", "psGelStaMin"],
                    "token_fields": ["pushJwt", "nkey"]}) + "\n",
        encoding="utf-8")
    rep = asa_ws.auth_check(str(cap), {})
    assert rep["http_band_field_hints"] == [{
        "method": "GET",
        "url": "https://tseonlineapi.agah.com/api/v1/instrument",
        "fields": ["psGelStaMax", "psGelStaMin"]}]
    assert rep["token_field_name_hints"] == [{
        "method": "GET",
        "url": "https://tseonlineapi.agah.com/api/v1/instrument",
        "fields": ["pushJwt", "nkey"]}]


def test_extract_body_hints_finds_tse_style_names():
    import asa_capture

    hints = asa_capture._extract_body_hints(
        '{"rows":[{"psGelStaMax":13000,"psGelStaMin":12000,"lastPrice":12500,'
        '"natPushJwt":"ey...","nkey":"UABC","maxQuantity":5}]}')
    assert hints["band_fields"] == ["psGelStaMax", "psGelStaMin"]
    assert hints["token_fields"] == ["natPushJwt", "nkey"]
    # lastPrice (no min/max) and maxQuantity (no price/gel) are NOT band fields
    assert "lastPrice" not in hints["band_fields"]
    assert "maxQuantity" not in hints["band_fields"]


# ── pusher/nats credentials + signed CONNECT (nkey auth) ──────────
def test_info_nonce_extraction():
    assert asa_ws._info_nonce('INFO {"server_id":"X","nonce":"abc"}\r\n') == "abc"
    assert asa_ws._info_nonce("INFO {}\r\n") == ""


def test_extract_pusher_creds_shapes():
    import base64

    from nacl.signing import SigningKey

    seed_bytes = bytes(range(32))
    seed32 = base64.b64encode(seed_bytes).decode()
    jwt = "eyJhbGciOiJFZDI1NTE5In0.eyJzdWIiOiJ4In0.c2ln"

    # 1) separate fields: base64 seed + jwt-shaped token + U-nkey
    creds = asa_ws.extract_pusher_creds(
        {"privateKey": seed32, "token": jwt, "userNkey": "U" + "A" * 54,
         "urls": ["wss://npush101.agah.ir/"]})
    assert creds["jwt"] == jwt
    assert creds["nkey"] == "U" + "A" * 54
    assert creds["seed"] == seed_bytes
    assert creds["urls"] == ["wss://npush101.agah.ir/"]  # official cluster list
    kinds = {s["path"]: s["kind"] for s in creds["shape"]}
    assert kinds["privateKey"] == "seed-bytes(1 cand)" and kinds["token"] == "jwt"

    # 2) .creds-style blob carrying both blocks
    blob = ("-----BEGIN NATS USER JWT-----\n" + jwt
            + "\n------END NATS USER JWT------\n\n"
            "------BEGIN USER SEED------\n" + "S" + "B" * 57
            + "\n------END USER SEED------\n")
    creds2 = asa_ws.extract_pusher_creds({"privateKey": blob})
    assert creds2["jwt"] == jwt and creds2["seed"] is not None
    kinds2 = {s["path"]: s["kind"] for s in creds2["shape"]}
    assert kinds2["privateKey"] == "creds-blob"

    # 3) a seed that VALIDATES against the nkey → seed_unverified False
    pub = SigningKey(seed_bytes).verify_key.encode()
    nkey = base64.b32encode(bytes([0xA0, 0x00]) + pub + b"\x00\x00").decode().rstrip("=")
    creds3 = asa_ws.extract_pusher_creds({"privateKey": seed32, "nkey": nkey, "token": jwt})
    assert creds3["seed_unverified"] is False


def test_collect_signed_signs_info_nonce():
    """The signed CONNECT must carry a signature the server can verify."""
    import base64

    from nacl.signing import SigningKey

    seed = bytes(range(32))
    sk = SigningKey(seed)
    nonce = "NONCE-ABC-123"
    holder = {}

    class _SignedWs(_FakeWs):
        def __init__(self):
            super().__init__([
                f'INFO {{"server_id":"X","nonce":"{nonce}"}}\r\n'.encode(),
                b"MSG mdpThreshold.IRO1NOVN0001 12 2\r\nhi\r\n",
            ])

    def factory(url):
        holder["ws"] = _SignedWs()
        return holder["ws"]

    out = asa_ws.collect_signed(
        "IRO1NOVN0001",
        {"jwt": "eyJhbGci.eyJzdWIiOiJ4In0.c2ln", "nkey": "UFAKE",
         "seed": seed, "seed_unverified": True},
        seconds=0.05, urls=["wss://fake/"], ws_factory=factory)
    connect_line = holder["ws"].sent[0]
    fields = json.loads(connect_line[connect_line.find("{"):].strip())
    assert fields["jwt"] == "eyJhbGci.eyJzdWIiOiJ4In0.c2ln" and fields["nkey"] == "UFAKE"
    assert fields["headers"] is True  # NATS: no_responders requires headers support
    sig = fields["sig"]
    sig_bytes = base64.urlsafe_b64decode(sig + "=" * (-len(sig) % 4))
    sk.verify_key.verify(nonce.encode("utf-8"), sig_bytes)  # raises if bad
    assert out["auth"] == {"jwt": True, "nkey": True, "seed_unverified": True}
    assert any(f["kind"] == "MSG" for f in out["frames"])


def test_collect_signed_requires_seed_and_jwt():
    with pytest.raises(asa_ws.AsaWsError, match="no usable jwt/privateKey"):
        asa_ws.collect_signed("IRO1NOVN0001", {"seed": None, "jwt": "x"})
    with pytest.raises(asa_ws.AsaWsError, match="no usable jwt/privateKey"):
        asa_ws.collect_signed("IRO1NOVN0001", {"seed": b"1" * 32, "jwt": None})


# ── price band parse (strict — refuse ambiguity) ──────────────────────
def test_parse_threshold_unique_pair_after_isin():
    parsed = asa_ws.parse_threshold("1,IRO1NOVN0001,12000;13000;5669536;4750", "IRO1NOVN0001")
    assert parsed == {"low": 12000, "high": 13000, "how": "isin-adjacent-pair"}
    parsed = asa_ws.parse_threshold('{"psGelStaMin": 12000, "psGelStaMax": 13200}', "IRO1X")
    assert parsed == {"low": 12000, "high": 13200, "how": "json-names"}


def test_parse_threshold_refuses_ambiguous_or_missing():
    assert asa_ws.parse_threshold("1,IRO1X,12000,13000,24000,26000", "IRO1X") is None  # 2 pairs
    assert asa_ws.parse_threshold("1,IRO1X,13000,12000", "IRO1X") is None  # inverted
    assert asa_ws.parse_threshold("garbage without isin", "IRO1X") is None
    assert asa_ws.parse_threshold("{broken json", "IRO1X") is None
    assert asa_ws.parse_threshold("1,IRO1X,12000,13000,5669536", "IRO1X") is not None


def test_fetch_band_returns_parsed_band():
    holder = {}

    class _BandWs(_FakeWs):
        def __init__(self):
            super().__init__([
                b'INFO {"server_id":"X","nonce":"n"}\r\n',
                _msg("mdpThreshold.IRO1NOVN0001", b"1,IRO1NOVN0001,12000;13000"),
            ])

    def factory(url):
        holder["ws"] = _BandWs()
        return holder["ws"]

    band = asa_ws.fetch_band("IRO1NOVN0001", {"jwt": "eyJh.b.c", "seed": bytes(range(32))},
                             seconds=0.05, urls=["wss://fake/"], ws_factory=factory)
    assert (band["low"], band["high"]) == (12000, 13000)
    assert "12000" in band["raw"] and "13000" in band["raw"]


def test_fetch_band_refuses_without_frame():
    with pytest.raises(asa_ws.AsaWsError, match="No mdpThreshold"):
        asa_ws.fetch_band("IRO1NOVN0001", {"jwt": "eyJh.b.c", "seed": bytes(range(32))},
                          seconds=0.05, urls=["wss://fake/"],
                          ws_factory=lambda url: _FakeWs([b'INFO {"server_id":"X","nonce":"n"}\r\n']))
