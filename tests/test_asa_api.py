"""Offline tests for the Agah/AsaTrader REST client (asa_api.py).

Everything here runs against MockTransport — no network, no real tokens.
Payload expectations are byte-faithful against the 2026-12-14 gated capture.
"""

import json
import re
import uuid
from datetime import datetime, timezone

import pytest

import asa_api
from asa_api import (
    AsaApiAuthError,
    AsaApiError,
    AsaApiClient,
    MockTransport,
    _redact,
    load_session,
    save_session,
)

CREATED_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$")


def make_client(routes, calls=None, **kw):
    return AsaApiClient("test-token", "TESTdXNlcg==", MockTransport(routes, calls), **kw)


def envelope(data):
    return json.dumps(
        {"isSuccess": True, "message": "عملیات با موفقیت انجام شد", "errorCode": -1,
         "data": data, "problemDetail": None},
        ensure_ascii=False,
    )


# ── payload ───────────────────────────────────────────────────────
def test_build_buy_payload_matches_capture():
    p = AsaApiClient.build_buy_payload(
        isin="IRO3ITMC0001", quantity=1000, price=6250,
        now=datetime(2026, 12, 14, 7, 15, 42, 426000, tzinfo=timezone.utc),
    )
    assert p == {
        "categoryId": p["categoryId"],  # fresh uuid — checked separately
        "bankAccountId": 0,
        "disclosedQuantity": None,
        "nscId": "IRO3ITMC0001",
        "orderSide": 1,
        "price": 6250,
        "quantity": 1000,
        "validityType": 1,
        "minimumQuantity": None,
        "validityDate": None,
        "creationDate": "2026-12-14T07:15:42.426Z",
    }
    # exact key set — the captured body has no extra fields
    assert set(p) == {
        "categoryId", "bankAccountId", "disclosedQuantity", "nscId", "orderSide",
        "price", "quantity", "validityType", "minimumQuantity", "validityDate",
        "creationDate",
    }
    uuid.UUID(p["categoryId"])  # valid uuid4 string


def test_category_id_is_fresh_per_order():
    a = AsaApiClient.build_buy_payload(isin="IRO1KSHJ0001", quantity=1300, price=13330)
    b = AsaApiClient.build_buy_payload(isin="IRO1KSHJ0001", quantity=1300, price=13330)
    assert a["categoryId"] != b["categoryId"]


def test_creation_date_format_is_utc_millis_z():
    assert CREATED_RE.match(AsaApiClient._creation_date())


# ── validation (Agah's own rules) ─────────────────────────────────
def test_validate_buy_rejects_bad_isin():
    with pytest.raises(AsaApiError, match="ISIN"):
        AsaApiClient.validate_buy(isin="خودرو", price=6250, quantity=1000)


def test_validate_buy_rejects_under_min_value():
    # 4999 x 1000 = 4,999,000 Rial < 5,000,000 (500,000 Toman + commission)
    with pytest.raises(AsaApiError, match="minimum"):
        AsaApiClient.validate_buy(isin="IRO1KSHJ0001", price=4999, quantity=1000)


def test_validate_buy_accepts_captured_minimum_shape():
    AsaApiClient.validate_buy(isin="IRO3ITMC0001", price=6250, quantity=1000)  # 6.25m Rial


def test_validate_buy_rejects_zero_and_split_sizes():
    with pytest.raises(AsaApiError):
        AsaApiClient.validate_buy(isin="IRO1KSHJ0001", price=6250, quantity=0)
    with pytest.raises(AsaApiError, match="200,000"):
        AsaApiClient.validate_buy(isin="IRO1KSHJ0001", price=6250, quantity=200_001)


# ── request plumbing ──────────────────────────────────────────────
def test_submit_buy_posts_captured_path_body_and_headers():
    calls = []
    c = make_client({("POST", "/api/v1/order"): (200, envelope({"id": 1}))}, calls)
    c.submit_buy(isin="IRO3ITMC0001", quantity=1000, price=6250)
    (call,) = calls
    assert call["url"] == "https://tseonlineapi.agah.com/api/v1/order"
    assert call["headers"]["authorization"] == "Bearer test-token"
    assert call["headers"]["useridentifier"] == "TESTdXNlcg=="
    assert call["headers"]["content-type"] == "application/json"
    body = call["json_body"]
    assert body["nscId"] == "IRO3ITMC0001"
    assert body["orderSide"] == 1 and body["validityType"] == 1
    assert CREATED_RE.match(body["creationDate"])


def test_submit_throttle_respects_450ms_send_to_send():
    slept = []
    clock = {"t": 0.0}

    def mono():
        return clock["t"]

    def sleep(s):
        slept.append(s)
        clock["t"] += s

    c = make_client({("POST", "/api/v1/order"): (200, envelope(None))},
                    monotonic_fn=mono, sleep_fn=sleep)
    c.submit_buy(isin="IRO1KSHJ0001", quantity=1300, price=13330)
    clock["t"] += 0.10  # second submit only 100 ms later
    c.submit_buy(isin="IRO1KSHJ0001", quantity=1300, price=13330)
    assert slept and abs(slept[0] - 0.35) < 1e-6  # 450 - 100


def test_broker_error_envelope_raises_with_message():
    body = json.dumps({"isSuccess": False, "message": "خارج از بازه قیمتی",
                       "errorCode": 7003, "data": None, "problemDetail": None})
    c = make_client({("POST", "/api/v1/order"): (200, body)})
    with pytest.raises(AsaApiError, match="خارج از بازه"):
        c.submit_buy(isin="IRO1KSHJ0001", quantity=1300, price=13330)


def test_401_raises_auth_error():
    c = make_client({("GET", "/api/v1/order"): (401, "")})
    with pytest.raises(AsaApiAuthError):
        c.list_orders()


def test_list_orders_parses_captured_shape():
    captured = {"data": [{"id": 1047887047, "instrumentName": "ختوسعه", "orderSide": 1,
                          "initialQuantity": 1000, "initialPrice": 6250,
                          "decisionStateTitle": "فعال",
                          "decisionStatusTitle": "ثبت شده در بورس",
                          "nscId": "IRO3ITMC0001"}],
                "totalCount": 1}
    c = make_client({("GET", "/api/v1/order"): (200, envelope(captured))})
    rows = c.list_orders()
    assert rows[0]["nscId"] == "IRO3ITMC0001"
    assert rows[0]["id"] == 1047887047


def test_matching_order_and_baseline_growth():
    row = {"id": 7, "nscId": "IRO1KSHJ0001", "initialQuantity": 1300, "initialPrice": 13330}
    c = make_client({("GET", "/api/v1/order"): (200, envelope({"data": [row], "totalCount": 1}))})
    assert c.matching_order(isin="IRO1KSHJ0001", quantity=1300, price=13330)["id"] == 7
    assert c.matching_order(isin="IRO1KSHJ0001", quantity=999, price=13330) is None
    assert c.order_appeared(isin="IRO1KSHJ0001", quantity=1300, price=13330) is True
    # with a baseline of the same length the count did not grow → False
    assert c.order_appeared(isin="IRO1KSHJ0001", quantity=1300, price=13330, baseline=[row]) is False


def test_cancel_order_body_is_creation_date_only():
    calls = []
    c = make_client({("POST", "/api/v1/order/1047887047/cancel"): (200, envelope(None))}, calls)
    c.cancel_order(1047887047)
    (call,) = calls
    assert call["url"].endswith("/api/v1/order/1047887047/cancel")
    assert set(call["json_body"]) == {"creationDate"}
    assert CREATED_RE.match(call["json_body"]["creationDate"])


# ── session cache ─────────────────────────────────────────────────
def test_session_roundtrip(tmp_path):
    path = str(tmp_path / "asa-token.json")
    sess = {"accessToken": "tok", "refreshToken": "ref", "userIdentifier": "uid"}
    save_session(sess, path)
    assert load_session(path) == sess
    assert load_session(str(tmp_path / "missing.json")) is None


class _FakePage:
    """Instant-dispatch fake: canned events fire at `on()` registration."""

    def __init__(self, resp=None, req=None):
        self._resp, self._req = resp, req

    def on(self, event, cb):
        if event == "response" and self._resp is not None:
            cb(self._resp)
        elif event == "request" and self._req is not None:
            cb(self._req)

    def wait_for_timeout(self, _ms):
        pass


class _PumpPage:
    """Realistic fake: events dispatch ONLY during Playwright calls
    (wait_for_timeout/goto/wait_for_url) — exactly like the sync Playwright
    API, where a plain time.sleep() starves the dispatcher and listeners
    never fire. This is the regression fake for the asa-token.json bug."""

    def __init__(self, resp=None, req=None):
        self._resp, self._req = resp, req
        self._handlers = []

    def on(self, event, cb):
        self._handlers.append((event, cb))  # queued, not fired

    def _pump(self):
        handlers, self._handlers = self._handlers, []
        for event, cb in handlers:
            if event == "response" and self._resp is not None:
                cb(self._resp)
            elif event == "request" and self._req is not None:
                cb(self._req)

    def wait_for_timeout(self, _ms):
        self._pump()

    def wait_for_url(self, *_a, **_k):
        self._pump()

    def goto(self, *_a, **_k):
        self._pump()


class _FakeResp:
    url = "https://tseonlineapi.agah.com/api/v1/users/authenticate"

    def json(self):
        return {"isSuccess": True, "errorCode": -1,
                "data": {"accessToken": "AT", "refreshToken": "RT", "userIdentifier": "UID"}}


class _FakeReq:
    url = "https://tseonlineapi.agah.com/api/v1/order"
    headers = {"authorization": "Bearer FALLBACK", "useridentifier": "FB-UID"}


def test_extract_session_from_authenticate_response():
    s = asa_api.extract_asa_session(_FakePage(resp=_FakeResp()), timeout=1.0)
    assert s == {"accessToken": "AT", "refreshToken": "RT", "userIdentifier": "UID"}


def test_extract_session_falls_back_to_request_headers():
    s = asa_api.extract_asa_session(_FakePage(req=_FakeReq()), timeout=1.0)
    assert s["accessToken"] == "FALLBACK"
    assert s["userIdentifier"] == "FB-UID"


def test_session_events_dispatch_only_when_pumped():
    """Regression: the wait loop MUST pump Playwright calls (wait_for_timeout)
    — a plain time.sleep() never dispatches queued listeners, so login ended
    with 'No AsaTrader token captured' and no asa-token.json was written."""
    s = asa_api.extract_asa_session(_PumpPage(resp=_FakeResp()), timeout=2.0)
    assert s == {"accessToken": "AT", "refreshToken": "RT", "userIdentifier": "UID"}


def test_watch_before_wait_catches_early_events():
    """watch_session registers listeners immediately — events that fire
    before wait_session starts must not be lost."""
    page = _PumpPage(req=_FakeReq())
    found = asa_api.watch_session(page)
    page._pump()  # request happens "while the UI is being waited on"
    s = asa_api.wait_session(found, page, timeout=1.0)
    assert s["accessToken"] == "FALLBACK" and s["userIdentifier"] == "FB-UID"


def test_extract_session_times_out_without_signals():
    with pytest.raises(AsaApiError, match="No AsaTrader token"):
        asa_api.extract_asa_session(_FakePage(), timeout=0.3)


# ── redaction ─────────────────────────────────────────────────────
def test_redact_masks_tokens_and_passwords():
    out = _redact({"accessToken": "SECRET", "userIdentifier": "uid",
                   "nested": {"password": "p", "captcha": "c"}, "rows": [{"refreshToken": "r"}]})
    assert out["accessToken"] == "[redacted]"
    assert out["nested"]["password"] == "[redacted]"
    assert out["rows"][0]["refreshToken"] == "[redacted]"
    assert out["userIdentifier"] == "uid"


# ── portfolio schema (captured 2026-12-15) ────────────────────────
_PORTFOLIO_ROWS = [
    {"id": "aafee736", "securityId": 35, "securityTitle": "فملی",
     "securityIsin": "IRO1MSMI0000", "instrumentNscid": "IRO1MSMI0001",
     "numberOfShares": 10380, "calculatedTodayPrice": 28210.0,
     "instrumentStateCode": "A", "isSecurityActive": True},
    {"id": "38d5f1c3", "securityId": 904, "securityTitle": "ونوین",
     "securityIsin": "IRO1NOVN0005", "instrumentNscid": "IRO1NOVN0001",
     "numberOfShares": 120000, "calculatedTodayPrice": 4830.0,
     "instrumentStateCode": "A", "isSecurityActive": True},
]


def _portfolio_client():
    # The captured payload nests rows under data.data (like the orders list).
    body = json.dumps({"isSuccess": True, "errorCode": -1,
                       "data": {"data": _PORTFOLIO_ROWS}}, ensure_ascii=False)
    return make_client({("GET", "/api/v1/portfolio"): (200, body)})


def test_portfolio_symbols_maps_titles_to_instrument_nscid():
    syms = _portfolio_client().portfolio_symbols()
    # nscId sent with orders = instrumentNscid, NOT securityIsin
    assert syms == {"فملی": "IRO1MSMI0001", "ونوین": "IRO1NOVN0001"}


def test_resolve_nscid_hit_and_miss():
    c = _portfolio_client()
    assert c.resolve_nscid("فملی") == "IRO1MSMI0001"
    with pytest.raises(AsaApiError, match="not in the portfolio holdings"):
        c.resolve_nscid("خودرو")


def test_portfolio_symbols_handles_bare_list_response():
    body = json.dumps(_PORTFOLIO_ROWS, ensure_ascii=False)
    c = make_client({("GET", "/api/v1/portfolio"): (200, body)})
    assert c.portfolio_symbols()["ونوین"] == "IRO1NOVN0001"


def test_session_captures_accessToken2_push_token():
    """accessToken2 (the NATS push JWT) must land in the session cache —
    without it the price-band (mdpThreshold) reads cannot authenticate."""

    class _Resp:
        url = "https://tseonlineapi.agah.com/api/v1/users/authenticate"

        def json(self):
            return {"isSuccess": True, "errorCode": -1,
                    "data": {"accessToken": "AT", "accessToken2": "NATS-JWT",
                             "refreshToken": "RT", "userIdentifier": "UID"}}

    s = asa_api.extract_asa_session(_FakePage(resp=_Resp()), timeout=1.0)
    assert s["accessToken2"] == "NATS-JWT"
    # absent accessToken2 must NOT create a bogus key
    s2 = asa_api.extract_asa_session(_FakePage(resp=_FakeResp()), timeout=1.0)
    assert "accessToken2" not in s2


def test_band_rest_probe_prints_status_and_body(monkeypatch, capsys):
    """The old-platform watch endpoint probe: cookie-auth GET, read-only,
    dumps status + raw body so the schema can be pinned."""

    class _Req:
        def get(self, url, timeout=None):
            class _Resp:
                status = 200

                def text(self):
                    return '{"minPrice": 12000, "maxPrice": 13000}'

            return _Resp()

    class _Ctx:
        request = _Req()

        def close(self):
            pass

    class _PW:
        def __init__(self):
            self.chromium = self

        def launch_persistent_context(self, *a, **k):
            return _Ctx()

    class _CM:
        def __enter__(self):
            return _PW()

        def __exit__(self, *a):
            return False

    monkeypatch.setattr("playwright.sync_api.sync_playwright", lambda: _CM())
    rc = asa_api.main(["band-rest", "--isin", "IRO1NOVN0001"])
    out = capsys.readouterr().out
    assert rc == 0
    assert "status: 200" in out and "maxPrice" in out
    assert "GetInstrumentInfo?isin=IRO1NOVN0001" in out


def test_push_nats_reads_pusher_endpoint():
    """GET /api/v1/pusher/nats — the push credentials endpoint (READ-ONLY)."""
    body = json.dumps({"isSuccess": True, "errorCode": -1,
                       "data": {"privateKey": "SECRET-SEED", "token": "eyJh.b.c"}})
    c = make_client({("GET", "/api/v1/pusher/nats"): (200, body)})
    data = c.push_nats()
    assert data == {"privateKey": "SECRET-SEED", "token": "eyJh.b.c"}
