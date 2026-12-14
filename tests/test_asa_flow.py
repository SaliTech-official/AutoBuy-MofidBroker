"""Offline tests for the Agah buy flow (agah/asa_flow.py) and error map."""

import json

import pytest

import asa_api
import asa_errors
import asa_flow
from asa_api import AsaApiError, AsaApiClient, MockTransport


def envelope(data):
    return json.dumps(
        {"isSuccess": True, "message": "عملیات با موفقیت انجام شد", "errorCode": -1,
         "data": data, "problemDetail": None}, ensure_ascii=False)


def orders_body(rows):
    return envelope({"data": rows, "totalCount": len(rows)})


def make_client(routes, calls=None):
    return AsaApiClient("test-token", "TESTdXNlcg==", MockTransport(routes, calls))


# ── prepare_order ─────────────────────────────────────────────────
def test_prepare_order_validates_explicit_isin():
    got = asa_flow.prepare_order(symbol=None, isin="IRO1KSHJ0001", price=13330, quantity=1300)
    assert got == {"isin": "IRO1KSHJ0001", "price": 13330, "quantity": 1300}


def test_prepare_order_rejects_bad_values():
    with pytest.raises(asa_flow.AsaFlowError, match="ISIN"):
        asa_flow.prepare_order(symbol=None, isin="xxx", price=1, quantity=1)
    with pytest.raises(asa_flow.AsaFlowError, match="minimum"):
        asa_flow.prepare_order(symbol=None, isin="IRO1KSHJ0001", price=100, quantity=100)
    with pytest.raises(asa_flow.AsaFlowError, match="ISIN یا SYMBOL"):
        asa_flow.prepare_order(symbol=None, isin=None, price=13330, quantity=1300)


def test_prepare_order_resolves_symbol_via_portfolio():
    body = envelope({"data": [{"securityTitle": "فملی", "instrumentNscid": "IRO1MSMI0001"}]})
    c = make_client({("GET", "/api/v1/portfolio"): (200, body)})
    got = asa_flow.prepare_order(symbol="فملی", isin=None, price=28000, quantity=200, client=c)
    assert got["isin"] == "IRO1MSMI0001"


# ── execute_buy ───────────────────────────────────────────────────
_NEW_ROW = {"id": 42, "nscId": "IRO1KSHJ0001", "initialQuantity": 1300,
            "initialPrice": 13330, "decisionStateTitle": "فعال",
            "decisionStatusTitle": "ثبت شده در بورس"}


def _stateful_routes(*, post_status=200, post_body=None, appear=True):
    """Orders list starts empty; after the submit the row appears (callable
    routes — MockTransport supports them)."""
    state = {"submitted": False}

    def orders():
        rows = [_NEW_ROW] if (appear and state["submitted"]) else []
        return orders_body(rows)

    def submit():
        # The order LANDS server-side even when the response is an error —
        # that is exactly the ambiguous case execute_buy must survive.
        state["submitted"] = True
        return post_body or envelope(None)

    routes = {
        ("GET", "/api/v1/order"): (200, orders),
        ("POST", "/api/v1/order"): (post_status, submit),
    }
    return routes, state


def test_execute_buy_happy_path_verifies_row():
    routes, _ = _stateful_routes()
    c = make_client(routes)
    rep = asa_flow.execute_buy(c, isin="IRO1KSHJ0001", price=13330, quantity=1300,
                               verify_attempts=2, verify_delay=0, sleep_fn=lambda s: None)
    assert rep["ok"] is True
    assert rep["state"] == "verified"
    assert rep["order_id"] == 42


def test_never_resubmits_on_ambiguous_failure():
    """A transport failure after the POST landed must NOT cause a second POST
    (duplicate buy = worst failure mode)."""
    routes, state = _stateful_routes(post_status=500)
    calls = []
    c = make_client(routes, calls)
    rep = asa_flow.execute_buy(c, isin="IRO1KSHJ0001", price=13330, quantity=1300,
                               verify_attempts=2, verify_delay=0, sleep_fn=lambda s: None)
    posts = [x for x in calls if x["method"] == "POST"]
    assert len(posts) == 1, "exactly one order POST must ever be sent"
    assert state["submitted"] is True
    assert rep["ok"] is True and rep["state"] == "submitted_ambiguous_confirmed"


def test_submit_failure_without_row_reports_clearly():
    routes, _ = _stateful_routes(post_status=500, appear=False)
    calls = []
    c = make_client(routes, calls)
    rep = asa_flow.execute_buy(c, isin="IRO1KSHJ0001", price=13330, quantity=1300,
                               verify_attempts=1, verify_delay=0, sleep_fn=lambda s: None)
    posts = [x for x in calls if x["method"] == "POST"]
    assert len(posts) == 1
    assert rep["ok"] is False and rep["state"] == "submit_failed"
    assert rep["error"]


def test_submitted_but_unverified_is_ambiguous_not_success():
    routes, _ = _stateful_routes(post_status=200, appear=False)
    c = make_client(routes)
    rep = asa_flow.execute_buy(c, isin="IRO1KSHJ0001", price=13330, quantity=1300,
                               verify_attempts=1, verify_delay=0, sleep_fn=lambda s: None)
    assert rep["ok"] is False and rep["state"] == "submitted_unverified"
    assert "دوباره ارسال نکن" in rep["error"]


# ── error classification ──────────────────────────────────────────
def test_error_classification_hits_known_phrases():
    assert asa_errors.classify("قیمت خارج از بازه مجاز می‌باشد")["category"] == "price_band"
    assert asa_errors.classify("موجودی ناکافی است")["category"] == "insufficient"
    assert asa_errors.classify("فاصله سفارش کمتر از حد مجاز است")["category"] == "rate_limit"
    assert asa_errors.classify("یک پیام عجیب")["category"] == "unknown"


def test_friendly_error_is_one_actionable_line():
    out = asa_errors.friendly("موجودی ناکافی")
    assert out.startswith("❌") and "👉" in out
