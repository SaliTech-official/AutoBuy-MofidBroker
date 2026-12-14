"""Offline tests for the Agah broker orchestration layer (broker_asa.py)."""

from datetime import datetime, time as dt_time

import pytest

import asa_api
import broker_asa
from broker_asa import (
    MARKET_LATEST,
    NO_NOTIFICATION,
    is_order_accepted,
    wait_until_broker_time,
)


# ── acceptance classification (failure-first) ─────────────────────
def test_rejection_messages_never_count_as_success():
    # «ناموفق» (unsuccessful) contains «موفق» — success-first is a bug.
    assert is_order_accepted("درخواست ناموفق بود") is False
    assert is_order_accepted("سفارش رد شد") is False
    assert is_order_accepted("خارج از بازه قیمتی") is False
    assert is_order_accepted("کمبود موجودی") is False


def test_acceptance_messages():
    assert is_order_accepted("سفارش با موفقیت ثبت شده در بورس شد") is True
    assert is_order_accepted("فعال") is True
    assert is_order_accepted("Order accepted") is True


def test_empty_and_unclassified_are_not_success():
    assert is_order_accepted("") is False
    assert is_order_accepted(NO_NOTIFICATION) is False
    assert is_order_accepted("یک پیام ناشناخته") is False


# ── clock wait ────────────────────────────────────────────────────
class _Clock:
    def __init__(self, start: dt_time):
        self.now = start

    def tick(self, seconds: float):
        total = self.now.hour * 3600 + self.now.minute * 60 + self.now.second + seconds
        self.now = dt_time(int(total // 3600) % 24, int(total % 3600 // 60), int(total % 60))


def test_wait_reaches_target_and_returns():
    clock = _Clock(dt_time(8, 44, 50))
    slept = []

    def sleep(s):
        slept.append(s)
        clock.tick(1.0)

    got = wait_until_broker_time(
        dt_time(8, 44, 58), now_fn=lambda: clock.now, sleep_fn=sleep,
        now_datetime_fn=lambda: datetime(2026, 12, 14, 8, 44, 50),
    )
    assert got == dt_time(8, 44, 59) or got >= dt_time(8, 44, 58)
    assert slept


def test_wait_target_before_open_is_allowed():
    # 08:44:58 sits BEFORE MARKET_OPEN — the buy window. Must still return.
    clock = _Clock(dt_time(8, 44, 58))

    got = wait_until_broker_time(
        dt_time(8, 44, 58), now_fn=lambda: clock.now, sleep_fn=lambda s: None,
        now_datetime_fn=lambda: datetime(2026, 12, 14, 8, 44, 58),
    )
    assert got == dt_time(8, 44, 58)


def test_wait_stop_returns_none_quickly():
    calls = {"n": 0}

    def stop():
        calls["n"] += 1
        return calls["n"] >= 3

    got = wait_until_broker_time(
        dt_time(9, 0, 0), now_fn=lambda: dt_time(8, 0, 0), should_stop=stop,
        sleep_fn=lambda s: None,
        now_datetime_fn=lambda: datetime(2026, 12, 14, 8, 0, 0),
    )
    assert got is None


def test_wait_times_out_past_deadline():
    # now_datetime jumps past the 1h deadline immediately.
    got_deadline = {"first": True}

    def now_dt():
        if got_deadline["first"]:
            got_deadline["first"] = False
            return datetime(2026, 12, 14, 8, 0, 0)
        return datetime(2026, 12, 14, 10, 0, 0)

    with pytest.raises(TimeoutError, match="deadline"):
        wait_until_broker_time(
            dt_time(9, 0, 0), now_fn=lambda: dt_time(8, 0, 0),
            sleep_fn=lambda s: None, now_datetime_fn=now_dt,
        )


def test_wait_never_returns_after_market_close():
    # 13:00 is past MARKET_LATEST(12:30) — even a passed target must not
    # resolve; the loop runs on until the deadline (we cut it short here).
    clock = _Clock(dt_time(13, 0, 0))
    slept = {"n": 0}

    def sleep(s):
        slept["n"] += 1
        if slept["n"] > 3:
            raise RuntimeError("stop-the-test")  # would loop until deadline

    with pytest.raises(RuntimeError, match="stop-the-test"):
        wait_until_broker_time(
            dt_time(12, 0, 0), now_fn=lambda: clock.now, sleep_fn=sleep,
            now_datetime_fn=lambda: datetime(2026, 12, 14, 13, 0, 0),
        )


def test_market_latest_matches_tehran_session():
    assert MARKET_LATEST == dt_time(12, 30, 0)


def test_poll_interval_is_adaptive_near_target():
    # far → coarse, near → fine, last second → finest (submit speed)
    assert broker_asa._poll_interval(dt_time(8, 0, 0), dt_time(8, 44, 58)) == broker_asa.CLOCK_POLL_INTERVAL
    assert broker_asa._poll_interval(dt_time(8, 44, 55), dt_time(8, 44, 58)) == 0.05
    assert broker_asa._poll_interval(dt_time(8, 44, 57), dt_time(8, 44, 58)) == 0.01


# ── post-buy verification ─────────────────────────────────────────
def _client_with_rows(rows):
    import json

    body = json.dumps({"isSuccess": True, "errorCode": -1,
                       "data": {"data": rows, "totalCount": len(rows)}}, ensure_ascii=False)
    return asa_api.AsaApiClient("t", "u", asa_api.MockTransport({("GET", "/api/v1/order"): (200, body)}))


def test_verify_order_returns_matching_row():
    row = {"id": 1047887047, "nscId": "IRO3ITMC0001", "initialQuantity": 1000, "initialPrice": 6250,
           "decisionStateTitle": "فعال", "decisionStatusTitle": "ثبت شده در بورس"}
    got = broker_asa.verify_order(
        _client_with_rows([row]), isin="IRO3ITMC0001", quantity=1000, price=6250,
        attempts=1, sleep_fn=lambda s: None,
    )
    assert got is not None and got["id"] == 1047887047


def test_verify_order_returns_none_when_absent():
    got = broker_asa.verify_order(
        _client_with_rows([]), isin="IRO3ITMC0001", quantity=1000, price=6250,
        attempts=2, sleep_fn=lambda s: None,
    )
    assert got is None


def test_verify_order_requires_baseline_growth():
    row = {"id": 1, "nscId": "IRO3ITMC0001", "initialQuantity": 1000, "initialPrice": 6250}
    got = broker_asa.verify_order(
        _client_with_rows([row]), isin="IRO3ITMC0001", quantity=1000, price=6250,
        baseline=[row], attempts=1, sleep_fn=lambda s: None,
    )
    assert got is None


# ── login flow (fake page — events dispatch only on Playwright calls) ──
class _LoginFakePage:
    def __init__(self):
        self._handlers = []
        self.navigations = []

    def on(self, event, cb):
        self._handlers.append((event, cb))

    def _pump(self):
        handlers, self._handlers = self._handlers, []
        for event, cb in handlers:
            if event == "request":
                cb(_AuthedReq())

    def wait_for_url(self, *_a, **_k):
        self._pump()

    def goto(self, url, **_k):
        self.navigations.append(url)
        self._pump()

    def wait_for_timeout(self, _ms):
        self._pump()

    def locator(self, _sel):
        raise AssertionError("no credential fill expected when AGAH_USER is unset")


class _AuthedReq:
    url = "https://tseonlineapi.agah.com/api/v1/portfolio"
    headers = {"authorization": "Bearer TOK123", "useridentifier": "UID456"}


def test_login_saves_session_and_forces_authed_navigation(tmp_path, monkeypatch):
    monkeypatch.delenv("AGAH_USER", raising=False)
    monkeypatch.delenv("AGAH_PASS", raising=False)
    path = str(tmp_path / "asa-token.json")
    page = _LoginFakePage()
    session = broker_asa.login(page, session_path=path)
    assert session == {"accessToken": "TOK123", "refreshToken": None, "userIdentifier": "UID456"}
    assert asa_api.load_session(path) == session
    # the forced navigation gives an already-logged-in profile a chance to
    # expose its token headers
    assert any("/auth/" in u for u in page.navigations)
