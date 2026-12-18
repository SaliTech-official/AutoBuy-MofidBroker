"""
UI buy-burst safety tests (BUG-001 / BUG-005 / BUG-009) — no browser, no network.

Why this exists: `execute_buy` used to blind-re-click the buy button whenever
the toast was missed ("(no notification found)") — if that click HAD been
accepted, the re-click placed a duplicate order with real money. The API path
(2xx-but-unverified → STOP) already guarded this; the UI path must resolve the
ambiguity against the orders list before ever clicking again.

Covered:
- ambiguous click + order in the list → success, NO second click
- ambiguous click + no order → retry (the click truly failed)
- plain rejection toast → no orders-list lookup, straight retry
- success toast → unchanged behaviour (verify + return True)
- Ctrl+C (should_stop) during the click loop stops without further clicks
- _symbol_matches rejects ZWNJ compounds ("کالن" ≠ "کالن‌برق")
"""

import pytest

import order
from order import _symbol_matches


@pytest.fixture(autouse=True)
def no_sleep(monkeypatch):
    monkeypatch.setattr(order.time, "sleep", lambda s: None)


def _stub_clicks(monkeypatch, outcomes):
    """Replace buy_click_robust with scripted (success, message) outcomes."""
    it = iter(outcomes)
    clicks = []

    def fake_click(page, symbol=""):
        clicks.append(page)
        return next(it)

    monkeypatch.setattr(order, "buy_click_robust", fake_click)
    return clicks


# ── BUG-001: ambiguous outcome must be resolved before re-clicking ──
def test_ambiguous_click_with_order_in_list_never_reclicks(monkeypatch):
    """The dangerous case: the click WAS accepted but the toast was missed."""
    clicks = _stub_clicks(monkeypatch, [(False, "(no notification found)")])
    checked = []

    monkeypatch.setattr(
        order, "order_row_present",
        lambda page, symbol="", timeout_s=0: checked.append(symbol) or True,
    )

    assert order.execute_buy(page=object(), symbol="فولاد") is True
    assert len(clicks) == 1, "a second click after an accepted order = duplicate"
    assert checked == ["فولاد"]


def test_button_gone_after_send_checks_orders_before_retry(monkeypatch):
    """Live 2026-12-15: the order went out on click 1 ('سفارش ارسال شد'),
    the button vanished, and the bot blindly retried 13 more times."""
    clicks = _stub_clicks(monkeypatch, [(False, "Buy button not found")])
    checked = []
    monkeypatch.setattr(
        order, "order_row_present",
        lambda page, symbol="", timeout_s=0: checked.append(symbol) or True,
    )
    assert order.execute_buy(page=object(), symbol="زفجر") is True
    assert len(clicks) == 1, "blind re-clicks after the order went out = duplicates"
    assert checked == ["زفجر"]


def test_button_gone_without_order_retries(monkeypatch):
    """No order in the list → the click truly failed; retrying is correct."""
    clicks = _stub_clicks(
        monkeypatch, [(False, "Buy button not found")] * 2 + [(True, "ثبت شد")]
    )
    monkeypatch.setattr(order, "order_row_present", lambda page, symbol="", timeout_s=0: False)
    monkeypatch.setattr(order, "verify_order_in_list", lambda page: True)
    assert order.execute_buy(page=object(), symbol="حکشتی") is True
    assert len(clicks) == 3


def test_buy_click_robust_foreign_toast_becomes_ambiguity(monkeypatch):
    """A toast about ANOTHER symbol's order = our click's outcome unknown."""
    class _Btn:
        def click(self, timeout=0):
            pass

    monkeypatch.setattr(order, "find_buy_button", lambda page, timeout=2: _Btn())
    monkeypatch.setattr(
        order, "capture_broker_notification",
        lambda page, timeout=2: "سفارش خرید زفجر در هسته معاملات ثبت شد (1)",
    )
    ok, msg = order.buy_click_robust(object(), symbol="حکشتی")
    assert ok is False
    assert msg == order.NO_NOTIFICATION


def test_ambiguous_click_without_order_retries(monkeypatch):
    """No toast AND no order → the click really failed; retrying is correct."""
    clicks = _stub_clicks(
        monkeypatch,
        [(False, "(no notification found)"), (True, "سفارش با موفقیت ثبت شد")],
    )
    monkeypatch.setattr(order, "order_row_present", lambda page, symbol="", timeout_s=0: False)
    monkeypatch.setattr(order, "verify_order_in_list", lambda page: True)

    assert order.execute_buy(page=object(), symbol="فولاد") is True
    assert len(clicks) == 2


def test_rejection_toast_skips_the_orders_lookup(monkeypatch):
    """A visible rejection toast is NOT ambiguous — the burst must stay fast."""
    clicks = _stub_clicks(
        monkeypatch,
        [(False, "خطا در ثبت سفارش"), (True, "سفارش با موفقیت ثبت شد")],
    )
    lookups = []
    monkeypatch.setattr(
        order, "order_row_present",
        lambda page, symbol="", timeout_s=0: lookups.append(1) or False,
    )
    monkeypatch.setattr(order, "verify_order_in_list", lambda page: True)

    assert order.execute_buy(page=object(), symbol="فولاد") is True
    assert len(clicks) == 2
    assert lookups == [], "a plain rejection must not pay for an orders lookup"


def test_success_path_still_verifies_and_returns(monkeypatch):
    clicks = _stub_clicks(monkeypatch, [(True, "سفارش با موفقیت ثبت شد")])
    verified = []
    monkeypatch.setattr(order, "verify_order_in_list", lambda page: verified.append(1) or True)

    assert order.execute_buy(page=object(), symbol="فولاد") is True
    assert len(clicks) == 1
    assert verified == [1]


# ── BUG-005: Ctrl+C during the click loop ───────────────
def test_should_stop_halts_the_click_loop(monkeypatch):
    clicks = _stub_clicks(monkeypatch, [(False, "خطا")] * 10)

    assert order.execute_buy(page=object(), symbol="فولاد", should_stop=lambda: True) is False
    assert clicks == [], "no click may fire after Ctrl+C"


# ── BUG-009: symbol matching ────────────────────────────
def test_symbol_match_rejects_zwnj_compounds():
    assert _symbol_matches("کالن‌برق", "کالن") is False
    assert _symbol_matches("کالن‌برق", "کالن‌برق") is True


def test_symbol_match_accepts_a_full_title():
    assert _symbol_matches("فولاد مبارکه اصفهان", "فولاد") is True
    assert _symbol_matches("  فولاد  ", "فولاد") is True
    assert _symbol_matches("فولادیا", "فولاد") is False
    assert _symbol_matches("", "فولاد") is False
