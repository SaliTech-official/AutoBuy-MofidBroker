"""Fresh-login runs must wait on the API clock, not the on-page clock.

Live failure 2026-12-30 (08:36 run): after a fresh login + API prep the
bot still read the page clock element (#easy-clock-id) for its wait —
the element timed out repeatedly (5 s reads) in one instance and showed
a date string ('چهارشنبه 9 دی') in another, killing/hanging the run.
Only the cached-token path set now_fn=ApiClock; the fresh-login path
never did. The reruns with a cached token worked perfectly.
"""

from datetime import time as dt_time

import main as main_mod


def _run_main_with_prepared(monkeypatch, prepared):
    captured = {}
    page = object()

    monkeypatch.setattr(main_mod, "setup_logging", lambda: None)
    monkeypatch.setattr(main_mod, "USERNAME", "u")
    monkeypatch.setattr(main_mod, "PASSWORD", "p")
    monkeypatch.setattr(main_mod, "QUANTITY", 100)
    monkeypatch.setattr(main_mod, "SYMBOL", "حکشتی")
    monkeypatch.setattr(main_mod, "API_MODE", True)
    monkeypatch.setattr(main_mod, "_shutdown_requested", False)
    monkeypatch.setattr(main_mod, "initialize_driver", lambda: page)
    monkeypatch.setattr(main_mod, "_try_resume_api", lambda *a, **k: None)
    monkeypatch.setattr(main_mod, "login", lambda p: True)
    monkeypatch.setattr(main_mod, "dismiss_announcement", lambda p: None)
    monkeypatch.setattr(main_mod, "_try_prepare_api", lambda *a, **k: prepared)
    monkeypatch.setattr(main_mod, "_wait_for_buy_button", lambda p, logger: None)
    monkeypatch.setattr(main_mod, "cleanup_all", lambda: None)
    monkeypatch.setattr(main_mod.time, "sleep", lambda s: None)

    def fake_pre_check(p, target, logger, now_fn=None):
        captured["precheck_now_fn"] = now_fn
        return False

    def fake_wait(p, target, **kwargs):
        captured["wait_now_fn"] = kwargs.get("now_fn")
        return target

    monkeypatch.setattr(main_mod, "is_time_already_passed", fake_pre_check)
    monkeypatch.setattr(main_mod, "wait_until_broker_time", fake_wait)
    monkeypatch.setattr(main_mod.api_flow, "execute_buy_api", lambda *a, **k: True)

    main_mod.main(["--time", "08:44:58"])
    return captured


def _prepared(clock):
    prepared = {
        "quantity": 100, "symbol": "حکشتی", "price": 100,
        "price_mode": "fixed", "client": object(),
    }
    if clock is not None:
        prepared["clock"] = clock
    return prepared


def test_fresh_login_run_waits_on_api_clock(monkeypatch):
    fake_clock = lambda: dt_time(8, 44, 58)  # noqa: E731 - identity sentinel
    captured = _run_main_with_prepared(monkeypatch, _prepared(fake_clock))
    assert captured["wait_now_fn"] is fake_clock
    assert captured["precheck_now_fn"] is fake_clock


def test_prepared_without_clock_keeps_ui_clock_fallback(monkeypatch):
    captured = _run_main_with_prepared(monkeypatch, _prepared(None))
    assert captured["wait_now_fn"] is None
