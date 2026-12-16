"""Offline tests for the Agah runners (agah/asa_run.py, agah/asa_run_many.py)."""

import json
from datetime import time as dt_time

import pytest

import asa_api
import asa_flow
import asa_run
import asa_run_many
from asa_api import AsaApiClient, MockTransport


def envelope(data):
    return json.dumps({"isSuccess": True, "errorCode": -1, "data": data,
                       "message": ""}, ensure_ascii=False)


def _stateful_routes():
    state = {"submitted": False}
    row = {"id": 7, "nscId": "IRO1KSHJ0001", "initialQuantity": 1300,
           "initialPrice": 13330, "decisionStatusTitle": "ثبت شده در بورس"}

    def orders():
        return envelope({"data": [row] if state["submitted"] else [], "totalCount": 0})

    def submit():
        state["submitted"] = True
        return envelope(None)

    return {
        ("GET", "/api/v1/order"): (200, orders),
        ("POST", "/api/v1/order"): (200, submit),
        ("GET", "/api/v1/app/config"): (200, envelope({"timeBetweenSendOrder": 450})),
    }, state


# ── asa_run ───────────────────────────────────────────────────────
def test_parse_time_valid_and_invalid():
    assert asa_run.parse_time("08:44:58") == dt_time(8, 44, 58)
    with pytest.raises(ValueError, match="HH:MM:SS"):
        asa_run.parse_time("08:44")
    with pytest.raises(ValueError):
        asa_run.parse_time("aa:bb:cc")


def test_seconds_roundtrip():
    for t in (dt_time(0, 0, 0), dt_time(8, 44, 58), dt_time(12, 30, 0)):
        assert asa_run._from_seconds(asa_run._seconds(t)) == t


def test_run_buy_without_target_runs_immediately():
    routes, _ = _stateful_routes()
    c = AsaApiClient("t", "u", MockTransport(routes))
    rep = asa_run.run_buy(c, isin="IRO1KSHJ0001", price=13330, quantity=1300,
                          target=None, prewarm=False,
                          verify_delay=0, sleep_fn=lambda s: None)
    assert rep["ok"] is True and rep["order_id"] == 7


def test_run_buy_target_already_passed_still_runs():
    routes, _ = _stateful_routes()
    c = AsaApiClient("t", "u", MockTransport(routes))
    rep = asa_run.run_buy(c, isin="IRO1KSHJ0001", price=13330, quantity=1300,
                          target=dt_time(8, 0, 0), prewarm=False,
                          now_fn=lambda: dt_time(9, 0, 0),
                          verify_delay=0, sleep_fn=lambda s: None)
    assert rep["ok"] is True


def test_build_client_missing_session_points_to_login(tmp_path):
    with pytest.raises(asa_flow.AsaFlowError, match="asa_api.py login"):
        asa_run.build_client(str(tmp_path / "none.json"))


# ── asa_run_many ──────────────────────────────────────────────────
def _rows_file(tmp_path, rows):
    p = tmp_path / "rows.json"
    p.write_text(json.dumps(rows, ensure_ascii=False), encoding="utf-8")
    return str(p)


def test_load_rows_accepts_symbol_and_isin_rows(tmp_path):
    path = _rows_file(tmp_path, [
        {"id": "a", "SYMBOL": "حکشتی", "PRICE": 13330, "QUANTITY": 1300, "TIME": "08:44:58"},
        {"ISIN": "IRO1MSMI0001", "PRICE": 28000, "QUANTITY": 200},
    ])
    rows = asa_run_many.load_rows(path)
    assert rows[0]["id"] == "a" and rows[1]["id"] == "r2"


def test_load_rows_rejects_missing_symbol_and_bad_numbers(tmp_path):
    with pytest.raises(asa_run_many.ConfigError, match="SYMBOL or ISIN"):
        asa_run_many.load_rows(_rows_file(tmp_path, [{"PRICE": 1, "QUANTITY": 1}]))
    with pytest.raises(asa_run_many.ConfigError, match="PRICE"):
        asa_run_many.load_rows(_rows_file(tmp_path, [{"SYMBOL": "x", "PRICE": -1, "QUANTITY": 1}]))
    with pytest.raises(asa_run_many.ConfigError, match="duplicate"):
        asa_run_many.load_rows(_rows_file(tmp_path, [
            {"id": "a", "SYMBOL": "x", "PRICE": 1, "QUANTITY": 1},
            {"id": "a", "SYMBOL": "y", "PRICE": 1, "QUANTITY": 1},
        ]))


def test_row_args_maps_fields_to_cli(tmp_path):
    rows = asa_run_many.load_rows(_rows_file(tmp_path, [
        {"id": "a", "SYMBOL": "حکشتی", "PRICE": 13330, "QUANTITY": 1300,
         "TIME": "08:44:58", "SESSION": "asa-token-a.json"},
    ]))
    argv = asa_run_many.row_args(rows[0])
    assert "--symbol" in argv and "حکشتی" in argv
    assert argv[argv.index("--time") + 1] == "08:44:58"
    assert argv[argv.index("--session") + 1] == "asa-token-a.json"
    assert argv[argv.index("--quantity") + 1] == "1300"


def test_main_dry_run_prints_plan(tmp_path, capsys):
    path = _rows_file(tmp_path, [
        {"id": "a", "ISIN": "IRO1KSHJ0001", "PRICE": 13330, "QUANTITY": 1300},
    ])
    rc = asa_run_many.main(["--config", path, "--dry-run"])
    out = capsys.readouterr().out
    assert rc == 0 and "DRY-RUN" in out and "IRO1KSHJ0001" in out


# ── PRICE=ceiling (live band, parity with Mofid) ─────────────────────
def test_price_ceiling_resolves_from_band(monkeypatch, capsys, tmp_path):
    class _Client:
        def resolve_nscid(self, symbol):
            return "IRO1FROMSYM00"

    monkeypatch.setattr(asa_run, "build_client", lambda path="": _Client())
    monkeypatch.setattr(
        asa_run, "fetch_ceiling_band",
        lambda client, isin, seconds=8.0: {"low": 12000, "high": 13000, "how": "x"})
    rc = asa_run.main(["--isin", "IRO1NOVN0001", "--price", "ceiling",
                       "--quantity", "500", "--dry-run"])
    out = capsys.readouterr().out
    assert rc == 0
    assert "12000..13000" in out and "COMPARE" in out
    assert "'price': 13000" in out


def test_price_ceiling_failure_blocks_order(monkeypatch, capsys):
    monkeypatch.setattr(asa_run, "build_client", lambda path="": object())

    def _refuse(*a, **k):
        raise asa_flow.AsaFlowError("band refused")

    monkeypatch.setattr(asa_run, "fetch_ceiling_band", _refuse)
    rc = asa_run.main(["--isin", "IRO1NOVN0001", "--price", "ceiling",
                       "--quantity", "500", "--dry-run"])
    out = capsys.readouterr().out
    assert rc == 2 and "band refused" in out


def test_run_many_row_price_ceiling(tmp_path):
    path = tmp_path / "rows.json"
    path.write_text(json.dumps([{"id": "a", "ISIN": "IRO1NOVN0001",
                                 "PRICE": "ceiling", "QUANTITY": 500}]),
                    encoding="utf-8")
    rows = asa_run_many.load_rows(path)
    assert rows[0]["PRICE"] == "ceiling"
    args = asa_run_many.row_args(rows[0])
    assert args[args.index("--price") + 1] == "ceiling"


# ── Persian name in the ISIN field resolves as a symbol ───────────
def test_prepare_order_accepts_symbol_name_in_isin_field():
    class _Client:
        def resolve_nscid(self, name):
            assert name == "حکشتی"
            return "IRO1KSHJ0001"

    plan = asa_flow.prepare_order(symbol=None, isin="حکشتی", price=13720,
                                  quantity=10000, client=_Client())
    assert plan["isin"] == "IRO1KSHJ0001"


def test_prepare_order_unknown_name_hint_points_to_isin_sources():
    class _Client:
        def resolve_nscid(self, name):
            raise asa_api.AsaApiError("not in portfolio")

    with pytest.raises(asa_flow.AsaFlowError) as e:
        asa_flow.prepare_order(symbol=None, isin="حکشتی", price=13720,
                               quantity=10000, client=_Client())
    msg = str(e.value)
    assert "tsetmc" in msg and "SYMBOL" in msg


def test_run_many_row_buy_time_alias(tmp_path):
    path = tmp_path / "rows.json"
    path.write_text(json.dumps([{"id": "a", "ISIN": "IRO1NOVN0001",
                                 "PRICE": 12000, "QUANTITY": 500,
                                 "BUY_TIME": "09:30:00"}]),
                    encoding="utf-8")
    rows = asa_run_many.load_rows(path)
    args = asa_run_many.row_args(rows[0])
    assert args[args.index("--time") + 1] == "09:30:00"
