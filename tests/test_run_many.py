"""run_many.py launcher tests — no browser, no network, no subprocess."""

import json

import pytest

import run_many
from run_many import ConfigError, load_rows, row_args, row_env


def _write(tmp_path, rows):
    p = tmp_path / "run_many.json"
    p.write_text(json.dumps(rows, ensure_ascii=False), encoding="utf-8")
    return p


GOOD = {
    "id": "a1",
    "MOFID_USER_ENV": "ACC1_USER",
    "MOFID_PASS_ENV": "ACC1_PASS",
    "SYMBOL": "فولاد",
    "QUANTITY": 1102,
    "TIME": "08:44:58",
}


# ── load_rows validation ───────────────────────────────
def test_load_rows_happy_path(tmp_path):
    rows = load_rows(_write(tmp_path, [GOOD]))
    assert rows[0]["id"] == "a1"


def test_load_rows_rejects_missing_fields(tmp_path):
    bad = dict(GOOD)
    del bad["SYMBOL"]
    with pytest.raises(ConfigError, match="SYMBOL"):
        load_rows(_write(tmp_path, [bad]))

    bad = dict(GOOD)
    bad["QUANTITY"] = 0
    with pytest.raises(ConfigError, match="QUANTITY"):
        load_rows(_write(tmp_path, [bad]))

    bad = dict(GOOD)
    del bad["MOFID_USER_ENV"]
    with pytest.raises(ConfigError, match="credentials"):
        load_rows(_write(tmp_path, [bad]))

    with pytest.raises(ConfigError, match="duplicate"):
        load_rows(_write(tmp_path, [GOOD, dict(GOOD)]))

    with pytest.raises(ConfigError, match="non-empty"):
        load_rows(_write(tmp_path, []))


def test_load_rows_missing_file(tmp_path):
    with pytest.raises(ConfigError, match="not found"):
        load_rows(tmp_path / "nope.json")


# ── row_env ────────────────────────────────────────────
def test_row_env_resolves_credentials_from_env_refs():
    base = {"ACC1_USER": "user1", "ACC1_PASS": "pass1", "PATH": "/bin"}
    env = row_env(GOOD, base)
    assert env["MOFID_USER"] == "user1"
    assert env["MOFID_PASS"] == "pass1"
    assert env["PATH"] == "/bin"          # base env preserved


def test_row_env_isolates_profile_token_cache_and_log():
    env = row_env(GOOD, {})
    assert env["INSTANCE_ID"] == "a1"
    assert env["CHROME_USER_DATA_DIR"].endswith("chrome-profiles/a1")
    assert env["TOKEN_CACHE_PATH"] == ".mofid_token-a1.json"
    assert env["LOG_FILE"].endswith("autobuy-a1.log")
    # private keys never leak into the child env
    assert "TIME" not in env
    assert "MOFID_USER_ENV" not in env
    assert "id" not in env


def test_row_env_passes_any_main_setting():
    row = dict(GOOD, PRICE_MODE="ceiling", VERIFY_ORDER="false")
    env = row_env(row, {})
    assert env["PRICE_MODE"] == "ceiling"
    assert env["VERIFY_ORDER"] == "false"


# ── row_args ───────────────────────────────────────────
def test_row_args_time_maps_to_cli():
    assert row_args(GOOD) == ["--time", "08:44:58"]
    assert row_args(dict(GOOD, TIME="")) == []


# ── *_ENV: env-var name OR inline credential ──────────────────────
def test_row_env_indirection_when_env_var_exists():
    row = dict(GOOD, MOFID_USER_ENV="ACC1_USER", MOFID_PASS_ENV="ACC1_PASS")
    env = row_env(row, {"ACC1_USER": "u1", "ACC1_PASS": "p1"})
    assert env["MOFID_USER"] == "u1" and env["MOFID_PASS"] == "p1"


def test_row_env_inline_value_when_env_var_missing():
    # The value IS the credential (user's inline style) — use it literally.
    row = dict(GOOD, MOFID_USER_ENV="user1", MOFID_PASS_ENV="pass1")
    env = row_env(row, {})
    assert env["MOFID_USER"] == "user1" and env["MOFID_PASS"] == "pass1"


# ── BUY_TIME (config.json's name) is an alias for TIME ──────────
def test_buy_time_alias_maps_to_time(tmp_path):
    row = {k: v for k, v in GOOD.items() if k != "TIME"}
    row["BUY_TIME"] = "09:30:00"
    loaded = load_rows(_write(tmp_path, [row]))
    assert loaded[0]["TIME"] == "09:30:00"
    assert row_args(loaded[0]) == ["--time", "09:30:00"]


def test_time_wins_over_buy_time_when_both_set(tmp_path):
    row = dict(GOOD, BUY_TIME="09:30:00")  # GOOD already has TIME=08:44:58
    loaded = load_rows(_write(tmp_path, [row]))
    assert row_args(loaded[0]) == ["--time", "08:44:58"]
