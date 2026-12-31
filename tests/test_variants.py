"""Experimental variant folders (variants/mofid-lite, variants/mofid-api-only).

The lite variant differs from mofid/ only in its run_many launcher
(headless-by-default env + staggered launches + sibling main.py path);
the api-only variant additionally resumes the cached token without ever
loading the broker page. mofid/ itself is untouched by these tests.
"""

import importlib.util
import json
import logging
from types import SimpleNamespace

import pytest

from easy_api import ApiAuthError, PlaywrightTransport

REPO = __file__.rsplit("/tests/", 1)[0]
LITE_RUN_MANY = f"{REPO}/variants/mofid-lite/run_many.py"
API_ONLY_MAIN = f"{REPO}/variants/mofid-api-only/main.py"


def _load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _rows(*overrides):
    base = [
        {"id": "r1", "SYMBOL": "حکشتی", "QUANTITY": 10,
         "MOFID_USER_ENV": "U1", "MOFID_PASS_ENV": "P1", "TIME": "08:44:58"},
        {"id": "r2", "SYMBOL": "زفجر", "QUANTITY": 20,
         "MOFID_USER_ENV": "U2", "MOFID_PASS_ENV": "P2", "TIME": "08:44:58"},
        {"id": "r3", "SYMBOL": "فولاد", "QUANTITY": 30,
         "MOFID_USER_ENV": "U3", "MOFID_PASS_ENV": "P3", "TIME": "08:44:58"},
    ]
    for row, extra in zip(base, overrides):
        row.update(extra)
    return base


class _FakeProc:
    def __init__(self, cmd, cwd=None, env=None):
        self.cmd, self.cwd, self.env = cmd, cwd, env

    def wait(self):
        return 0

    def poll(self):
        return 0


@pytest.fixture()
def lite(monkeypatch, tmp_path):
    mod = _load("variant_lite_run_many", LITE_RUN_MANY)
    monkeypatch.setattr(mod, "PROJECT_DIR", tmp_path)
    spawned = []

    def fake_popen(cmd, cwd=None, env=None):
        proc = _FakeProc(cmd, cwd=cwd, env=env)
        spawned.append(proc)
        return proc

    monkeypatch.setattr(mod.subprocess, "Popen", fake_popen)
    sleeps = []
    monkeypatch.setattr(mod.time, "sleep", sleeps.append)
    return mod, spawned, sleeps


def _config(tmp_path, rows):
    path = tmp_path / "cfg.json"
    path.write_text(json.dumps(rows), encoding="utf-8")
    return str(path)


def test_lite_staggers_launches_and_defaults_headless(lite, tmp_path):
    mod, spawned, sleeps = lite
    rc = mod.main(["--config", _config(tmp_path, _rows()), "--launch-stagger-s", "7"])
    assert rc == 0
    assert len(spawned) == 3
    assert sleeps == [7, 7], "one stagger sleep between consecutive launches"
    assert all(p.env["HEADLESS"] == "true" for p in spawned)
    assert all("mofid-lite" in p.cmd[1] and p.cmd[1].endswith("main.py") for p in spawned)


def test_lite_row_headless_override_and_default_stagger(lite, tmp_path):
    mod, spawned, sleeps = lite
    rows = _rows({"HEADLESS": "false"}, {}, {})
    rc = mod.main(["--config", _config(tmp_path, rows[:2])])
    assert rc == 0
    assert spawned[0].env["HEADLESS"] == "false", "an explicit row value must win"
    assert spawned[1].env["HEADLESS"] == "true"
    assert sleeps == [3.0], "default stagger between the two launches"


# ── api-only: token resume with NO page load ─────────────────────
class _FakePage:
    def __init__(self):
        self.context = SimpleNamespace(request=object())
        self.goto_calls = []

    def goto(self, *args, **kwargs):
        self.goto_calls.append((args, kwargs))


class _FakeClient:
    instances = []
    fail_with = None

    def __init__(self, token, transport, base_url=None):
        self.token, self.transport = token, transport
        _FakeClient.instances.append(self)

    def server_timestamp(self):
        if _FakeClient.fail_with is not None:
            raise _FakeClient.fail_with

    def list_orders(self):
        return []


@pytest.fixture()
def api_only(monkeypatch):
    mod = _load("variant_api_only_main", API_ONLY_MAIN)
    _FakeClient.instances = []
    _FakeClient.fail_with = None
    cleared = []
    monkeypatch.setattr(mod, "TOKEN_CACHE", True)
    monkeypatch.setattr(mod.token_store, "load_token", lambda *a, **k: "tok123")
    monkeypatch.setattr(mod.token_store, "describe", lambda p: "token file")
    monkeypatch.setattr(mod.token_store, "account_fingerprint", lambda u: "fp")
    monkeypatch.setattr(mod.token_store, "clear_token", cleared.append)
    monkeypatch.setattr(mod, "EasyApiClient", _FakeClient)
    monkeypatch.setattr(
        mod.api_flow, "prepare_via_api",
        lambda client, symbol, quantity, price_mode, price: {"symbol": symbol},
    )

    class _Clock:
        def sync(self):
            return object()

    monkeypatch.setattr(mod.api_flow, "ApiClock", lambda client: _Clock())
    return mod, cleared


def test_api_only_resumes_token_without_loading_the_page(api_only):
    mod, _cleared = api_only
    page = _FakePage()
    prepared = mod._try_resume_api_no_page(page, "حکشتی", logging.getLogger("t"))
    assert prepared is not None and prepared["resumed"] is True
    assert page.goto_calls == [], "the SPA must never be loaded in this variant"
    client = _FakeClient.instances[0]
    assert isinstance(client.transport, PlaywrightTransport)
    assert client.transport.ctx is page.context.request


def test_api_only_without_cached_token_returns_none(api_only, monkeypatch):
    mod, _cleared = api_only
    monkeypatch.setattr(mod.token_store, "load_token", lambda *a, **k: None)
    page = _FakePage()
    assert mod._try_resume_api_no_page(page, "حکشتی", logging.getLogger("t")) is None
    assert _FakeClient.instances == []


def test_api_only_dead_token_is_cleared_and_returns_none(api_only):
    mod, cleared = api_only
    _FakeClient.fail_with = ApiAuthError("401 Unauthorized")
    page = _FakePage()
    assert mod._try_resume_api_no_page(page, "حکشتی", logging.getLogger("t")) is None
    assert cleared, "a 401 must clear the cached token"
