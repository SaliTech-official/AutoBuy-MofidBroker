"""
Offline tests for the AsaTrader (Agah) capture tool — no browser, no network.

Covers the pure logic: redaction (never leak secrets into artifacts), URL
templating, the SafeSubmitGate abort/pass-through semantics, the in-page
console bridge, report generation, and — the user's hard requirement — that
the Agah tooling never imports the Mofid/EasyTrader modules.
"""

import json
import re
from pathlib import Path

import pytest

import asa_capture
import locators_asa

REPO_ROOT = Path(__file__).resolve().parent.parent


# ── fakes (no Playwright needed) ────────────────────────
class FakeRequest:
    def __init__(self, method="GET", url="https://tseonlineapi.agah.com/api/order",
                 headers=None, post_data=None):
        self.method = method
        self.url = url
        self.headers = headers or {"accept": "application/json"}
        self.post_data = post_data


class FakeRoute:
    def __init__(self, request):
        self.request = request
        self.calls = []

    def continue_(self):
        self.calls.append("continue")

    def abort(self, reason=None):
        self.calls.append("abort")


class FakeConsole:
    def __init__(self, text):
        self.text = text


# ── redaction ───────────────────────────────────────────
def test_redact_value_masks_known_secret_headers():
    masked = asa_capture._redact_value("authorization", "Bearer very-secret-token-value")
    assert "very-secret-token-value" not in masked
    assert "[len=" in masked  # structure kept


def test_redact_value_keeps_normal_headers():
    assert asa_capture._redact_value("content-type", "application/json") == "application/json"


def test_redact_body_json_masks_sensitive_keys():
    body = json.dumps(
        {"password": "hunter2", "userName": "1234567890", "otp": "4455",
         "price": 5920, "quantity": 10, "isin": "IRO1FOLD0001"},
        ensure_ascii=False,
    )
    out = asa_capture._redact_body(body)
    parsed = json.loads(out)
    assert parsed["password"] == "[redacted]"
    assert parsed["userName"] == "[redacted]"
    assert parsed["otp"] == "[redacted]"
    assert parsed["price"] == 5920  # order fields survive — they are the point
    assert parsed["quantity"] == 10
    assert parsed["isin"] == "IRO1FOLD0001"


def test_redact_body_urlencoded_masks_password():
    body = "userName=1234&password=hunter2&captcha=AB12&price=5920"
    out = asa_capture._redact_body(body)
    assert "hunter2" not in out
    assert "password=%5Bredacted%5D" in out or "password=[redacted]" in out
    assert "price=5920" in out


def test_redact_body_none_and_plain_survive():
    assert asa_capture._redact_body(None) is None
    assert asa_capture._redact_body("<html>hello</html>") == "<html>hello</html>"


# ── URL templating ──────────────────────────────────────
def test_endpoint_template_masks_ids_and_numbers():
    t = asa_capture._endpoint_template(
        "https://tseonlineapi.agah.com/api/v1/order/9f8e7d6c-1234-4abc-9def-001122334455/submit"
    )
    assert t == "tseonlineapi.agah.com/api/v1/order/{id}/submit"
    t2 = asa_capture._endpoint_template("https://online.agah.com/Watch/GetInstrumentInfo?isin=X")
    assert t2 == "online.agah.com/Watch/GetInstrumentInfo"


def test_mask_url_query_hides_tokens():
    u = "https://online.agah.com/x?token=abc123&a=1&code=zzz"
    out = asa_capture._mask_url_query(u)
    assert "abc123" not in out
    assert "zzz" not in out
    assert "a=1" in out


def test_endpoint_template_never_crashes_on_non_http_urls():
    """A new-tab page put chrome:// URLs in the capture and crashed the
    report generator ('NoneType' has no attribute 'group') — regression."""
    t = asa_capture._endpoint_template("chrome://favicon2/?size=24&x=1")
    assert t and "?" not in t
    t2 = asa_capture._endpoint_template("chrome-untrusted://new-tab-page/one-google-bar?paramsencoded=")
    assert t2


def test_chrome_scheme_urls_are_skipped_by_recorder():
    class FakeReq:
        method = "GET"
        url = "chrome://favicon2/?size=24"
        headers = {}
        post_data = None

    rec = asa_capture.TrafficRecorder()
    rec._on_request(FakeReq())
    assert rec.records == []


def test_generate_report_survives_chrome_urls(tmp_path):
    records = _sample_records() + [
        {"type": "request", "ts": "t9", "method": "GET",
         "url": "chrome-untrusted://new-tab-page/one-google-bar?paramsencoded=",
         "headers": {}},
    ]
    out = tmp_path / "r.md"
    asa_capture.generate_report(records, [], [], str(out))  # must not raise
    assert "AsaTrader" in out.read_text(encoding="utf-8")


# ── SafeSubmitGate ──────────────────────────────────────
def test_gate_aborts_mutating_when_armed():
    gate = asa_capture.SafeSubmitGate(context=None)
    gate.armed = True
    route = FakeRoute(FakeRequest(
        method="POST",
        headers={"authorization": "Bearer super-secret-token", "content-type": "application/json"},
        post_data='{"price": 5920, "password": "leak"}',
    ))
    gate._handler(route)
    assert route.calls == ["abort"]
    assert len(gate.captured) == 1
    rec = gate.captured[0]
    assert rec["method"] == "POST"
    assert "super-secret-token" not in json.dumps(rec)  # secrets never stored
    assert "leak" not in json.dumps(rec)
    assert '"price": 5920' in rec["body"]  # order payload preserved


def test_gate_passes_get_through_when_armed():
    gate = asa_capture.SafeSubmitGate(context=None)
    gate.armed = True
    route = FakeRoute(FakeRequest(method="GET"))
    gate._handler(route)
    assert route.calls == ["continue"]
    assert gate.captured == []


def test_gate_passes_everything_when_disarmed():
    gate = asa_capture.SafeSubmitGate(context=None)
    route = FakeRoute(FakeRequest(method="DELETE"))
    gate._handler(route)
    assert route.calls == ["continue"]


def test_gate_blocks_delete_and_put_and_patch():
    gate = asa_capture.SafeSubmitGate(context=None)
    gate.armed = True
    for method in ("PUT", "PATCH", "DELETE"):
        route = FakeRoute(FakeRequest(method=method))
        gate._handler(route)
        assert route.calls == ["abort"], method


def test_handle_console_parses_gate_marker():
    gate = asa_capture.SafeSubmitGate(context=None)
    payload = {"via": "websocket-send", "url": "wss://tseonlineapi.agah.com/ws",
               "body": '{"side":"buy","qty":1,"password":"leak"}'}
    gate.handle_console(FakeConsole(asa_capture.GATE_CONSOLE_MARKER + json.dumps(payload)))
    assert len(gate.in_page) == 1
    rec = gate.in_page[0]
    assert rec["via"] == "websocket-send"
    assert "leak" not in json.dumps(rec)  # redacted even for in-page captures


def test_handle_console_ignores_normal_logs():
    gate = asa_capture.SafeSubmitGate(context=None)
    gate.handle_console(FakeConsole("hello world"))
    gate.handle_console(FakeConsole("ASA_GATE_CAPTURE:not-json"))
    assert gate.in_page == []


# ── report ──────────────────────────────────────────────
def _sample_records():
    return [
        {"type": "request", "ts": "t1", "method": "POST",
         "url": "https://online.agah.com/login",
         "headers": {"authorization": "abc…[len=30]"},
         "body": '{"userName": "[redacted]", "password": "[redacted]"}'},
        {"type": "request", "ts": "t2", "method": "GET",
         "url": "https://tseonlineapi.agah.com/api/v1/instruments/search?text=x",
         "headers": {}},
        {"type": "response", "ts": "t3", "method": "GET",
         "url": "https://tseonlineapi.agah.com/api/v1/instruments/search?text=x",
         "status": 200, "content_type": "application/json",
         "body": '{"data": [{"isin": "IRO1FOLD0001"}]}'},
        {"type": "ws-open", "ts": "t4", "url": "wss://tseonlineapi.agah.com/ws"},
    ]


def test_generate_report_sections(tmp_path):
    gate = [{
        "ts": "t5", "via": "route", "method": "POST",
        "url": "https://tseonlineapi.agah.com/api/v1/order",
        "headers": {"content-type": "application/json"},
        "body": '{"price": 5920, "quantity": 1}',
    }]
    in_page = [{"ts": "t6", "via": "websocket-send", "url": "wss://tseonlineapi.agah.com/ws",
                "body": '{"side": "buy"}'}]
    out = tmp_path / "report.md"
    asa_capture.generate_report(_sample_records(), gate, in_page, str(out))
    text = out.read_text(encoding="utf-8")

    assert "AsaTrader (Agah) API Capture Report" in text
    # gate capture with its payload — this is the money shot for the adapter
    assert "tseonlineapi.agah.com/api/v1/order" in text
    assert '"price": 5920' in text
    # in-page layer shown too
    assert "websocket-send" in text
    # endpoint templates table
    assert "Host + path template" in text
    assert "online.agah.com/login" in text
    assert "instruments/search" in text
    # WS section (discovery: is the order flow on WS?)
    assert "WebSocket connections" in text
    assert "wss://tseonlineapi.agah.com/ws" in text
    # redaction reminder present
    assert "redacted" in text.lower()


def test_generate_report_empty_gate_warns(tmp_path):
    out = tmp_path / "report.md"
    asa_capture.generate_report(_sample_records(), [], [], str(out))
    text = out.read_text(encoding="utf-8")
    assert "No HTTP-layer mutating request was intercepted" in text
    assert "Nothing was swallowed in-page" in text


# ── HAR fallback ────────────────────────────────────────
def test_records_from_har_redacts_and_normalizes(tmp_path):
    har = {
        "log": {
            "entries": [
                {
                    "startedDateTime": "2026-12-12T08:00:00.000Z",
                    "request": {
                        "method": "POST",
                        "url": "https://tseonlineapi.agah.com/api/v1/login",
                        "headers": [
                            {"name": "Authorization", "value": "Bearer secret-token-123456"},
                            {"name": "Accept", "value": "application/json"},
                        ],
                        "postData": {"mimeType": "application/json",
                                     "text": '{"userName": "1234", "password": "hunter2"}'},
                    },
                    "response": {
                        "status": 200,
                        "content": {"mimeType": "application/json", "text": '{"token": "abc"}'},
                    },
                },
                {  # static asset — must be skipped
                    "startedDateTime": "2026-12-12T08:00:01.000Z",
                    "request": {"method": "GET", "url": "https://online.agah.com/img/logo.png",
                                "headers": []},
                    "response": {"status": 200,
                                 "content": {"mimeType": "image/png", "text": "AAAA"}},
                },
            ]
        }
    }
    p = tmp_path / "cap.har"
    p.write_text(json.dumps(har), encoding="utf-8")

    records = asa_capture.records_from_har(str(p))
    reqs = [r for r in records if r["type"] == "request"]
    resps = [r for r in records if r["type"] == "response"]

    assert len(reqs) == 1 and len(resps) == 1  # the .png entry was skipped
    blob = json.dumps(records, ensure_ascii=False)
    assert "hunter2" not in blob
    assert "secret-token-123456" not in blob
    assert "[redacted]" in reqs[0]["body"]
    # response bodies are redacted too — live tokens must never leak into reports
    assert "abc" not in (resps[0]["body"] or "")
    assert '"token": "[redacted]"' in (resps[0]["body"] or "")
    assert resps[0]["status"] == 200


def test_recorder_response_body_is_redacted():
    """A real capture leaked the live accessToken in the response sample —
    response bodies must go through the same redaction as request bodies."""

    class FakeResp:
        url = "https://tseonlineapi.agah.com/api/v1/users/authenticate"
        status = 200
        headers = {"content-type": "application/json"}
        request = FakeRequest(method="POST")

        def text(self):
            return json.dumps(
                {"isSuccess": True,
                 "data": {"accessToken": "eyJ-secret-live-token",
                          "refreshToken": "Diol-secret",
                          "userName": "salar9944",
                          "price": 5920}}
            )

    rec = asa_capture.TrafficRecorder()
    rec._on_response(FakeResp())
    body = rec.records[0]["body"]
    assert "eyJ-secret-live-token" not in body
    assert "Diol-secret" not in body
    assert "salar9944" not in body
    assert '"price": 5920' in body  # schemas stay readable


def test_records_from_har_keeps_order_payload_fields(tmp_path):
    har = {
        "log": {
            "entries": [{
                "startedDateTime": "2026-12-12T08:45:00.000Z",
                "request": {
                    "method": "POST",
                    "url": "https://tseonlineapi.agah.com/api/v1/order",
                    "headers": [],
                    "postData": {"mimeType": "application/json",
                                 "text": '{"price": 5920, "quantity": 1000, "isin": "IRO1FOLD0001"}'},
                },
                "response": {"status": 0, "content": {}},  # blocked by DevTools
            }]
        }
    }
    p = tmp_path / "order.har"
    p.write_text(json.dumps(har), encoding="utf-8")
    records = asa_capture.records_from_har(str(p))
    req = [r for r in records if r["type"] == "request"][0]
    assert req["method"] == "POST"
    body = json.loads(req["body"])
    assert body["price"] == 5920 and body["quantity"] == 1000


# ── locators ────────────────────────────────────────────
def test_locators_asa_shape():
    for name in ("LOGIN_USER_INPUT", "LOGIN_PASS_INPUT", "LOGIN_CAPTCHA_INPUT",
                 "LOGIN_SUBMIT_BUTTON", "CAPTCHA_IMAGE", "CAPTCHA_REFRESH"):
        val = getattr(locators_asa, name)
        assert isinstance(val, tuple) and val, name
        assert all(isinstance(s, str) and s for s in val), name
    assert locators_asa.LOGIN_SUCCESS_URL_HINT in ("/auth/",)


# ── separation: the user's hard requirement ─────────────
_FORBIDDEN_IMPORT = re.compile(
    r"^\s*(?:import|from)\s+(?:config|broker|order|easy_api|api_flow|driver|"
    r"token_store|smoke_test|run_many|main|locators)\b",
    re.M,
)


def test_agah_tooling_never_imports_mofid_modules():
    """«فقط با مفید قاطی نشه» — enforced: no cross-imports, ever."""
    for path in sorted((REPO_ROOT / "agah").glob("*.py")):
        src = path.read_text(encoding="utf-8")
        m = _FORBIDDEN_IMPORT.search(src)
        assert m is None, f"{path.name} imports a Mofid module: {m.group(0)!r}"


def test_agah_env_names_are_distinct_from_mofid():
    for path in sorted((REPO_ROOT / "agah").glob("*.py")):
        src = path.read_text(encoding="utf-8")
        assert "MOFID_USER" not in src and "MOFID_PASS" not in src, path.name
    cap = (REPO_ROOT / "agah" / "asa_capture.py").read_text(encoding="utf-8")
    assert "AGAH_USER" in cap and "AGAH_PASS" in cap
