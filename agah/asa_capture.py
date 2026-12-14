"""
AsaTrader (Agah) endpoint capture — safe, ZERO-SUBMIT run.

Purpose (Agah port, step 1 of 3): capture the real HTTP/WebSocket traffic the
AsaTrader web app (https://online.agah.com/, Agah Brokerage) generates, so the
future Asa API adapter is built from facts — exactly the ADR-004 pattern used
for EasyTrader in capture_endpoints.py.

SEPARATION: this tool is standalone and intentionally does NOT import the
Mofid/EasyTrader modules (config, driver, broker, order, locators, easy_api,
api_flow, token_store). Different env names (AGAH_*), different Chrome profile
(chrome-profiles/asa), different artifacts (artifacts/asa-*). Running it can
never disturb the Mofid bot.

DESIGN — "capture by hand, gate by machine": AsaTrader's buy-ticket selectors
are not known yet, so the OPERATOR drives the UI manually (login, symbol, buy
form) while this tool logs every request and enforces the safety gate around
the one dangerous moment: the BUY click.

SAFETY — three independent layers block anything mutating from leaving the
browser while the gate is armed (from before the buy click until exit):
  1. Playwright routing: every POST/PUT/PATCH/DELETE is captured and aborted
     before it reaches the network.
  2. In-page patches: window.fetch, XMLHttpRequest.prototype.send and
     WebSocket.prototype.send are wrapped to LOG and swallow mutating
     payloads (orders sent over an open WebSocket cannot escape either).
  3. New WebSocket upgrades are refused (page.route_ws when available).
Read-only GETs flow normally so the report also covers market-data and
order-list endpoints. A real order can never reach the broker.

Usage (interactive):
    python agah/asa_capture.py                 # guided: Enter at each step
    python agah/asa_capture.py --no-prefill    # do not pre-fill AGAH_USER/AGAH_PASS

Env (optional): AGAH_USER / AGAH_PASS — only pre-fills the login form; captcha
and any SMS code are always completed by hand. Nothing secret is ever logged:
auth headers, cookies and password/user/otp/captcha fields are redacted.

Outputs (artifacts/):
    asa-network-<ts>.ndjson   every non-asset request/response + WS frames
    asa-gate-<ts>.ndjson      every mutating request the gate captured+blocked
    asa-api-report.md         endpoint templates, auth shape, payload samples
    asa-after-gate-<ts>.png   screenshot at report time

Requires: playwright + Google Chrome (channel="chrome"), like the rest of the
tooling. Run during market hours (Sat–Thu 08:45–12:30 Tehran) for realistic
payload values — but the run is safe at ANY time.
"""

import argparse
import json
import os
import re
import sys
from datetime import datetime
from pathlib import Path

import locators_asa

# ── Traffic filtering / redaction ───────────────────────
# Static assets and analytics noise: never recorded.
_SKIP_URL = re.compile(
    r"^chrome(?:-untrusted)?://|^data:|^blob:|^about:|"
    r"raven|sentry|/envelope/|\.js($|\?)|\.css($|\?)|\.woff2?(%|\?|$)|"
    r"\.png($|\?)|\.svg($|\?)|\.jpg($|\?)|\.ico($|\?)|\.map($|\?)|"
    r"\.ttf($|\?)|\.gif($|\?)|livechat",
    re.IGNORECASE,
)

REDACTED_HEADERS = {
    "authorization",
    "cookie",
    "set-cookie",
    "x-api-key",
    "token",
    "auth-token",
    "auth",
}
_SENSITIVE_KEY = re.compile(r"pass|token|secret|otp|captcha|auth|cookie|user", re.I)
MAX_BODY_CHARS = 4000

GATE_CONSOLE_MARKER = "ASA_GATE_CAPTURE:"
MUTATING = {"POST", "PUT", "PATCH", "DELETE"}


def _redact_value(name: str, value: str) -> str:
    """Keep structure, hide the secret: prefix + length (headers)."""
    v = value or ""
    if name.lower() in REDACTED_HEADERS:
        prefix = v[:12] if len(v) > 12 else v
        return f"{prefix}…[len={len(v)}]"
    return v


def _redact_body(body):
    """Mask password/user/otp/token/captcha values in JSON or form bodies."""
    if not body:
        return body
    try:
        obj = json.loads(body)

        def walk(o):
            if isinstance(o, dict):
                return {
                    k: ("[redacted]" if _SENSITIVE_KEY.search(str(k)) else walk(v))
                    for k, v in o.items()
                }
            if isinstance(o, list):
                return [walk(v) for v in o]
            return o

        return json.dumps(walk(obj), ensure_ascii=False)
    except (ValueError, TypeError):
        pass
    if "=" in body and not body.lstrip().startswith("<"):
        parts = []
        for pair in body.split("&"):
            if "=" in pair:
                k, v = pair.split("=", 1)
                parts.append(f"{k}={'[redacted]' if _SENSITIVE_KEY.search(k) else v}")
            else:
                parts.append(pair)
        return "&".join(parts)
    return body


def _truncate(body):
    if body is None:
        return None
    body = str(body)
    if len(body) > MAX_BODY_CHARS:
        return body[:MAX_BODY_CHARS] + f"...[truncated, total {len(body)}]"
    return body


# ── Traffic recorder ────────────────────────────────────
# ── Body field-name hints (full-body scan, names only) ───────────
_BAND_NAME_RE = re.compile(r"min|max|low|high|threshold|band|allowed", re.I)
_BAND_NAME_RE2 = re.compile(r"price|gel|ps|nav", re.I)
_TOKEN_NAME_RE = re.compile(r"jwt|nkey|seed|sig|secret|private|passphrase|cred", re.I)


def _extract_body_hints(body: str) -> dict:
    """Field NAMES in a response body that look like price-band data or push
    key material. Scanned on the FULL body before truncation/redaction —
    names only; values are never recorded."""
    band, token = [], []
    for m in re.finditer(r'"([A-Za-z_][A-Za-z0-9_]*)"\s*:', body or ""):
        name = m.group(1)
        if re.search(r"threshold|band", name, re.I) or (
                _BAND_NAME_RE.search(name) and _BAND_NAME_RE2.search(name)):
            if name not in band:
                band.append(name)
        elif _TOKEN_NAME_RE.search(name):
            if name not in token:
                token.append(name)
    return {"band_fields": band[:25], "token_fields": token[:25]}


class TrafficRecorder:
    """Collects request/response/WS facts per page, dumped as ndjson at the end."""

    def __init__(self):
        self.records: list[dict] = []
        self._seen_ws: set[int] = set()

    def attach(self, page):
        page.on("request", self._on_request)
        page.on("response", self._on_response)
        page.on("requestfailed", self._on_failed)
        page.on("websocket", self._on_websocket)

    def _on_request(self, request):
        try:
            url = request.url
            if _SKIP_URL.search(url):
                return
            headers = {k: _redact_value(k, v) for k, v in request.headers.items()}
            body = None
            if request.method in MUTATING:
                body = _truncate(_redact_body(request.post_data))
            self.records.append(
                {
                    "ts": datetime.now().isoformat(timespec="milliseconds"),
                    "type": "request",
                    "method": request.method,
                    "url": url,
                    "headers": headers,
                    "body": body,
                }
            )
        except Exception as e:  # never let a listener crash the page
            self.records.append({"type": "error", "on": "request", "error": str(e)})

    def _on_response(self, response):
        try:
            url = response.url
            if _SKIP_URL.search(url):
                return
            rec = {
                "ts": datetime.now().isoformat(timespec="milliseconds"),
                "type": "response",
                "method": response.request.method,
                "url": url,
                "status": response.status,
                "content_type": response.headers.get("content-type", ""),
            }
            try:
                ct = rec["content_type"]
                if "json" in ct or "text/plain" in ct or "text/html" in ct:
                    full = response.text()
                    hints = _extract_body_hints(full)  # FULL body — stored bodies get truncated
                    if hints["band_fields"] or hints["token_fields"]:
                        self.records.append({
                            "ts": rec["ts"],
                            "type": "body-hints",
                            "method": rec["method"],
                            "url": url.split("?")[0],
                            **hints,
                        })
                    rec["body"] = _truncate(_redact_body(full))
            except Exception as e:
                rec["body_error"] = str(e)
            self.records.append(rec)
        except Exception as e:
            self.records.append({"type": "error", "on": "response", "error": str(e)})

    def _on_failed(self, request):
        try:
            url = request.url
            if _SKIP_URL.search(url):
                return
            self.records.append(
                {
                    "ts": datetime.now().isoformat(timespec="milliseconds"),
                    "type": "requestfailed",
                    "method": request.method,
                    "url": url,
                    "failure": request.failure,
                }
            )
        except Exception:
            pass

    def _on_websocket(self, ws):
        """Log WS URL and a few frames per direction — orders may travel here."""
        try:
            if id(ws) in self._seen_ws:  # page + context double-registration
                return
            self._seen_ws.add(id(ws))
            self.records.append(
                {
                    "ts": datetime.now().isoformat(timespec="milliseconds"),
                    "type": "ws-open",
                    "url": ws.url,
                }
            )
            counter = {"sent": 0, "recv": 0}

            def on_frame(direction, payload):
                if counter[direction] >= 5:
                    return
                counter[direction] += 1
                self.records.append(
                    {
                        "ts": datetime.now().isoformat(timespec="milliseconds"),
                        "type": f"ws-{direction}",
                        "url": ws.url,
                        "payload": _truncate(payload)[:4000],
                    }
                )

            ws.on("framesent", lambda p: on_frame("sent", p))
            ws.on("framereceived", lambda p: on_frame("recv", p))
        except Exception:
            pass

    def dump(self, path):
        with open(path, "w", encoding="utf-8") as f:
            for rec in self.records:
                f.write(json.dumps(rec, ensure_ascii=False) + "\n")


# ── Safe submit gate (three layers) ─────────────────────
# Layer 2: in-page wrappers. Runs at ARM time; logs mutating payloads through
# the console bridge and swallows them, so nothing reaches fetch/XHR/WS.send.
_GATE_PAGE_JS = """
(() => {
  if (window.__asaGate) return;
  window.__asaGate = true;
  const MARK = __ASA_GATE_MARKER__;
  const MUT = ["POST", "PUT", "PATCH", "DELETE"];
  const log = (obj) => { try { console.log(MARK + JSON.stringify(obj)); } catch (e) {} };

  const origFetch = window.fetch;
  window.fetch = function(input, init) {
    try {
      const method = ((init && init.method) || (input && input.method) || "GET").toUpperCase();
      const url = (typeof input === "string") ? input : ((input && input.url) || String(input));
      const body = (init && init.body) ? String(init.body) : null;
      if (MUT.indexOf(method) >= 0) {
        log({via: "fetch", method: method, url: url, body: body});
        return Promise.reject(new Error("BLOCKED-BY-ASA-CAPTURE-GATE"));
      }
    } catch (e) {}
    return origFetch.apply(this, arguments);
  };

  const origOpen = XMLHttpRequest.prototype.open;
  const origSend = XMLHttpRequest.prototype.send;
  XMLHttpRequest.prototype.open = function(method, url) {
    try { this.__asaMethod = (method || "GET").toUpperCase(); this.__asaUrl = url; } catch (e) {}
    return origOpen.apply(this, arguments);
  };
  XMLHttpRequest.prototype.send = function(body) {
    try {
      if (MUT.indexOf(this.__asaMethod) >= 0) {
        log({via: "xhr", method: this.__asaMethod, url: this.__asaUrl,
             body: body ? String(body) : null});
        return;  // swallow — the request never leaves the page
      }
    } catch (e) {}
    return origSend.apply(this, arguments);
  };

  const origWsSend = WebSocket.prototype.send;
  WebSocket.prototype.send = function(data) {
    try {
      log({via: "websocket-send", url: this.url, body: String(data).slice(0, 2000)});
    } catch (e) {}
    // swallow every frame while the gate is armed (orders, heartbeats, all).
  };
})();
""".replace("__ASA_GATE_MARKER__", json.dumps(GATE_CONSOLE_MARKER))


class SafeSubmitGate:
    """
    Armed right before the buy click; stays armed until the browser closes.
    While armed, every mutating request is captured in full and blocked — the
    broker never receives anything. GETs pass through untouched.
    """

    def __init__(self, context):
        self.context = context
        self.armed = False
        self.captured: list[dict] = []  # layer 1: HTTP routing
        self.in_page: list[dict] = []  # layer 2: fetch/XHR/WS.send swallows

    # ── layer 1 ──────────────────────────────────────────
    def _handler(self, route):
        req = route.request
        if not self.armed:
            try:
                route.continue_()
            except Exception:
                pass
            return
        if req.method in MUTATING:
            try:
                headers = {k: _redact_value(k, v) for k, v in req.headers.items()}
                body = req.post_data
                red = _truncate(_redact_body(body))
                self.captured.append(
                    {
                        "ts": datetime.now().isoformat(timespec="milliseconds"),
                        "via": "route",
                        "url": req.url,
                        "method": req.method,
                        "headers": headers,
                        "body": red,
                    }
                )
                preview = (red or "")[:200]
                print(f"🚧 GATE: captured + aborted {req.method} {req.url}"
                      + (f"\n     body: {preview}" if preview else ""), flush=True)
            except Exception as e:
                self.captured.append({"error": str(e), "ts": datetime.now().isoformat()})
            finally:
                try:
                    route.abort("blocked by asa capture gate")
                except Exception:
                    pass
        else:
            try:
                route.continue_()
            except Exception:
                pass

    # ── layer 2 bridge ───────────────────────────────────
    def handle_console(self, msg):
        """Receives in-page gate captures sent through console.log markers."""
        try:
            text = msg.text
            if text.startswith(GATE_CONSOLE_MARKER):
                entry = json.loads(text[len(GATE_CONSOLE_MARKER):])
                entry["ts"] = datetime.now().isoformat(timespec="milliseconds")
                if "body" in entry:
                    entry["body"] = _truncate(_redact_body(entry.get("body")))
                self.in_page.append(entry)
                preview = (entry.get("body") or "")[:200]
                print(
                    f"🚧 GATE: in-page swallowed {entry.get('via', '?')} "
                    f"{entry.get('method', '')} {entry.get('url', '')}"
                    + (f"\n     body: {preview}" if preview else ""),
                    flush=True,
                )
        except Exception:
            pass

    def install_page_patches(self, page):
        try:
            page.evaluate(_GATE_PAGE_JS)
        except Exception as e:
            print(f"⚠️ in-page patch failed ({e}) — HTTP routing layer still active", flush=True)

    def arm(self):
        self.armed = True
        # Layer 1 is registered ONLY here. Before the buy click the browser
        # runs completely un-intercepted — a catch-all route from startup can
        # stall SPA boot (the recorder's passive listeners still log all
        # traffic from the very first navigation).
        try:
            self.context.route("**/*", self._handler)
        except Exception:
            pass
        try:
            for page in self.context.pages:
                self.install_page_patches(page)
        except Exception:
            pass
        # ── layer 3: refuse new WebSocket upgrades while armed ──
        def _kill_ws(ws):
            try:
                ws.close()
            except Exception:
                pass

        try:
            self.context.route_ws("**/*", _kill_ws)
        except Exception:
            pass  # older Playwright: layers 1+2 still cover the gap

    def disarm(self):
        self.armed = False


# ── Report generation ───────────────────────────────────
def _mask_url_query(url: str) -> str:
    return re.sub(r"([?&])(token|access|code|apikey)[^=&]*=[^&]*", r"\1σ=<masked>", url, flags=re.I)


def _endpoint_template(url: str) -> str:
    """Normalize a URL to `host/path-template` (query stripped, ids masked)."""
    m = re.search(r"https?://([^/]+)(/[^?]*)?", url)
    if not m:
        # non-http(s) URLs (chrome://, data:, ...) — must never crash the report
        return (url.split("?")[0] or url)[:150]
    host = m.group(1)
    path = (m.group(2) or "/").split("?")[0]
    path = re.sub(r"/[0-9a-fA-F-]{8,}(/|$)", r"/{id}\1", path)
    path = re.sub(r"/\d+(/|$)", r"/{n}\1", path)
    return f"{host}{path}"


def generate_report(records: list[dict], gate: list[dict], in_page: list[dict], out_path: str):
    reqs = [r for r in records if r.get("type") == "request"]
    resps = [r for r in records if r.get("type") == "response"]
    wsupen = [r for r in records if r.get("type") == "ws-open"]
    wsframes = [r for r in records if str(r.get("type", "")).startswith("ws-") and r.get("type") != "ws-open"]

    lines = ["# AsaTrader (Agah) API Capture Report", ""]
    lines.append(f"_Generated: {datetime.now().isoformat()} — zero-submit run; every mutating request after the gate was armed was blocked in-browser._")
    lines.append("")
    lines.append("Secrets are redacted: auth headers show prefix+length only; password/user/otp/captcha fields are masked.")
    lines.append("")

    # 1. Auth shape
    lines.append("## Auth / session shape")
    distinct_auth = sorted({r["headers"]["authorization"] for r in reqs if "authorization" in r["headers"]})
    cookie_count = sum(1 for r in reqs if "cookie" in r["headers"])
    if distinct_auth:
        lines.append(f"- Authorization header values captured (redacted): {len(distinct_auth)}")
        for d in distinct_auth[:8]:
            lines.append(f"  - `{d}`")
    else:
        lines.append("- No Authorization header seen (session may be cookie-based)")
    lines.append(f"- Requests carrying a Cookie header: {cookie_count}")
    lines.append("")

    # 2. Gate captures — the submit request(s), blocked
    lines.append("## SafeSubmitGate captures — HTTP layer (all aborted, nothing reached the broker)")
    real = [c for c in gate if c.get("method")]
    if real:
        for c in real:
            lines.append(f"### {c['method']} {_mask_url_query(c['url'])}")
            lines.append("```http")
            for h in sorted(c.get("headers", {})):
                lines.append(f"{h}: {c['headers'][h]}")
            lines.append("```")
            lines.append("```json")
            lines.append(c.get("body") or "(empty body)")
            lines.append("```")
    else:
        lines.append("- No HTTP-layer mutating request was intercepted.")
    lines.append("")

    # 3. In-page swallows (fetch/XHR/WS.send)
    lines.append("## SafeSubmitGate captures — in-page layer (fetch / XHR / WebSocket.send swallowed)")
    if in_page:
        for c in in_page:
            lines.append(f"- via `{c.get('via')}`: `{c.get('method', '')}` `{_mask_url_query(str(c.get('url', '')))}`")
            if c.get("body"):
                lines.append(f"  - body: `{str(c['body'])[:400]}`")
    else:
        lines.append("- Nothing was swallowed in-page.")
    lines.append("")

    # 4. WebSockets
    lines.append("## WebSocket connections")
    if wsupen:
        for r in wsupen:
            lines.append(f"- `{r['url']}`")
        lines.append(f"- frames sampled: {len(wsframes)}")
    else:
        lines.append("- No WebSocket observed (order flow is plain HTTP — good)")
    lines.append("")

    # 5. All mutating requests seen (pre-gate too, e.g. login)
    lines.append("## Every mutating request seen (including pre-gate, e.g. login)")
    posts = [r for r in reqs if r["method"] in MUTATING]
    for r in posts:
        lines.append(f"- `{r['ts']}` {r['method']} `{_mask_url_query(r['url'])}`")
        if r.get("body"):
            lines.append(f"  - body: `{r['body'][:300]}`")
    if not posts:
        lines.append("- none")
    lines.append("")

    # 6. Endpoint templates
    lines.append("## Endpoint templates (non-asset)")
    lines.append("")
    lines.append("| Host + path template | Methods | Calls |")
    lines.append("|---|---|---|")
    templates: dict[str, list[str]] = {}
    for r in reqs:
        templates.setdefault(_endpoint_template(r["url"]), []).append(r["method"])
    for t in sorted(templates):
        methods = sorted(set(templates[t]))
        lines.append(f"| `{t}` | {','.join(methods)} | {len(templates[t])} |")
    lines.append("")

    # 7. Search / order candidates
    lines.append("## Order / search / symbol candidates (URL or body)")
    for r in reqs:
        u = r["url"]
        b = r.get("body") or ""
        if re.search(r"order|search|suggestion|symbol|lookup|instrument|portfolio", u, re.I) or (
            r["method"] in MUTATING and re.search(r"order|symbol|search|price", b, re.I)
        ):
            lines.append(f"- {r['method']} `{_mask_url_query(u)}`")
            if b:
                lines.append(f"  - body: `{b[:200]}`")
    lines.append("")

    # 8. JSON response samples
    lines.append("## JSON response samples (≤1.5k shown)")
    seen = set()
    shown = 0
    for r in resps:
        key = _endpoint_template(r["url"])
        if key in seen or not r.get("body") or r.get("body_error"):
            continue
        if "json" not in r.get("content_type", ""):
            continue
        seen.add(key)
        if shown >= 30:
            lines.append("_…truncated: too many samples_")
            break
        shown += 1
        lines.append(f"### {r.get('status', '?')} `{_mask_url_query(r['url'])}`")
        lines.append("```json")
        lines.append((r.get("body") or "")[:1500])
        lines.append("```")
        lines.append("")

    Path(out_path).write_text("\n".join(lines), encoding="utf-8")


# ── HAR fallback (zero-automation) ──────────────────────
def records_from_har(har_path) -> list[dict]:
    """
    Convert a DevTools HAR export into TrafficRecorder-style records.

    The zero-automation fallback: when the SPA will not load inside the
    automated browser, capture in your NORMAL browser with DevTools request
    blocking enabled (see docs/asa-capture_FA.md), export the HAR, and feed
    it here. The same redaction rules apply — secrets never reach the report.
    """
    data = json.loads(Path(har_path).read_text(encoding="utf-8"))
    records: list[dict] = []
    for e in data.get("log", {}).get("entries", []):
        req = e.get("request") or {}
        resp = e.get("response") or {}
        url = req.get("url", "")
        if not url or _SKIP_URL.search(url):
            continue
        headers = {
            h.get("name", ""): _redact_value(h.get("name", ""), h.get("value", ""))
            for h in req.get("headers", [])
        }
        post = (req.get("postData") or {}).get("text")
        records.append(
            {
                "ts": e.get("startedDateTime", ""),
                "type": "request",
                "method": req.get("method", "GET"),
                "url": url,
                "headers": headers,
                "body": _truncate(_redact_body(post)),
            }
        )
        content = resp.get("content") or {}
        body = content.get("text")
        mime = content.get("mimeType", "")
        records.append(
            {
                "ts": e.get("startedDateTime", ""),
                "type": "response",
                "method": req.get("method", "GET"),
                "url": url,
                "status": resp.get("status", 0),
                "content_type": mime,
                "body": _truncate(_redact_body(body)) if body and ("json" in mime or "text" in mime) else None,
            }
        )
    return records


# ── Orchestration ───────────────────────────────────────
def _first_fillable(page, selectors):
    for sel in selectors:
        try:
            loc = page.locator(sel).first
            if loc.count() > 0:
                return loc
        except Exception:
            continue
    return None


def _try_prefill(page, logger):
    user = os.getenv("AGAH_USER", "")
    password = os.getenv("AGAH_PASS", "")
    if not user and not password:
        logger.info("AGAH_USER/AGAH_PASS not set — you will type credentials by hand.")
        return
    try:
        u = _first_fillable(page, locators_asa.LOGIN_USER_INPUT)
        p = _first_fillable(page, locators_asa.LOGIN_PASS_INPUT)
        if u is not None and user:
            u.fill(user, timeout=2000)
        if p is not None and password:
            p.fill(password, timeout=2000)
        logger.info("Login form pre-filled (captcha is still yours to solve).")
    except Exception as e:
        logger.warning("Pre-fill skipped: %s", e)


def main(argv=None):
    import logging

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    logger = logging.getLogger("asa-capture")

    parser = argparse.ArgumentParser(description="AsaTrader (Agah) endpoint capture — safe, zero-submit")
    parser.add_argument("--url", default="https://online.agah.com/", help="AsaTrader entry URL")
    parser.add_argument("--out-dir", default="artifacts", help="output directory for capture files")
    parser.add_argument("--profile", default="chrome-profiles/asa",
                        help="Chrome profile dir (session reuse between runs)")
    parser.add_argument("--no-prefill", action="store_true", help="never pre-fill AGAH_USER/AGAH_PASS")
    parser.add_argument("--parse-har", default="",
                        help="HAR fallback: convert a DevTools HAR export into the report "
                             "(no browser is opened; see docs/asa-capture_FA.md)")
    parser.add_argument("--symbol", default="the symbol you usually buy",
                        help="only used in the prompts, to remind you what to open")
    args = parser.parse_args(argv)

    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    Path(args.profile).mkdir(parents=True, exist_ok=True)

    ts = datetime.now().strftime("%Y%m%d-%H%M%S")
    ndjson_path = out_dir / f"asa-network-{ts}.ndjson"
    gate_path = out_dir / f"asa-gate-{ts}.ndjson"
    report_path = out_dir / "asa-api-report.md"
    shot_path = out_dir / f"asa-after-gate-{ts}.png"

    if args.parse_har:
        try:
            records = records_from_har(args.parse_har)
        except Exception as e:
            logger.error("cannot read HAR %s: %s", args.parse_har, e)
            return 2
        har_ndjson = out_dir / f"asa-network-har-{ts}.ndjson"
        with open(har_ndjson, "w", encoding="utf-8") as f:
            for rec in records:
                f.write(json.dumps(rec, ensure_ascii=False) + "\n")
        generate_report(records, [], [], str(report_path))
        logger.info("HAR converted: %d records → %s", len(records), har_ndjson)
        logger.info("Report → %s", report_path)
        logger.info(
            "Note: gate sections are empty in HAR mode — the buy request you "
            "blocked via DevTools appears under 'Every mutating request seen'."
        )
        return 0

    from playwright.sync_api import sync_playwright

    logger.info("=" * 60)
    logger.info("AsaTrader endpoint capture — the BUY click will be GATED/BLOCKED")
    logger.info("Nothing you click can place a real order. Ctrl+C aborts safely.")
    logger.info("=" * 60)

    with sync_playwright() as p:
        launch_kwargs = dict(
            user_data_dir=str(Path(args.profile)),
            channel="chrome",
            headless=False,
            viewport={"width": 1600, "height": 1000},
            locale="fa-IR",
            args=[
                "--no-first-run",
                "--no-default-browser-check",
                "--disable-dev-shm-usage",
                "--disable-gpu",
                "--disable-blink-features=AutomationControlled",
            ],
            ignore_default_args=["--enable-automation"],
            chromium_sandbox=True,
        )
        try:
            context = p.chromium.launch_persistent_context(**launch_kwargs)
        except Exception as e:
            logger.warning("launch with sandbox failed (%s) — retrying without", e)
            launch_kwargs["chromium_sandbox"] = False
            context = p.chromium.launch_persistent_context(**launch_kwargs)
        recorder = TrafficRecorder()
        gate = SafeSubmitGate(context)
        # NOTE: the gate's route registers at arm() time, not here — see
        # SafeSubmitGate.arm. Until then the browser is fully un-intercepted.

        def attach_page(pg):
            recorder.attach(pg)
            pg.on("console", gate.handle_console)

        for pg in list(context.pages):
            attach_page(pg)
        context.on("page", attach_page)

        page = context.pages[0] if context.pages else context.new_page()
        try:
            page.goto(args.url, wait_until="domcontentloaded", timeout=45000)
        except Exception as e:
            logger.warning("goto: %s (continuing — the window is open)", e)

        # If the SPA loader hangs (anti-bot / first-run), reload once.
        try:
            page.wait_for_timeout(12000)
            body_text = (page.locator("body").inner_text(timeout=3000) or "").strip()
            if len(body_text) < 120 and "بارگذاری" in body_text:
                logger.info("Still on the loading screen — reloading once ...")
                page.reload(wait_until="domcontentloaded", timeout=45000)
        except Exception:
            pass

        if not args.no_prefill:
            _try_prefill(page, logger)

        input(
            "\nSTEP 1 — Log in inside the opened browser window "
            "(captcha / SMS code are yours to type).\n"
            "      If the profile is reused, you may already be logged in.\n"
            "      If the page is stuck on the loading screen: press Ctrl+F5 once,\n"
            "      or close and re-run with --url https://online.agah.com/login\n"
            "      (last resort: the HAR path in docs/asa-capture_FA.md).\n"
            "      Press Enter here when the trading dashboard is visible ... "
        )

        input(
            f"\nSTEP 2 — In the browser: open the BUY ticket for [{args.symbol}] "
            "and fill price + quantity.\n"
            "      Do NOT click the buy button yet.\n"
            "      Press Enter here to ARM the safety gate ... "
        )
        gate.arm()
        print(
            "\nSTEP 3 — Gate ARMED (3 layers). Now click BUY in the browser "
            "(one click is enough).\n"
            "      Watch for '🚧 GATE: captured + aborted ...' lines here — that\n"
            "      line IS the order request we wanted (it never left the browser).\n"
            "      Optionally also open the Orders / Portfolio pages (reads are\n"
            "      logged; any write stays blocked).",
            flush=True,
        )
        input("      Press Enter here when you are done browsing ... ")

        # ── Flush queued Playwright events before reading the logs ──
        # The sync API dispatches page events only during Playwright calls;
        # everything that happened while we sat on input() (the whole gated
        # window!) arrives on the next call. Without this flush, the dumps
        # below would miss the buy-click captures entirely.
        try:
            page.wait_for_timeout(400)
            page.wait_for_timeout(400)
        except Exception:
            pass

        # ── Dump everything ──
        recorder.dump(ndjson_path)
        with open(gate_path, "w", encoding="utf-8") as f:
            for c in gate.captured + gate.in_page:
                f.write(json.dumps(c, ensure_ascii=False) + "\n")
        generate_report(recorder.records, gate.captured, gate.in_page, report_path)
        try:
            page.screenshot(path=str(shot_path))
        except Exception:
            pass

        blocked = len(gate.captured) + len(gate.in_page)
        logger.info("Traffic records : %d → %s", len(recorder.records), ndjson_path)
        logger.info("Gate captures   : %d (all blocked) → %s", blocked, gate_path)
        logger.info("Report          : %s", report_path)
        if blocked == 0:
            logger.warning(
                "No mutating request was captured — the buy click may not have "
                "fired an order request. Re-run and click the buy button once."
            )
        print(
            "\nDone. The gate is STILL armed — you may keep browsing safely; "
            "every write stays blocked until you close the browser.\n"
            "Close the browser window (or Ctrl+C) to finish.",
            flush=True,
        )
        try:
            context.wait_for_event("close", timeout=0)  # 0 = wait until the user closes the browser
        except Exception:
            pass

    return 0


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    sys.exit(main())
