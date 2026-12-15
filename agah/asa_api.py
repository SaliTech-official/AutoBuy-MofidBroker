"""Agah / AsaTrader REST client — tseonlineapi.agah.com (captured live, zero-submit).

Every endpoint, header and payload in this module comes from gated live
captures on 2026-12-14 (see docs/asa-capture_FA.md): the browser's buy click
was intercepted in-page, so no test order ever reached the broker. The
captured order body, order-list response and cancel body are real.

Broker facts (captured 2026-12-14):
- Base: ``https://tseonlineapi.agah.com`` — pure Bearer API (no cookies).
- Auth headers on every call: ``authorization: Bearer <accessToken (JWE)>``,
  ``useridentifier: <data.userIdentifier>``, ``origin``/``referer`` =
  ``https://online.agah.com``.
- Response envelope: ``{"isSuccess": bool, "message": str, "errorCode": int,
  "data": ..., "problemDetail": ...}`` — a success carries ``errorCode == -1``.
- Order submit: ``POST /api/v1/order`` body (byte-faithful)::

    {"categoryId": "<fresh uuid4 per order>", "bankAccountId": 0,
     "disclosedQuantity": null, "nscId": "<ISIN>", "orderSide": 1,
     "price": <Rial>, "quantity": <int>, "validityType": 1,
     "minimumQuantity": null, "validityDate": null,
     "creationDate": "<UTC ISO-8601 with milliseconds, Z>"}

- Order list: ``GET /api/v1/order?query.startRow=0&query.endRow=25&
  query.pivotMode=false&decisionReportMode=1`` — rows carry ``id``,
  ``nscId``, ``initialPrice``, ``initialQuantity``, ``decisionStateTitle``
  (e.g. «فعال»), ``decisionStatusTitle``, ``decisionRemainingQuantity`` …
- Cancel: ``POST /api/v1/order/{orderId}/cancel`` body
  ``{"creationDate": "<same UTC stamp>"}``.
- Portfolio: ``GET /api/v1/portfolio?hideZeroAsset=true&isLastPrice=true&
  calculateByTotalNumberOfShare=false&showGuaranteeValue=false&
  applyRounding=false``.
- Today's trades: ``GET /api/v1/trades/today``.
- Config: ``GET /api/v1/app/config`` — ``timeBetweenSendOrder: 450`` (ms),
  ``orderRateLimitInterval: 100``, ``canBeDivideBuyOrder: true``. The
  submit throttle below honours the broker's own 450 ms rule.

NOT captured yet — documented, never guessed:
- The portfolio response body (the GET aborted at dump time):
  ``portfolio()`` returns the raw ``data``; the buying-power pre-check is
  therefore intentionally not implemented yet.
- Instrument search / price-band REST: the SPA gets bands over
  ``wss://npush*.agah.ir`` NATS (topic ``mdpThreshold.<ISIN>``) and the
  NATS-JWT source was not captured. Out-of-band prices are rejected by the
  OMS and surfaced with a clear error instead of a pre-check.
- The response body of ``POST /api/v1/order`` (it was never allowed to
  complete): ``submit_buy()`` returns the raw parsed JSON; always verify
  with ``order_appeared()``/``matching_order()`` afterwards.

This module is standalone by design (Agah work must not mix with the Mofid
code): it imports nothing from the Mofid modules.
"""

from __future__ import annotations

import json
import logging
import re
import threading
import time
import urllib.request
import uuid
from datetime import datetime, timezone

logger = logging.getLogger("asa-api")

# ── Captured constants ─────────────────────────────────────────────
API_BASE = "https://tseonlineapi.agah.com"
WEB_ORIGIN = "https://online.agah.com"
ORDER_PATH = "/api/v1/order"
SESSION_FILE = "asa-token.json"

# Captured app/config: timeBetweenSendOrder = 450 ms send-to-send.
SUBMIT_INTERVAL_FLOOR_S = 0.45

# Minimum buy = 500,000 Toman + commission (Agah rule) = 5,000,000 Rial.
# Rows should target a little above this — commission comes on top.
MIN_BUY_VALUE_RIAL = 5_000_000

# AsaTrader splits buy orders above 200,000 shares (canBeDivideBuyOrder).
# We refuse instead of silently splitting — one row = one order.
MAX_SINGLE_ORDER_QTY = 200_000

SIDE_BUY = 1
VALIDITY_TYPE_DAY = 1

_READ_TIMEOUT_MS = 15_000


# ── Errors ────────────────────────────────────────────────────────
class AsaApiError(RuntimeError):
    """Any transport / schema / broker-envelope failure."""


class AsaApiAuthError(AsaApiError):
    """401 / invalid token — re-login needed."""


# ── Transports (same contract as easy_api: (status, text)) ────────
class PlaywrightTransport:
    """Sends HTTP via Playwright's APIRequestContext (Chromium net stack)."""

    def __init__(self, api_request_context):
        self.ctx = api_request_context

    def request(self, *, method: str, url: str, headers: dict, json_body):
        try:
            if method == "GET":
                resp = self.ctx.get(url, headers=headers, timeout=_READ_TIMEOUT_MS)
            else:
                data = json.dumps(json_body) if json_body is not None else None
                resp = self.ctx.post(url, headers=headers, data=data, timeout=_READ_TIMEOUT_MS)
        except Exception as e:
            raise AsaApiError(f"{method} {url} transport error: {e.__class__.__name__}: {e}") from e
        return resp.status, resp.text()


class RequestsTransport:
    """Wraps a duck-typed requests.Session (no hard dependency)."""

    def __init__(self, session):
        self.session = session  # requests.Session

    def request(self, *, method: str, url: str, headers: dict, json_body, timeout=(5, 15)):
        try:
            kwargs = {"headers": headers, "timeout": timeout}
            if json_body is not None:
                kwargs["data"] = json.dumps(json_body)
            resp = self.session.request(method, url, **kwargs)
        except Exception as e:
            raise AsaApiError(f"{method} {url} transport error: {e.__class__.__name__}: {e}") from e
        return resp.status_code, resp.text


class UrllibTransport:
    """Stdlib-only transport — zero extra dependencies (CLI default)."""

    def request(self, *, method: str, url: str, headers: dict, json_body, timeout=(5, 15)):
        try:
            data = json.dumps(json_body).encode("utf-8") if json_body is not None else None
            req = urllib.request.Request(url, data=data, headers=headers, method=method)
            with urllib.request.urlopen(req, timeout=timeout[1]) as resp:
                return resp.status, resp.read().decode("utf-8", "replace")
        except urllib.error.HTTPError as e:  # non-2xx still has a body
            return e.code, (e.read() or b"").decode("utf-8", "replace")
        except Exception as e:
            raise AsaApiError(f"{method} {url} transport error: {e.__class__.__name__}: {e}") from e


class MockTransport:
    """Scripted responses for tests. routes maps (method, path_substring) → (status, text)."""

    def __init__(self, routes: dict, calls: list | None = None):
        self.routes = routes
        self.calls = calls if calls is not None else []

    def request(self, *, method: str, url: str, headers: dict, json_body):
        self.calls.append({"method": method, "url": url, "headers": headers, "json_body": json_body})
        for (m, frag), (status, text) in self.routes.items():
            if m == method and frag in url:
                if callable(text):
                    text = text()
                return status, text
        return 500, '{"error":"no route"}'


# ── Session cache (token + useridentifier) ────────────────────────
def save_session(session: dict, path: str = SESSION_FILE) -> None:
    """Persist {accessToken, refreshToken, userIdentifier} — chmod 600 best effort."""
    with open(path, "w", encoding="utf-8") as f:
        json.dump(session, f)
    try:
        import os

        os.chmod(path, 0o600)
    except OSError:  # Windows — best effort only
        pass


def load_session(path: str = SESSION_FILE) -> dict | None:
    try:
        with open(path, encoding="utf-8") as f:
            session = json.load(f)
    except (OSError, ValueError):
        return None
    if not isinstance(session, dict) or not session.get("accessToken"):
        return None
    return session


def watch_session(page) -> dict:
    """
    Register token-capture listeners on a live AsaTrader page and return a
    mutable dict filled asynchronously by page events.

    Register EARLY (before waiting on the UI): the sync Playwright API only
    dispatches queued events while Python is inside a Playwright call, so
    anything that fires before registration is lost. The login body is
    JS-encrypted client-side (captcha + deviceInfo + nonce), so we capture
    tokens instead of re-implementing the crypto.

    Captures the ``users/authenticate`` response (full token pair) and falls
    back to the ``authorization``/``useridentifier`` request headers of any
    tseonlineapi call (profile already logged in → accessToken only).
    """
    found: dict = {}

    def _on_response(resp):
        if "/api/v1/users/authenticate" not in resp.url:
            return
        try:
            data = resp.json()
            d = (data or {}).get("data") or {}
            if d.get("accessToken"):
                found["accessToken"] = d["accessToken"]
            if d.get("refreshToken"):
                found["refreshToken"] = d["refreshToken"]
            if d.get("accessToken2"):
                # The push-server (NATS) JWT — needed for mdpThreshold
                # price-band reads (asa_ws).
                found["accessToken2"] = d["accessToken2"]
            if d.get("userIdentifier"):
                found["userIdentifier"] = d["userIdentifier"]
        except Exception:  # noqa: BLE001 — never break the page over parsing
            pass

    def _on_request(req):
        if "tseonlineapi.agah.com" not in req.url:
            return
        auth = (req.headers or {}).get("authorization") or ""
        if auth.lower().startswith("bearer ") and "accessToken" not in found:
            found["accessToken"] = auth[7:].strip()
        uid = (req.headers or {}).get("useridentifier")
        if uid and "userIdentifier" not in found:
            found["userIdentifier"] = uid

    page.on("response", _on_response)
    page.on("request", _on_request)
    return found


def wait_session(found: dict, page, timeout: float = 30.0) -> dict:
    """
    Block until both tokens appear in `found`, then return the session dict.

    Pumps the sync-API event queue with ``page.wait_for_timeout()`` — a plain
    ``time.sleep()`` here would starve the dispatcher and the listeners would
    never fire (regression test: test_session_events_dispatch_only_when_pumped).
    """
    end = time.time() + timeout
    while time.time() < end:
        if found.get("accessToken") and found.get("userIdentifier"):
            out = {
                "accessToken": found["accessToken"],
                "refreshToken": found.get("refreshToken"),
                "userIdentifier": found["userIdentifier"],
            }
            if found.get("accessToken2"):
                out["accessToken2"] = found["accessToken2"]
            return out
        try:
            page.wait_for_timeout(250)
        except Exception as e:
            raise AsaApiError(f"Browser closed during session capture: {e}") from e
    raise AsaApiError(
        "No AsaTrader token captured from the page within "
        f"{timeout:.0f}s — is the dashboard logged in?"
    )


def extract_asa_session(page, timeout: float = 30.0) -> dict:
    """watch_session + wait_session in one call (see wait_session for why
    this must pump Playwright calls instead of sleeping)."""
    return wait_session(watch_session(page), page, timeout=timeout)


# ── Client ────────────────────────────────────────────────────────
class AsaApiClient:
    """
    One instance = one login session (accessToken + useridentifier) + one
    transport. All methods raise AsaApiError on failure so the orchestration
    layer can decide what to do; AsaApiAuthError specifically means re-login.
    """

    def __init__(
        self,
        token: str,
        useridentifier: str,
        transport,
        *,
        min_submit_interval: float = SUBMIT_INTERVAL_FLOOR_S,
        monotonic_fn=time.monotonic,
        sleep_fn=time.sleep,
    ):
        if not token:
            raise AsaApiError("Empty auth token.")
        if not useridentifier:
            raise AsaApiError("Empty useridentifier.")
        self.token = token.strip()
        self.useridentifier = useridentifier.strip()
        self.transport = transport
        self.base_url = API_BASE
        # Captured broker rule (app/config timeBetweenSendOrder): never two
        # order POSTs closer than this, send-to-send.
        self.min_submit_interval = max(0.0, float(min_submit_interval))
        self._monotonic = monotonic_fn
        self._sleep = sleep_fn
        self._last_submit_at: float | None = None

    # ── plumbing ─────────────────────────────────────────
    def _headers(self, *, content_type: bool = False) -> dict:
        """The captured header set (minus browser noise)."""
        h = {
            "authorization": f"Bearer {self.token}",
            "useridentifier": self.useridentifier,
            "accept": "application/json, text/plain, */*",
            "accept-language": "fa",
            "origin": WEB_ORIGIN,
            "referer": WEB_ORIGIN + "/",
        }
        if content_type:
            h["content-type"] = "application/json"
        return h

    def _request(self, method: str, path: str, *, json_body=None) -> dict | list:
        url = self.base_url + path
        headers = self._headers(content_type=json_body is not None and method != "GET")
        status, text = self.transport.request(method=method, url=url, headers=headers, json_body=json_body)
        if status == 401:
            raise AsaApiAuthError(f"{method} {path} → 401 Unauthorized (token expired?).")
        if not (200 <= status < 300):
            snippet = (text or "")[:150].replace("\n", " ")
            raise AsaApiError(f"{method} {path} → HTTP {status}: {snippet}")
        try:
            payload = json.loads(text)
        except ValueError as e:
            snippet = (text or "")[:150].replace("\n", " ")
            raise AsaApiError(f"{method} {path} → non-JSON body: {snippet}") from e
        return self._unwrap(method, path, payload)

    @staticmethod
    def _unwrap(method: str, path: str, payload):
        """Envelope: {isSuccess, message, errorCode, data, problemDetail}."""
        if isinstance(payload, dict) and "isSuccess" in payload:
            if not payload.get("isSuccess"):
                code = payload.get("errorCode")
                msg = payload.get("message") or ""
                detail = payload.get("problemDetail")
                raise AsaApiError(f"{method} {path} → broker error {code}: {msg} {detail or ''}".strip())
            return payload.get("data")
        return payload

    # ── account / market (reads) ─────────────────────────
    def config(self) -> dict:
        """GET /api/v1/app/config — includes the broker's own order cadence."""
        data = self._request("GET", "/api/v1/app/config")
        if not isinstance(data, dict):
            raise AsaApiError(f"app/config response is not an object: {str(data)[:120]}")
        return data

    def portfolio(self) -> dict | list:
        """GET /api/v1/portfolio?… (captured query exactly).

        The response schema is NOT captured yet (the live GET aborted at
        dump time) — returns raw ``data`` for inspection; no buying-power
        field is assumed.
        """
        q = (
            "?hideZeroAsset=true&isLastPrice=true"
            "&calculateByTotalNumberOfShare=false"
            "&showGuaranteeValue=false&applyRounding=false"
        )
        return self._request("GET", "/api/v1/portfolio" + q)

    def trades_today(self) -> dict | list:
        return self._request("GET", "/api/v1/trades/today")

    def push_nats(self) -> dict | list:
        """GET /api/v1/pusher/nats — the push-server credentials (READ-ONLY).

        Live capture showed this response carries the push ``privateKey``.
        The values are SECRET — never print them; asa_ws.extract_pusher_creds
        turns them into a safe shape report + signable credentials."""
        return self._request("GET", "/api/v1/pusher/nats")

    # ── portfolio helpers (schema captured 2026-12-15) ────
    @staticmethod
    def _portfolio_rows(data) -> list[dict]:
        """The portfolio payload is {"data": [rows…]} (same nesting as the
        orders list); also accept a bare list."""
        if isinstance(data, dict):
            rows = data.get("data")
            return rows if isinstance(rows, list) else []
        return data if isinstance(data, list) else []

    def portfolio_symbols(self) -> dict:
        """Map holding symbol name → instrumentNscid.

        Portfolio rows carry BOTH ``securityIsin`` (an internal variant, e.g.
        IRO1NOVN0005) and ``instrumentNscid`` (e.g. IRO1NOVN0001). Orders
        (POST /api/v1/order ``nscId``), the orders list and the WS market-data
        topics all use the ``instrumentNscid`` value — the standard ISIN you
        see on tsetmc. Never send ``securityIsin`` as nscId.
        """
        out = {}
        for row in self._portfolio_rows(self.portfolio()):
            if isinstance(row, dict):
                title = (row.get("securityTitle") or "").strip()
                nsc = row.get("instrumentNscid")
                if title and nsc:
                    out[title] = nsc
        return out

    def resolve_nscid(self, name: str) -> str:
        """Symbol name → instrumentNscid via the holdings list."""
        target = (name or "").strip()
        if not target:
            raise AsaApiError("Empty symbol name.")
        syms = self.portfolio_symbols()
        if target in syms:
            return syms[target]
        raise AsaApiError(
            f"Symbol {name!r} is not in the portfolio holdings — pass its ISIN "
            "(instrumentNscid, e.g. IRO1KSHJ0001) explicitly in the row."
        )

    # ── orders (reads) ───────────────────────────────────
    def list_orders(self, start_row: int = 0, end_row: int = 25) -> list[dict]:
        """GET /api/v1/order?query.startRow=…  — the captured orders query."""
        q = (
            f"?query.startRow={int(start_row)}&query.endRow={int(end_row)}"
            "&query.pivotMode=false&decisionReportMode=1"
        )
        data = self._request("GET", ORDER_PATH + q)
        rows = data.get("data") if isinstance(data, dict) else None
        if rows is None:
            raise AsaApiError(f"order list response missing data.data: {str(data)[:120]}")
        return rows

    def matching_order(self, *, isin: str, quantity: int, price: int) -> dict | None:
        """The first order row matching nscId + initialQuantity + initialPrice."""
        for row in self.list_orders():
            if str(row.get("nscId") or "") != str(isin):
                continue
            qty = row.get("initialQuantity")
            p = row.get("initialPrice")
            if (qty is None or int(qty) == int(quantity)) and (p is None or int(p) == int(price)):
                return row
        return None

    def order_appeared(
        self,
        *,
        isin: str,
        quantity: int,
        price: int,
        baseline: list[dict] | None = None,
    ) -> bool:
        """True if a matching row exists (and, given a baseline, count grew)."""
        orders = self.list_orders()
        base_len = len(baseline) if baseline is not None else 0
        if len(orders) <= base_len:
            return False
        return self.matching_order(isin=isin, quantity=quantity, price=price) is not None

    # ── order: submit ────────────────────────────────────
    @staticmethod
    def _creation_date(now: datetime | None = None) -> str:
        """UTC ISO-8601 with milliseconds + Z — the captured format."""
        n = now or datetime.now(timezone.utc)
        if n.tzinfo is None:
            n = n.replace(tzinfo=timezone.utc)
        return n.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")

    @staticmethod
    def validate_buy(*, isin: str, price: int, quantity: int) -> None:
        """Local fail-fast checks — Agah's own buy rules (not generic ones)."""
        if not re.fullmatch(r"IRO[0-9A-Z]{8}[0-9]", str(isin or "")):
            raise AsaApiError(
                f"nscId must look like an ISIN (e.g. IRO1KSHJ0001), got {isin!r}. "
                "For a Persian name use the SYMBOL field, or find the ISIN in the "
                "Agah watchlist / asa_api.py portfolio / tsetmc.com.")
        if price <= 0:
            raise AsaApiError(f"price must be > 0 (got {price}).")
        if quantity <= 0:
            raise AsaApiError(f"quantity must be > 0 (got {quantity}).")
        value = price * quantity
        if value < MIN_BUY_VALUE_RIAL:
            raise AsaApiError(
                f"Order value {value:,} Rial is under Agah's minimum "
                f"({MIN_BUY_VALUE_RIAL:,} Rial = 500,000 Toman + commission)."
            )
        if quantity > MAX_SINGLE_ORDER_QTY:
            raise AsaApiError(
                f"quantity {quantity:,} exceeds {MAX_SINGLE_ORDER_QTY:,} shares — "
                "AsaTrader splits such buys; split the row into smaller rows."
            )

    @classmethod
    def build_buy_payload(
        cls,
        *,
        isin: str,
        quantity: int,
        price: int,
        now: datetime | None = None,
    ) -> dict:
        """Byte-faithful clone of the captured POST /api/v1/order body."""
        cls.validate_buy(isin=isin, price=price, quantity=quantity)
        return {
            "categoryId": str(uuid.uuid4()),  # fresh per order (captured twice, differed)
            "bankAccountId": 0,
            "disclosedQuantity": None,
            "nscId": isin,
            "orderSide": SIDE_BUY,
            "price": price,
            "quantity": quantity,
            "validityType": VALIDITY_TYPE_DAY,
            "minimumQuantity": None,
            "validityDate": None,
            "creationDate": cls._creation_date(now),
        }

    def _wait_submit_slot(self, interval: float) -> float:
        """Sleep until `interval` seconds passed since the last submit
        (send-to-send, matching the broker's timeBetweenSendOrder rule)."""
        waited = 0.0
        if self._last_submit_at is not None and interval > 0:
            gap = self._monotonic() - self._last_submit_at
            if gap < interval:
                waited = interval - gap
                logger.debug("Order throttle: waiting %.0f ms before the next submit.", waited * 1000)
                self._sleep(waited)
        self._last_submit_at = self._monotonic()
        return waited

    def submit_buy(
        self,
        *,
        isin: str,
        quantity: int,
        price: int,
        now: datetime | None = None,
        min_interval: float | None = None,
    ) -> dict | list:
        """POST one buy order, honouring the broker's own 450 ms interval.

        NOTE: the submit *response* schema was never captured (the gated run
        blocked the request). Verify success with order_appeared()/matching_order().
        """
        interval = self.min_submit_interval
        if min_interval is not None:
            interval = max(float(min_interval), self.min_submit_interval)
        self._wait_submit_slot(interval)
        payload = self.build_buy_payload(isin=isin, quantity=quantity, price=price, now=now)
        logger.info("Submitting buy via API: %s", {k: v for k, v in payload.items() if k != "categoryId"})
        return self._request("POST", ORDER_PATH, json_body=payload)

    # ── order: cancel ────────────────────────────────────
    def cancel_order(self, order_id: int) -> dict | list:
        """POST /api/v1/order/{id}/cancel — captured body is just creationDate."""
        body = {"creationDate": self._creation_date()}
        return self._request("POST", f"{ORDER_PATH}/{int(order_id)}/cancel", json_body=body)


# ── CLI: read-only smoke + one-time login (never prints secrets) ──
def _redact(obj):
    if isinstance(obj, dict):
        out = {}
        for k, v in obj.items():
            if any(s in str(k).lower() for s in ("token", "password", "captcha", "authorization")):
                out[k] = "[redacted]"
            else:
                out[k] = _redact(v)
        return out
    if isinstance(obj, list):
        return [_redact(v) for v in obj]
    return obj


def _print_json(data) -> None:
    print(json.dumps(_redact(data), ensure_ascii=False, indent=2)[:8000])


def _band_rest(isin: str) -> int:
    """Read-only probe: the old-platform watch endpoint (cookie-auth).

    GET https://online.agah.com/Watch/GetInstrumentInfo?isin=... — a candidate
    REST source for the daily price band (seen in the ezmoney project's
    asa.py). Dumps status + body so the schema can be pinned. Never places
    orders; prints nothing secret."""
    from playwright.sync_api import sync_playwright

    url = f"{WEB_ORIGIN}/Watch/GetInstrumentInfo?isin={isin}"
    print(f"GET {url}  (read-only)")
    with sync_playwright() as pw:
        context = pw.chromium.launch_persistent_context(
            user_data_dir="chrome-profiles/asa", headless=False, viewport=None)
        try:
            resp = context.request.get(url, timeout=30_000)
            print(f"status: {resp.status}")
            body = resp.text()
            print(body[:4000] if body else "(empty body)")
        finally:
            try:
                context.close()
            except Exception:  # noqa: BLE001 — window may already be closed
                pass
    return 0


def main(argv: list[str] | None = None) -> int:
    import argparse

    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    p = argparse.ArgumentParser(description="AsaTrader (Agah) API — read-only smoke + one-time login.")
    p.add_argument("cmd", choices=["login", "config", "portfolio", "orders", "trades", "band", "band-rest"])
    p.add_argument("--session", default=SESSION_FILE, help="session cache file (default: asa-token.json)")
    p.add_argument("--isin", help="band: the symbol's ISIN (e.g. IRO1KSHJ0001)")
    p.add_argument("--seconds", type=float, default=5.0, help="band: how long to listen (default 5s)")
    p.add_argument("--fresh", action="store_true",
                   help="login: clear the saved browser session first and show the login form")
    args = p.parse_args(argv)

    if args.cmd == "login":
        from broker_asa import login_interactive  # local import — avoids a module cycle

        try:
            session = login_interactive(session_path=args.session, fresh=args.fresh)
        except Exception as e:  # noqa: BLE001 — friendly CLI errors
            print(f"Login failed: {e}")
            if "Executable doesn't exist" in str(e) or "playwright install" in str(e):
                print("Playwright browsers are missing — run once:  python -m playwright install chromium")
            return 1
        print(f"OK — session cached to {args.session} (keep this file private).")
        print(f"userIdentifier captured: {'yes' if session.get('userIdentifier') else 'NO'}")
        print(f"push token (accessToken2) captured: {'yes' if session.get('accessToken2') else 'NO'}")
        if not session.get("accessToken2"):
            print("Without accessToken2 the price-band (band) command cannot work —")
            print("run again with:  python agah/asa_api.py login --fresh")
        return 0

    if args.cmd == "band-rest":
        if not args.isin:
            print("band-rest needs --isin (e.g. --isin IRO1NOVN0001)")
            return 2
        return _band_rest(args.isin)

    session = load_session(args.session)
    if not session:
        print(f"No cached session in {args.session!r} — run:  python agah/asa_api.py login")
        return 2

    if args.cmd == "band":
        if not args.isin:
            print("band needs --isin (e.g. --isin IRO1KSHJ0001)")
            return 2
        import asa_ws

        client = AsaApiClient(session["accessToken"], session["userIdentifier"], UrllibTransport())
        try:
            pusher = client.push_nats()
        except AsaApiAuthError:
            print("Token expired — run:  python agah/asa_api.py login")
            return 3
        except AsaApiError as e:
            print(f"pusher/nats failed: {e}")
            return 1
        creds = asa_ws.extract_pusher_creds(pusher if isinstance(pusher, (dict, list)) else {})
        print("pusher/nats shape (names/kinds only — no secrets):")
        print(json.dumps(creds["shape"], ensure_ascii=False, indent=2)[:4000])
        print(f"creds: jwt={'yes' if creds['jwt'] else 'NO'} "
              f"nkey={'yes' if creds['nkey'] else 'no'} "
              f"seed={'yes' if creds['seed'] else 'NO'} "
              f"seed_unverified={creds['seed_unverified']}")
        if not creds["jwt"] and session.get("accessToken2"):
            creds["jwt"] = session["accessToken2"]
            print("note: no jwt in pusher/nats — trying accessToken2 as the CONNECT jwt.")
        try:
            dump = asa_ws.collect_signed(args.isin, creds, seconds=args.seconds)
        except asa_ws.AsaWsError as e:
            print(f"push error: {e}")
            return 1
        print(json.dumps(dump, ensure_ascii=False, indent=2)[:14000])
        raw = asa_ws.find_threshold_frame(dump.get("frames", []), args.isin)
        if raw is not None:
            parsed = asa_ws.parse_threshold(raw, args.isin)
            if parsed:
                print(f"PARSED BAND: low={parsed['low']} high={parsed['high']} ({parsed['how']})")
                print("  ← COMPARE WITH دیده‌بان — confirm before using --price ceiling!")
            else:
                print(f"BAND FRAME (layout unpinned — pin from this!): {raw[:200]!r}")
        else:
            print(f"No mdpThreshold.{args.isin} frame (market closed?) — auth OK, retry during hours.")
        return 0

    client = AsaApiClient(
        session["accessToken"], session["userIdentifier"], UrllibTransport()
    )
    try:
        if args.cmd == "config":
            data = client.config()
        elif args.cmd == "portfolio":
            data = client.portfolio()
        elif args.cmd == "orders":
            data = client.list_orders()
        else:
            data = client.trades_today()
    except AsaApiAuthError:
        print("Token expired — run:  python agah/asa_api.py login")
        return 3
    except AsaApiError as e:
        print(f"API error: {e}")
        return 1
    _print_json(data)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
