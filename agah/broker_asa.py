"""Agah broker orchestration (AsaTrader) — mirrors broker.py's contract
WITHOUT importing any Mofid module ("Agah work must not mix with Mofid code").

Mapping onto broker.py:
- ``login`` / ``login_interactive`` — browser-assisted login; captcha/OTP are
  typed by the operator (never automated). Tokens are captured from the live
  page (the request body is JS-encrypted client-side) and cached.
- ``get_broker_time`` — Tehran wall clock. Unlike Mofid there is no captured
  server-time endpoint; the orders API stamps rows with a local-time
  ``requestTime``, so the local Tehran clock is the clock the UI shows too.
- ``wait_until_broker_time`` — same semantics as broker.py: hard deadline,
  ``should_stop`` polled each iteration (Ctrl+C must feel instant), retry on
  transient clock read failure.
- ``is_order_accepted`` — FAILURE keywords first, deliberately: Persian
  negation is a prefix («ناموفق» contains «موفق»), and a success-first check
  reports rejected orders as accepted (the exact bug the Mofid review fixed).
- ``verify_order`` — the real post-buy confirm: the order row must appear in
  GET /api/v1/order (Agah's submit response body was never captured, so we
  never trust it for success).
"""

from __future__ import annotations

import logging
import os
import re
import time
from datetime import datetime, timedelta, time as dt_time

import asa_api
import locators_asa

logger = logging.getLogger("asa-broker")

# Tehran market hours: Sat–Thu 08:45–12:30.
MARKET_OPEN = dt_time(8, 45, 0)
MARKET_LATEST = dt_time(12, 30, 0)
CLOCK_DEADLINE_SECONDS = 3600
CLOCK_POLL_INTERVAL = 0.25


def _poll_interval(now: dt_time, target: dt_time) -> float:
    """Adaptive polling — coarse far from the target, fine near it, so the
    submit goes out as close to T as possible (submit speed is paramount)."""
    gap = (target.hour * 3600 + target.minute * 60 + target.second) - (
        now.hour * 3600 + now.minute * 60 + now.second
    )
    if gap > 10:
        return CLOCK_POLL_INTERVAL
    if gap > 1:
        return 0.05
    return 0.01

NO_NOTIFICATION = "(no notification found)"

# Agah-side accept/reject vocabulary (captured decisionStatusTitle is
# «ثبت شده در بورس», decisionStateTitle «فعال»). FAILURE first — see module doc.
SUCCESS_KEYWORDS = ["ثبت شده", "فعال", "پذیرفته", "انجام شد", "success", "accepted"]
FAILURE_KEYWORDS = [
    "خطا", "ناموفق", "رد شد", "رد شده", "خارج از بازه", "کمبود",
    "موجودی", "نامعتبر", "مجاز نیست", "بیش از", "rejected", "failed",
]


# ── Login (browser-assisted; captcha typed by the operator) ────────
def _fill_first(page, selectors, value: str) -> bool:
    for sel in selectors:
        try:
            loc = page.locator(sel).first
            if loc.count():
                loc.fill(value)
                return True
        except Exception:  # noqa: BLE001 — try the next candidate
            continue
    return False


def _clear_browser_session(context, page) -> None:
    """Make AsaTrader forget this browser profile: cookies + web storage.

    A profile that is still logged in restores its session silently, and that
    restore never carries accessToken2 (the push JWT needed for the
    mdpThreshold price band) — only a real credential login does. Clearing
    forces the login form back."""
    try:
        context.clear_cookies()
    except Exception:  # noqa: BLE001 — clearing is best-effort
        pass
    for storage in ("localStorage", "sessionStorage"):
        try:
            page.evaluate("s => { try { window[s].clear(); } catch (e) {} }", storage)
        except Exception:  # noqa: BLE001 — page may be mid-navigation
            pass


def login(page, session_path: str = asa_api.SESSION_FILE, found: dict | None = None) -> dict:
    """Fill optional AGAH_USER/AGAH_PASS, wait for the operator to finish
    login (captcha/SMS), then capture and cache the session tokens.

    `found` lets a caller reuse a harvester registered earlier (login_interactive
    probes the restored session first) — the authenticate response may already
    have fired, and a fresh watcher would miss it."""
    # Register the harvester BEFORE any waiting: the authenticate response
    # fires while wait_for_url is inside Playwright and would be missed.
    if found is None:
        found = asa_api.watch_session(page)
    user = os.environ.get("AGAH_USER", "").strip()
    password = os.environ.get("AGAH_PASS", "").strip()
    if user and password:
        filled_u = _fill_first(page, locators_asa.LOGIN_USER_INPUT, user)
        filled_p = _fill_first(page, locators_asa.LOGIN_PASS_INPUT, password)
        logger.info("Credentials from AGAH_USER/AGAH_PASS filled (user: %s, pass: %s).", filled_u, filled_p)
    else:
        logger.info("AGAH_USER/AGAH_PASS not set — the operator types credentials by hand.")
    logger.info("Waiting for the dashboard (URL containing %r) …", locators_asa.LOGIN_SUCCESS_URL_HINT)
    page.wait_for_url(re.compile(re.escape(locators_asa.LOGIN_SUCCESS_URL_HINT)), timeout=180_000)
    # Already-logged-in profiles never call users/authenticate — force one
    # authed navigation so the harvester sees the token headers.
    try:
        page.goto(asa_api.WEB_ORIGIN + "/auth/portfolio/asset", wait_until="domcontentloaded")
    except Exception:  # noqa: BLE001 — capture may still succeed
        pass
    session = asa_api.wait_session(found, page, timeout=30.0)
    asa_api.save_session(session, session_path)
    logger.info("Session captured and cached to %s.", session_path)
    return session


# Push-token (accessToken2) may lag the header fallback slightly before we
# conclude the silent restore is token2-less. Tests shrink this to ~0.
_TOKEN2_GRACE_S = 3.0


def login_interactive(session_path: str = asa_api.SESSION_FILE, fresh: bool = False) -> dict:
    """Launch a persistent AsaTrader Chrome (chrome-profiles/asa), let the
    operator log in once, cache tokens, close. Later runs need no browser.

    A profile that is still logged in restores its session silently — and that
    restore never carries accessToken2 (only a real credential login does).
    So: probe the restored session briefly; if the push token is missing (or
    fresh=True), clear the session so the login form appears and a real login
    happens."""
    from playwright.sync_api import sync_playwright

    with sync_playwright() as pw:
        context = pw.chromium.launch_persistent_context(
            user_data_dir="chrome-profiles/asa",
            headless=False,
            viewport=None,
        )
        page = context.pages[0] if context.pages else context.new_page()
        found = asa_api.watch_session(page)  # BEFORE goto — the SPA's restore/authenticate fires on load
        try:
            page.goto(asa_api.WEB_ORIGIN + "/login", wait_until="domcontentloaded")
            if fresh:
                _clear_browser_session(context, page)
                page.goto(asa_api.WEB_ORIGIN + "/login", wait_until="domcontentloaded")
            else:
                try:
                    asa_api.wait_session(found, page, timeout=8.0)
                except asa_api.AsaApiError:
                    pass
                deadline = time.time() + _TOKEN2_GRACE_S
                while time.time() < deadline and not found.get("accessToken2"):
                    page.wait_for_timeout(250)
                if not found.get("accessToken2"):
                    logger.info(
                        "Restored session has no push token (accessToken2) — "
                        "clearing it so you can log in again by hand."
                    )
                    _clear_browser_session(context, page)
                    page.goto(asa_api.WEB_ORIGIN + "/login", wait_until="domcontentloaded")
            return login(page, session_path=session_path, found=found)
        finally:
            try:
                context.close()
            except Exception:  # noqa: BLE001 — window may already be closed
                pass


# ── Broker clock ──────────────────────────────────────────────────
def get_broker_time() -> dt_time:
    """Tehran wall clock (no broker server-time endpoint was captured)."""
    return datetime.now().time()


def wait_until_broker_time(
    target: dt_time,
    now_fn=None,
    should_stop=None,
    *,
    sleep_fn=time.sleep,
    now_datetime_fn=datetime.now,
) -> dt_time | None:
    """Wait until the clock shows >= target (and <= MARKET_LATEST).

    Mirrors broker.wait_until_broker_time semantics: raises TimeoutError past
    the deadline, returns None when `should_stop` asks to abort (Ctrl+C),
    retries transient clock read failures. `now_fn` injectable for tests.
    """
    if now_fn is None:
        now_fn = get_broker_time

    def stop_requested() -> bool:
        return bool(should_stop and should_stop())

    deadline = now_datetime_fn() + timedelta(seconds=CLOCK_DEADLINE_SECONDS)
    logger.info(
        "Waiting for broker clock >= %s (deadline: %s)",
        target.strftime("%H:%M:%S"),
        deadline.strftime("%H:%M:%S"),
    )

    try:
        now_fn()
    except Exception as e:
        raise TimeoutError(f"Cannot read broker clock: {e}") from e

    while True:
        if stop_requested():
            logger.info("Stop requested — leaving the clock wait before %s.", target.strftime("%H:%M:%S"))
            return None

        if now_datetime_fn() > deadline:
            raise TimeoutError(
                f"Broker time {target} not reached within {CLOCK_DEADLINE_SECONDS}s deadline. "
                "Market may be closed or the clock is stale."
            )

        try:
            now = now_fn()
        except Exception as e:  # noqa: BLE001 — transient read failure
            if stop_requested():
                logger.info("Stop requested — leaving the clock wait.")
                return None
            logger.warning("Clock read failed (%s), retrying...", e)
            sleep_fn(CLOCK_POLL_INTERVAL)
            continue

        # NOTE: deliberately no MARKET_OPEN check — the buy target sits just
        # BEFORE the open (e.g. 08:44:58), like broker.py's condition.
        if now >= target and now <= MARKET_LATEST:
            logger.info("Target time reached: %s", now.strftime("%H:%M:%S"))
            return now

        sleep_fn(_poll_interval(now, target))


# ── Order acceptance ──────────────────────────────────────────────
def is_order_accepted(broker_message: str) -> bool:
    """Classify a broker message. FAILURE keywords win over success ones —
    «ناموفق» (unsuccessful) contains «موفق», so success-first is a bug."""
    msg = (broker_message or "").lower()
    if not broker_message or NO_NOTIFICATION in msg:
        return False
    if any(kw in msg for kw in FAILURE_KEYWORDS):
        return False
    if any(kw in msg for kw in SUCCESS_KEYWORDS):
        return True
    logger.info("Unclassified broker message: %r", broker_message)
    return False


# ── Post-buy verification (the only success signal we trust) ───────
def verify_order(
    client: asa_api.AsaApiClient,
    *,
    isin: str,
    quantity: int,
    price: int,
    baseline: list[dict] | None = None,
    attempts: int = 5,
    delay: float = 1.0,
    sleep_fn=time.sleep,
) -> dict | None:
    """Poll GET /api/v1/order until our row shows up; return the row or None.

    Matches on nscId + initialQuantity + initialPrice (and, with a baseline,
    requires the row count to have grown). Never claims success on missing
    data — None is the safe answer.
    """
    for attempt in range(1, attempts + 1):
        try:
            orders = client.list_orders()
        except asa_api.AsaApiError as e:
            logger.warning("verify_order attempt %d/%d: %s", attempt, attempts, e)
            sleep_fn(delay)
            continue
        base_len = len(baseline) if baseline is not None else 0
        if len(orders) > base_len:
            row = client.matching_order(isin=isin, quantity=quantity, price=price)
            if row is not None:
                logger.info(
                    "Order verified in the orders list: id=%s state=%r status=%r",
                    row.get("id"), row.get("decisionStateTitle"), row.get("decisionStatusTitle"),
                )
                return row
        sleep_fn(delay)
    logger.warning("verify_order: no matching order row after %d attempts.", attempts)
    return None
