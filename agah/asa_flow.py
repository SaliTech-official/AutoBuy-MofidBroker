"""Agah buy flow — mirrors mofid/api_flow.py's role, standalone (never
imports any Mofid module).

One buy = prepare → submit → verify, with the Mofid-side safety rules kept:

- fail-fast local validation (Agah's own min-value / split rules);
- the order list baseline is taken BEFORE the submit, so verification can
  tell "our order" from leftovers;
- **never a blind re-submit.** If the submit raises (timeout, connection
  reset …) the order MAY have landed: we check the orders list first and
  only report failure when the row is genuinely absent. A duplicate buy is
  the worst possible failure mode.

The runner (asa_run.py) owns the clock wait and the pre-warm; this module
only executes and verifies one order as fast as possible.
"""

from __future__ import annotations

import logging
import re
import time

import asa_api
import asa_errors
import broker_asa

logger = logging.getLogger("asa-flow")


class AsaFlowError(RuntimeError):
    """The buy could not be completed (message is user-facing Persian)."""


def prepare_order(*, symbol: str | None, isin: str | None, price: int, quantity: int,
                  client: asa_api.AsaApiClient | None = None) -> dict:
    """Resolve + validate an order before the timed window.

    Returns {"isin", "price", "quantity"} — everything the submit needs,
    computed while there is still time to fix problems.
    """
    resolved = (isin or "").strip()
    if not resolved:
        if not (symbol or "").strip():
            raise AsaFlowError("ردیف سفارش باید ISIN یا SYMBOL داشته باشد.")
        if client is None:
            raise AsaFlowError(f"برای حل نماد {symbol!r} به کلاینت (session) نیاز است.")
        resolved = client.resolve_nscid(symbol.strip())
    elif not re.fullmatch(r"IRO[0-9A-Z]{8}[0-9]", resolved):
        # A Persian symbol name in the ISIN field — resolve it if we can.
        if client is None:
            raise AsaFlowError(f"{resolved!r} شکل ISIN نیست؛ برای حل نام نماد به کلاینت (session) نیاز است.")
        try:
            resolved = client.resolve_nscid(resolved)
        except asa_api.AsaApiError as e:
            raise AsaFlowError(
                f"{isin!r} ISIN نیست و به‌عنوان نماد هم در پرتفوی این حساب پیدا نشد. "
                "ISIN (مثل IRO1KSHJ0001) را از دیده‌بان آگاه، دستور asa_api.py portfolio "
                "یا سایت tsetmc.com بگیرید و در فیلد ISIN بگذارید؛ یا نام نماد را در فیلد SYMBOL بگذارید.") from e
    try:
        asa_api.AsaApiClient.validate_buy(isin=resolved, price=int(price), quantity=int(quantity))
    except asa_api.AsaApiError as e:
        raise AsaFlowError(str(e)) from e
    return {"isin": resolved, "price": int(price), "quantity": int(quantity)}


def execute_buy(
    client: asa_api.AsaApiClient,
    *,
    isin: str,
    price: int,
    quantity: int,
    verify_attempts: int = 4,
    verify_delay: float = 1.0,
    sleep_fn=time.sleep,
    monotonic_fn=time.monotonic,
) -> dict:
    """Submit ONE buy order and verify it landed. Returns a report dict:

    {"ok": bool, "order": row|None, "order_id": int|None,
     "state": str, "error": str|None, "error_hint": str|None,
     "submit_ms": float|None, "verified_after": float|None}

    Timing note (SPEED): only ONE HTTP POST happens at submit time — the
    payload is built inside submit_buy right after the throttle gate. No
    browser, no symbol lookup, no extra verification on the happy path
    beyond polling the orders list (the captured submit response body is
    unverified, so the list is the only success signal we trust).
    """
    report = {
        "ok": False, "order": None, "order_id": None, "state": "not_sent",
        "error": None, "error_hint": None, "submit_ms": None, "verified_after": None,
    }

    # Baseline BEFORE the submit (growth check in verify_order).
    try:
        baseline = client.list_orders()
    except asa_api.AsaApiError as e:
        logger.warning("orders baseline unavailable (%s) — verifying without growth check.", e)
        baseline = None

    t0 = monotonic_fn()
    submit_error: Exception | None = None
    try:
        client.submit_buy(isin=isin, price=price, quantity=quantity)
        report["submit_ms"] = (monotonic_fn() - t0) * 1000
        report["state"] = "submitted"
    except asa_api.AsaApiError as e:
        submit_error = e

    if submit_error is not None:
        # Ambiguous failure — the order may have landed. NEVER re-submit;
        # look for the row first (the duplicate-risk guard).
        logger.warning("Submit raised (%s) — checking the orders list before claiming failure.", submit_error)
        row = broker_asa.verify_order(
            client, isin=isin, quantity=quantity, price=price,
            baseline=baseline, attempts=2, delay=0.5, sleep_fn=sleep_fn,
        )
        if row is not None:
            report.update(
                ok=True, order=row, order_id=row.get("id"), state="submitted_ambiguous_confirmed",
                verified_after=(monotonic_fn() - t0),
            )
            logger.info("Ambiguous submit CONFIRMED in the orders list (id=%s).", row.get("id"))
            return report
        info = asa_errors.classify(str(submit_error))
        report.update(
            state="submit_failed", error=str(submit_error),
            error_hint=info["hint"] or info["title"],
        )
        return report

    # Happy path: poll the orders list until our row appears.
    row = broker_asa.verify_order(
        client, isin=isin, quantity=quantity, price=price,
        baseline=baseline, attempts=verify_attempts, delay=verify_delay, sleep_fn=sleep_fn,
    )
    if row is not None:
        report.update(
            ok=True, order=row, order_id=row.get("id"), state="verified",
            verified_after=(monotonic_fn() - t0),
        )
        return report

    # Submitted but never verified — ambiguous; report clearly, don't retry.
    report.update(
        state="submitted_unverified",
        error="سفارش ثبت شد ولی در لیست سفارش‌ها دیده نشد — دستی چک کن؛ دوباره ارسال نکن.",
        error_hint="قبل از هر تلاش دوباره، لیست سفارش‌ها را در آساتریدر ببین.",
    )
    return report
