"""Run ONE Agah (AsaTrader) buy at a target time — single account.

The Agah twin of ``mofid/main.py``: everything is prepared and validated
FIRST (symbol → ISIN, session, payload rules), then the run waits for the
target time and fires exactly ONE HTTP POST — no browser, no lookups on the
submit path. Speed of the submit is the top priority.

Usage (run from the repo root):

    python agah/asa_run.py --isin IRO1KSHJ0001 --price 13330 --quantity 1300 --time 08:44:58
    python agah/asa_run.py --symbol حکشتی --price 13330 --quantity 1300 --time 08:44:58
    python agah/asa_run.py ... --dry-run          # plan only, nothing is sent
    python agah/asa_run.py ... --session asa-token-main.json

Session: `python agah/asa_api.py login` once per account (captcha typed by
the operator) caches tokens into asa-token.json (or --session's file).
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time
from datetime import datetime, time as dt_time
from pathlib import Path

import asa_api
import asa_errors
import asa_flow
import broker_asa

logger = logging.getLogger("asa-run")

PROJECT_DIR = Path(__file__).resolve().parent.parent
DEFAULT_REPORT_DIR = PROJECT_DIR / "artifacts"

# Pre-warm the TLS connection this many seconds before the target so the
# submit itself is a single warm HTTP round-trip.
PREWARM_LEAD_S = 30.0


def parse_time(text: str) -> dt_time:
    """HH:MM:SS (Tehran wall clock) → time object."""
    parts = (text or "").strip().split(":")
    if len(parts) != 3:
        raise ValueError(f"TIME must be HH:MM:SS, got {text!r}")
    h, m, s = (int(p) for p in parts)
    return dt_time(h, m, s)


def _seconds(t: dt_time) -> int:
    return t.hour * 3600 + t.minute * 60 + t.second


def _from_seconds(total: int) -> dt_time:
    total %= 24 * 3600
    return dt_time(total // 3600, total % 3600 // 60, total % 60)


def build_client(session_path: str = asa_api.SESSION_FILE) -> asa_api.AsaApiClient:
    """Load the cached session and build the fastest available transport.

    requests.Session (keep-alive) is preferred for speed; falls back to the
    stdlib transport with a warning (slower — new TLS handshake per call).
    """
    session = asa_api.load_session(session_path)
    if not session:
        raise asa_flow.AsaFlowError(
            f"نشست ({session_path}) پیدا نشد یا توکن ندارد — اول یک بار اجرا کن:\n"
            f"    python agah/asa_api.py login --session {session_path}"
        )
    try:
        import requests

        transport = asa_api.RequestsTransport(requests.Session())
    except ImportError:
        logger.warning("requests not installed — using stdlib transport (slower submits).")
        transport = asa_api.UrllibTransport()
    return asa_api.AsaApiClient(session["accessToken"], session["userIdentifier"], transport)


def fetch_ceiling_band(client: asa_api.AsaApiClient, isin: str, *, seconds: float = 8.0) -> dict:
    """Live price band via the signed push stream (fetch_band raises on doubt)."""
    import asa_ws

    pusher = client.push_nats()
    creds = asa_ws.extract_pusher_creds(pusher if isinstance(pusher, (dict, list)) else {})
    try:
        return asa_ws.fetch_band(isin, creds, seconds=seconds)
    except asa_ws.AsaWsError as e:
        raise asa_flow.AsaFlowError(f"سقف قیمت قابل دریافت نبود: {e}") from e


def run_buy(
    client: asa_api.AsaApiClient,
    *,
    isin: str | None = None,
    symbol: str | None = None,
    price: int = 0,
    quantity: int = 0,
    target: dt_time | None = None,
    prewarm: bool = True,
    verify_attempts: int = 4,
    verify_delay: float = 1.0,
    sleep_fn=time.sleep,
    monotonic_fn=time.monotonic,
    now_fn=broker_asa.get_broker_time,
) -> dict:
    """Prepare → (wait) → pre-warm → one submit → verify. Returns the report.

    With `target`, the run waits for the Tehran clock. Coarse wait until
    T-30 s, then a keep-alive pre-warm (one harmless GET), then the fine
    wait — so at T the submit goes out on a warm connection.
    """
    prepared = asa_flow.prepare_order(
        symbol=symbol, isin=isin, price=price, quantity=quantity, client=client,
    )
    logger.info("Order prepared: %s %d × %d", prepared["isin"], prepared["quantity"], prepared["price"])

    if target is not None:
        now = now_fn()
        if _seconds(now) < _seconds(target):
            warm_at = _from_seconds(_seconds(target) - int(PREWARM_LEAD_S))
            if _seconds(now) < _seconds(warm_at):
                logger.info("Coarse wait until %s (pre-warm point)…", warm_at.strftime("%H:%M:%S"))
                broker_asa.wait_until_broker_time(
                    warm_at, now_fn=now_fn, should_stop=None,
                    sleep_fn=sleep_fn, now_datetime_fn=datetime.now,
                )
            if prewarm:
                try:
                    client.config()  # warm the TLS connection; response unused
                    logger.info("Connection pre-warmed.")
                except asa_api.AsaApiError as e:
                    logger.warning("Pre-warm failed (continuing): %s", e)
            broker_asa.wait_until_broker_time(
                target, now_fn=now_fn, should_stop=None,
                sleep_fn=sleep_fn, now_datetime_fn=datetime.now,
            )

    return asa_flow.execute_buy(
        client, isin=prepared["isin"], price=prepared["price"], quantity=prepared["quantity"],
        verify_attempts=verify_attempts, verify_delay=verify_delay,
        sleep_fn=sleep_fn, monotonic_fn=monotonic_fn,
    )


def print_report(report: dict) -> None:
    if report.get("ok"):
        row = report.get("order") or {}
        print(
            f"✅ سفارش ثبت و تأیید شد — id={report.get('order_id')}  "
            f"وضعیت={row.get('decisionStatusTitle') or report.get('state')}  "
            f"زمان ارسال={report.get('submit_ms') and round(report['submit_ms'])}ms"
        )
        return
    print(f"❌ سفارش تأیید نشد (state={report.get('state')})")
    if report.get("error"):
        print(asa_errors.friendly(str(report["error"])))


def write_report(report: dict, path: str | None) -> str | None:
    if not path:
        return None
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(report, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    return str(p)


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    p = argparse.ArgumentParser(description="Run ONE Agah buy at a target time (see docs/asa-run_FA.md).")
    p.add_argument("--symbol", help="نماد فارسی (برای نمادهای داخل پرتفو)")
    p.add_argument("--isin", help="شناسهٔ ISIN/nscId نماد (مثل IRO1KSHJ0001)")
    p.add_argument("--price", required=True,
                   help="قیمت (ریال) یا 'ceiling' برای سقف قیمت روز (دامنه مجاز) از جریان push")
    p.add_argument("--quantity", type=int, required=True, help="تعداد سهم")
    p.add_argument("--time", dest="target", help="ساعت ارسال — HH:MM:SS (پیش‌فرض: همین حالا)")
    p.add_argument("--session", default=asa_api.SESSION_FILE, help="فایل نشست (پیش‌فرض: asa-token.json)")
    p.add_argument("--dry-run", action="store_true", help="فقط برنامه را نشان بده؛ چیزی ارسال نشود")
    p.add_argument("--report", help="مسیر فایل گزارش JSON")
    args = p.parse_args(argv)

    try:
        target = parse_time(args.target) if args.target else None
        client = build_client(args.session)
        price_arg = str(args.price).strip()
        if price_arg.lower() == "ceiling":
            isin_for_band = (args.isin or "").strip()
            if not isin_for_band.startswith("IRO"):
                # not an ISIN — treat as symbol name (resolved via portfolio)
                isin_for_band = client.resolve_nscid(isin_for_band or (args.symbol or "").strip())
            band = fetch_ceiling_band(client, isin_for_band)
            price = int(band["high"])
            print(f"ceiling band for {isin_for_band}: {band['low']}..{band['high']} "
                  f"({band['how']})  ← COMPARE WITH دیده‌بان!")
            logger.info("ceiling price = %d (band %d..%d)", price, band["low"], band["high"])
        else:
            price = int(price_arg)
        if args.dry_run:
            prepared = asa_flow.prepare_order(
                symbol=args.symbol, isin=args.isin, price=price,
                quantity=args.quantity, client=client,
            )
            print(f"DRY-RUN — plan only, nothing is sent.\n  {prepared}"
                  f"\n  target: {target.strftime('%H:%M:%S') if target else 'now'}"
                  f"\n  session: {args.session}")
            return 0
        report = run_buy(
            client, isin=args.isin, symbol=args.symbol,
            price=price, quantity=args.quantity, target=target,
        )
    except (asa_flow.AsaFlowError, asa_api.AsaApiError, ValueError) as e:
        print(f"❌ {e}")
        return 2

    print_report(report)
    default_report = DEFAULT_REPORT_DIR / f"asa-run-{datetime.now().strftime('%Y%m%d-%H%M%S')}.json"
    written = write_report(report, args.report or str(default_report))
    print(f"report: {written}")
    return 0 if report.get("ok") else 1


if __name__ == "__main__":
    raise SystemExit(main())
