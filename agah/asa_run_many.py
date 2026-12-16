"""Launch many Agah buys — one `agah/asa_run.py` PROCESS per row.

The Agah twin of ``mofid/run_many.py`` (same model, separate file — the
Mofid launcher is never touched). Rows live in one JSON file:

    [
      {"id": "acc1", "SYMBOL": "حکشتی", "PRICE": 13330, "QUANTITY": 1300,
       "TIME": "08:44:58", "SESSION": "asa-token-acc1.json"},
      {"id": "acc2", "ISIN":    "IRO1MSMI0001", "PRICE": 28000,
       "QUANTITY": 200, "TIME": "08:44:58"}
    ]

- SYMBOL (Persian name, must be in that account's portfolio) OR ISIN.
- PRICE is explicit (Rial) — unlike Mofid there is no captured price-band
  endpoint yet, so PRICE_MODE is not supported; the OMS rejects out-of-band
  prices with a clear message (asa_errors).
- TIME = Tehran wall clock HH:MM:SS (default: immediately at launch).
- SESSION = that account's cached login (python agah/asa_api.py login
  --session asa-token-acc1.json). Default: asa-token.json.

Each row starts as its own process immediately and waits for its own TIME —
exactly like run_many. The broker's own 450 ms order cadence is enforced
inside each client.

    python agah/asa_run_many.py --config asa_run_many.json
    python agah/asa_run_many.py --config asa_run_many.json --dry-run
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import subprocess
import sys
from pathlib import Path

logger = logging.getLogger("asa-run-many")

PROJECT_DIR = Path(__file__).resolve().parent.parent
ASA_RUN = PROJECT_DIR / "agah" / "asa_run.py"

_REQUIRED = ("PRICE", "QUANTITY")


class ConfigError(ValueError):
    """Bad rows file."""


def load_rows(path: str | os.PathLike) -> list[dict]:
    """Read + validate the rows JSON; each row gets a synthetic `id`."""
    p = Path(path)
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
    except (OSError, ValueError) as e:
        raise ConfigError(f"Cannot read rows file {p}: {e}") from e
    if not isinstance(data, list) or not data:
        raise ConfigError(f"{p}: expected a non-empty JSON list of rows.")
    rows = []
    for i, row in enumerate(data):
        where = f"{p} row #{i}"
        if not isinstance(row, dict):
            raise ConfigError(f"{where}: not an object.")
        rid = str(row.get("id") or f"r{i + 1}").strip()
        has_symbol = bool(str(row.get("SYMBOL") or "").strip())
        has_isin = bool(str(row.get("ISIN") or "").strip())
        if not (has_symbol or has_isin):
            raise ConfigError(f"{where} ({rid}): needs SYMBOL or ISIN.")
        for key in _REQUIRED:
            val = row.get(key)
            if key == "PRICE" and str(val).strip().lower() == "ceiling":
                continue  # live price band — resolved at run time
            try:
                if int(val) <= 0:
                    raise ValueError
            except (TypeError, ValueError):
                raise ConfigError(
                    f"{where} ({rid}): {key} must be a positive integer "
                    '(or PRICE: "ceiling").') from None
        row = dict(row)
        # config.json calls it BUY_TIME; rows call it TIME. Accept both.
        if str(row.get("BUY_TIME") or "").strip() and not str(row.get("TIME") or "").strip():
            row["TIME"] = str(row["BUY_TIME"]).strip()
        if str(row.get("PRICE")).strip().lower() == "ceiling":
            row["PRICE"] = "ceiling"
        else:
            row["PRICE"] = int(row["PRICE"])
        row["id"] = rid
        rows.append(row)
    ids = [r["id"] for r in rows]
    if len(set(ids)) != len(ids):
        raise ConfigError(f"{p}: duplicate row ids: {ids}")
    return rows


def row_args(row: dict) -> list[str]:
    """argv for one agah/asa_run.py process."""
    args = [
        sys.executable, str(ASA_RUN),
        "--price", str(row["PRICE"]),
        "--quantity", str(int(row["QUANTITY"])),
        "--session", str(row.get("SESSION") or "asa-token.json"),
    ]
    if str(row.get("ISIN") or "").strip():
        args += ["--isin", str(row["ISIN"]).strip()]
    else:
        args += ["--symbol", str(row["SYMBOL"]).strip()]
    if str(row.get("TIME") or "").strip():
        args += ["--time", str(row["TIME"]).strip()]
    args += ["--report", str(PROJECT_DIR / "artifacts" / f"asa-run-{row['id']}.json")]
    return args


def describe(row: dict) -> str:
    name = str(row.get("ISIN") or row.get("SYMBOL"))
    shown = str(row.get("SESSION") or "asa-token.json")
    return (
        f"{row['id']:<16} {name:<16} qty={row['QUANTITY']:<8} "
        f"price={row['PRICE']:<10} session={shown:<24} time={row.get('TIME') or 'now'}"
    )


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    p = argparse.ArgumentParser(description="Launch many Agah buys (see docs/asa-run_FA.md).")
    p.add_argument("--config", required=True, help="rows JSON file")
    p.add_argument("--dry-run", action="store_true", help="show the plan only")
    args = p.parse_args(argv)

    try:
        rows = load_rows(args.config)
    except ConfigError as e:
        print(f"❌ {e}")
        return 2

    (PROJECT_DIR / "artifacts").mkdir(exist_ok=True)
    print(f"{len(rows)} row(s):")
    for row in rows:
        print("  " + describe(row))
    if args.dry_run:
        print("DRY-RUN — nothing started.")
        return 0

    procs = []
    for row in rows:
        cmd = row_args(row)
        logger.info("Starting %s: %s", row["id"], " ".join(cmd[1:]))
        procs.append((row["id"], subprocess.Popen(cmd, cwd=str(PROJECT_DIR))))

    failed = 0
    for rid, proc in procs:
        code = proc.wait()
        if code != 0:
            failed += 1
            logger.error("Row %s exited with code %s (see artifacts/asa-run-%s.json).", rid, code, rid)
    print(f"done: {len(procs) - failed}/{len(procs)} row(s) ok.")
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
