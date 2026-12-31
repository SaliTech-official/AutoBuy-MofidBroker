"""
Multi-account / multi-symbol launcher — one config list, many parallel instances.

Each row of the config = ONE independent AutoBuy instance (one account + one
symbol + its own settings). Rows are started as separate `main.py` PROCESSES —
exactly like running them in separate terminals (README "Multi-instance"), so
each keeps its own Chrome profile, token cache, log file, and broker session.
Every instance plays by the same broker rules (the 300 ms submit gate is per
account and enforced server-side; nothing here changes any timing).

EXPERIMENTAL VARIANT (variants/mofid-lite): a snapshot copy of mofid/ with
two changes only — instances launch staggered (--launch-stagger-s, so their
preparation does not collide) and Chrome runs headless by default. Everything
else is identical to mofid/. Compare its per-run millisecond logs against
mofid/ to decide which mode wins; the winner later merges back into mofid/.

Usage:
    python run_many.py --config run_many.json
    python mofid/run_many.py --config run_many.json --dry-run   # show the plan only

Config (JSON list):
[
  {
    "id": "ali-folad",
    "MOFID_USER_ENV": "ACC1_USER", "MOFID_PASS_ENV": "ACC1_PASS",
    "SYMBOL": "فولاد", "QUANTITY": 1102,
    "PRICE_MODE": "ceiling", "TIME": "08:44:58"
  },
  {
    "id": "sara-kalan",
    "MOFID_USER_ENV": "ACC2_USER", "MOFID_PASS_ENV": "ACC2_PASS",
    "SYMBOL": "کالن", "QUANTITY": 500, "TIME": "09:00:00"
  }
]

- Credentials: `MOFID_USER_ENV` / `MOFID_PASS_ENV` may hold either the NAME
  of an environment variable that holds the credential (recommended, keeps
  secrets out of the file — e.g. "ACC1_USER") or the credential itself
  (inline). Plaintext `MOFID_USER` / `MOFID_PASS` keys work too. NEVER
  commit the config file — it is git-ignored (run_many*.json).
- Any main.py setting can be given per row (KEY: value is passed as an
  environment variable). `TIME` maps to `--time` (HH:MM:SS, Tehran time).
- Auto per row: INSTANCE_ID=<id>, CHROME_USER_DATA_DIR=chrome-profiles/<id>,
  LOG_FILE=logs/autobuy-<id>.log, TOKEN_CACHE_PATH=.mofid_token-<id>.json —
  accounts must never share a token cache or a Chrome profile.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from pathlib import Path

PROJECT_DIR = Path(__file__).resolve().parent.parent

# Keys handled by the launcher itself (not passed through as env vars).
_PRIVATE_KEYS = ("id", "MOFID_USER_ENV", "MOFID_PASS_ENV", "TIME")


class ConfigError(ValueError):
    """Bad config row — message is safe to show to the user."""


def load_rows(path: str | os.PathLike) -> list[dict]:
    """Read and validate the JSON list of instance rows."""
    p = Path(path)
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
    except FileNotFoundError:
        raise ConfigError(f"config file not found: {p}")
    except (OSError, ValueError) as e:
        raise ConfigError(f"config file unreadable/invalid JSON: {p} ({e})")

    if not isinstance(data, list) or not data:
        raise ConfigError("config must be a non-empty JSON list of rows.")

    seen_ids: set[str] = set()
    for i, row in enumerate(data, 1):
        where = f"row {i}"
        if not isinstance(row, dict):
            raise ConfigError(f"{where}: must be a JSON object.")
        rid = str(row.get("id") or "").strip()
        if not rid:
            raise ConfigError(f"{where}: missing 'id' (unique instance name).")
        if rid in seen_ids:
            raise ConfigError(f"{where}: duplicate id {rid!r}.")
        seen_ids.add(rid)
        if not (str(row.get("SYMBOL") or "").strip()):
            raise ConfigError(f"{where} ({rid}): missing SYMBOL.")
        try:
            qty = int(row.get("QUANTITY", 0))
        except (TypeError, ValueError):
            raise ConfigError(f"{where} ({rid}): QUANTITY must be an integer.")
        if qty <= 0:
            raise ConfigError(f"{where} ({rid}): QUANTITY must be > 0.")
        has_user = row.get("MOFID_USER") or row.get("MOFID_USER_ENV")
        has_pass = row.get("MOFID_PASS") or row.get("MOFID_PASS_ENV")
        if not (has_user and has_pass):
            raise ConfigError(
                f"{where} ({rid}): credentials missing — set MOFID_USER/MOFID_PASS "
                f"or MOFID_USER_ENV/MOFID_PASS_ENV."
            )
        # config.json calls it BUY_TIME; rows call it TIME. Accept both.
        if str(row.get("BUY_TIME") or "").strip() and not str(row.get("TIME") or "").strip():
            row["TIME"] = str(row["BUY_TIME"]).strip()
    return data


def row_env(row: dict, base_env: dict) -> dict:
    """Environment for one instance's `main.py` process."""
    env = dict(base_env)

    # Resolve *_ENV references (credentials kept out of the config file).
    # The value is usually the NAME of an environment variable holding the
    # credential (e.g. "ACC1_USER"); if no such variable is set, the value
    # itself is used as the credential (inline style).
    for src, dst in (("MOFID_USER_ENV", "MOFID_USER"), ("MOFID_PASS_ENV", "MOFID_PASS")):
        if row.get(src):
            name = str(row[src])
            env[dst] = base_env.get(name, name)

    for key, value in row.items():
        if key in _PRIVATE_KEYS or key.endswith("_ENV"):
            continue
        env[str(key)] = str(value)

    rid = str(row["id"])
    env["INSTANCE_ID"] = rid
    env.setdefault("CHROME_USER_DATA_DIR", str(PROJECT_DIR / "chrome-profiles" / rid))
    env.setdefault("LOG_FILE", str(PROJECT_DIR / "logs" / f"autobuy-{rid}.log"))
    env.setdefault("TOKEN_CACHE_PATH", f".mofid_token-{rid}.json")
    # Lite variant: headless Chrome by default (far lighter with many
    # instances). A row may still set "HEADLESS": "false" to override.
    env.setdefault("HEADLESS", "true")
    return env


def row_args(row: dict) -> list[str]:
    """CLI args for one instance's `main.py` process."""
    t = str(row.get("TIME") or "").strip()
    return ["--time", t] if t else []


def _label(row: dict, env: dict) -> str:
    user = env.get("MOFID_USER", "?")
    shown = (user[:2] + "***") if len(user) > 2 else "***"
    return f"{row['id']:<16} {row['SYMBOL']:<10} qty={row['QUANTITY']:<8} user={shown:<8} time={row.get('TIME') or 'default'}"


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        description="Launch several independent AutoBuy instances from one config list."
    )
    parser.add_argument("--config", "-c", default="run_many.json", help="JSON list of instance rows")
    parser.add_argument("--dry-run", action="store_true", help="print the plan and exit without launching")
    parser.add_argument(
        "--launch-stagger-s", type=float, default=3.0,
        help="seconds between instance launches so browser prep does not collide (default 3)",
    )
    args = parser.parse_args(argv)

    try:
        rows = load_rows(args.config)
    except ConfigError as e:
        print(f"config error: {e}", file=sys.stderr)
        return 2

    (PROJECT_DIR / "logs").mkdir(exist_ok=True)
    (PROJECT_DIR / "chrome-profiles").mkdir(exist_ok=True)

    base_env = dict(os.environ)
    plan = [(row, row_env(row, base_env)) for row in rows]

    print(f"Planned instances ({len(plan)}):")
    for row, env in plan:
        print("  " + _label(row, env))
    if args.dry_run:
        print("--dry-run: nothing started.")
        return 0

    # Start every instance NOW, well before the target time — each process
    # waits for the broker clock on its own (no timing tricks here).
    procs: list[tuple[str, subprocess.Popen]] = []
    if args.launch_stagger_s > 0 and len(plan) > 1:
        print(f"launch stagger: {args.launch_stagger_s:.0f}s between instances (prep must not collide)")
    for idx, (row, env) in enumerate(plan):
        if idx > 0 and args.launch_stagger_s > 0:
            time.sleep(args.launch_stagger_s)
        # Sibling main.py (this variant folder is the project root here).
        cmd = [sys.executable, str(Path(__file__).resolve().parent / "main.py"), *row_args(row)]
        print(f"starting {row['id']} ...")
        procs.append(
            (
                str(row["id"]),
                subprocess.Popen(cmd, cwd=str(PROJECT_DIR), env=env),
            )
        )

    results: list[tuple[str, int]] = []
    try:
        for rid, proc in procs:
            results.append((rid, proc.wait()))
    except KeyboardInterrupt:
        print("\nInterrupted — stopping all instances ...")
        for rid, proc in procs:
            if proc.poll() is None:
                proc.terminate()
        for rid, proc in procs:
            results.append((rid, proc.wait()))

    print("\nSummary:")
    failed = 0
    for rid, code in results:
        status = "OK " if code == 0 else "FAIL"
        failed += code != 0
        print(f"  [{status}] {rid}: exit {code}")
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
