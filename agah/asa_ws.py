"""Minimal NATS-over-WebSocket probe for Agah's push servers (npush*.agah.ir).

Purpose: fetch live market-data frames — notably ``mdpThreshold.<ISIN>``,
the daily price band (سقف/کف قیمت) — and DUMP them so the exact frame
layout can be pinned against real data. Everything here is READ-ONLY: we
only SUBscribe, never PUBLISH.

Protocol facts: the server is plain NATS 2.11 (``INFO`` with
``auth_required: true``); the client sends ``CONNECT`` + ``SUB <topic>
<sid>`` lines. Live matrix results (2026-12): every shape with
``accessToken2`` → ``-ERR 'Authorization Violation'``; the server closes
ALL refused connections with WS status 1008 (even without a text -ERR) —
so silence is NEVER acceptance: a variant counts as accepted only when the
connection stays alive for the whole listen window.

``probe_auth`` tries a MATRIX of auth shapes (auth_token / token / jwt /
user+pass / upgrade-header) with every login token; ``auth-check`` compares
the REAL app's captured CONNECT against the cached session (and locates the
token's HTTP source in the capture) — match results only, never values.

If a server frame does not follow the standard NATS text framing it is
preserved as a raw hex/text dump — that dump is the ground truth for the
parser.
"""

from __future__ import annotations

import base64
import json
import logging
import os
import re
import time

# Push hosts seen live (run 2 used npush101, run 3 npush106; INFO lists the
# whole cluster in connect_urls).
PUSH_URLS = (
    "wss://npush101.agah.ir/",
    "wss://npush102.agah.ir/",
    "wss://npush104.agah.ir/",
    "wss://npush106.agah.ir/",
)

# Topics worth dumping for one symbol (band lives in the first one).
TOPIC_TEMPLATES = (
    "mdpThreshold.{isin}",
    "mdpMarketWatch.{isin}",
    "mdpBestLimit.trader.{isin}",
    "rmdpInstrumentState.{isin}",
)


class AsaWsError(RuntimeError):
    """Push-server connection/protocol failure."""


def nats_parse(buffer: bytes):
    """Parse standard NATS protocol chunks out of `buffer`.

    Returns (messages, rest): messages are tuples
    ("MSG"/"HMSG", subject, payload_bytes) or ("PING"/"PONG"/"-ERR", "", line);
    `rest` is the unparsed tail (incomplete chunk or unknown framing).
    """
    out = []
    while True:
        idx = buffer.find(b"\r\n")
        if idx < 0:
            break
        line, rest = buffer[:idx], buffer[idx + 2:]
        if not line.strip():
            buffer = rest
            continue
        head = line.split()
        verb = head[0].upper()
        if verb in (b"PING", b"PONG"):
            out.append((verb.decode(), "", b""))
            buffer = rest
            continue
        if verb in (b"+OK", b"INFO"):
            buffer = rest
            continue
        if verb == b"-ERR":
            out.append(("-ERR", "", line))
            buffer = rest
            continue
        if verb in (b"MSG", b"HMSG"):
            try:
                nbytes = int(head[-1])
            except (ValueError, IndexError):
                break  # unknown framing — keep as raw
            if len(rest) < nbytes:
                break  # incomplete chunk
            payload = rest[:nbytes]
            after = rest[nbytes:]
            if after.startswith(b"\r\n"):
                after = after[2:]
            subject = head[1].decode("utf-8", "replace") if len(head) > 1 else ""
            out.append((verb.decode(), subject, payload))
            buffer = after
            continue
        break  # unknown protocol line — keep as raw
    return out, buffer


def _frame_record(kind: str, subject: str, payload: bytes) -> dict:
    return {
        "kind": kind,
        "subject": subject,
        "text": payload.decode("utf-8", "replace"),
        "hex": payload.hex()[:600],
    }


def _raw_record(leftover: bytes) -> dict:
    return {
        "kind": "raw",
        "subject": "",
        "text": leftover.decode("utf-8", "replace")[:2000],
        "hex": leftover.hex()[:600],
    }


def _is_idle_timeout(exc: Exception) -> bool:
    """Idle per-recv timeout vs. the connection being closed by the server."""
    if isinstance(exc, TimeoutError):
        return True
    name = type(exc).__name__.lower()
    return "timeout" in name or "timed out" in str(exc).lower()


def _default_ws_factory(url: str, headers=None):
    import websocket  # lazy — websocket-client package

    # expected auth rejections must not spam "ERROR websocket: close 1008"
    logging.getLogger("websocket").setLevel(logging.CRITICAL)
    kwargs = {"timeout": 1.0}
    if headers:
        kwargs["header"] = [f"{k}: {v}" for k, v in headers.items()]
    return websocket.create_connection(url, **kwargs)


def auth_variants(tokens: dict) -> list[tuple[str, dict, dict]]:
    """CONNECT-auth shapes to try, most likely first.

    Returns (name, connect_fields, upgrade_headers). Live matrix (2026-12):
    every shape carrying ``accessToken2`` is refused with -ERR; the same
    shapes with the REST ``accessToken`` are also refused (silently, close
    1008) — the real shape is what ``auth-check`` pins.
    """
    t2 = tokens.get("accessToken2") or ""
    at = tokens.get("accessToken") or ""
    rt = tokens.get("refreshToken") or ""
    uid = str(tokens.get("userIdentifier") or "")
    out: list[tuple[str, dict, dict]] = []

    def add(name, fields, headers=None):
        fields = dict(fields)
        headers = dict(headers or {})
        values = list(fields.values()) + list(headers.values())
        if not values or not all(values):
            return  # a token we do not have — skip the variant
        out.append((name, fields, headers))

    # bearer-style first (how the SPA treats these tokens on REST)
    add("auth_token-accessToken2", {"auth_token": t2})
    add("token-accessToken2", {"token": t2})
    add("jwt-accessToken2", {"jwt": t2})
    if uid:
        add("userpass-uid-accessToken2", {"user": uid, "pass": t2})
    add("header-bearer-accessToken2", {}, {"Authorization": ("Bearer " + t2) if t2 else ""})
    add("auth_token-accessToken", {"auth_token": at})
    add("jwt-accessToken", {"jwt": at})
    add("auth_token-refreshToken", {"auth_token": rt})
    add("jwt-refreshToken", {"jwt": rt})
    return out


def _open_ws(ws_factory, url: str, headers: dict):
    if headers:
        try:
            return ws_factory(url, headers=headers)
        except TypeError:
            pass  # simple factory (tests) — header auth degrades, server will -ERR
    return ws_factory(url)


def _collect_one(url: str, topics: list[str], fields: dict, headers: dict,
                 seconds: float, ws_factory, signer=None) -> dict:
    factory = ws_factory or _default_ws_factory
    ws = _open_ws(factory, url, headers)
    frames: list[dict] = []
    rejected = False
    closed = False
    closed_why = ""
    got_pong = False
    try:
        info = ws.recv()
        if isinstance(info, bytes):
            info = info.decode("utf-8", "replace")
        if not str(info).startswith("INFO"):
            frames.append({"kind": "pre-info", "subject": "", "text": str(info)[:500], "hex": ""})
        if signer is not None:
            fields = signer(str(info))  # sign the INFO nonce — nkey auth
        connect = {"verbose": False, "pedantic": False, "protocol": 1,
                   "headers": True, "no_responders": True}
        connect.update(fields)
        ws.send("CONNECT " + json.dumps(connect) + "\r\n")
        ws.send("PING\r\n")
        for sid, topic in enumerate(topics, 1):
            ws.send(f"SUB {topic} {sid}\r\n")

        buffer = b""
        deadline = time.time() + seconds
        while time.time() < deadline:
            try:
                chunk = ws.recv()
            except Exception as e:  # noqa: BLE001 — idle timeout vs. closure
                if _is_idle_timeout(e):
                    continue
                closed = True
                closed_why = f"{type(e).__name__}: {e}"[:100]
                break
            if isinstance(chunk, str):
                chunk = chunk.encode("utf-8")
            buffer += chunk
            msgs, buffer = nats_parse(buffer)
            for kind, subject, payload in msgs:
                if kind == "PING":
                    ws.send("PONG\r\n")
                    continue
                if kind == "PONG":
                    got_pong = True  # server liveness — a refused CONNECT gets none
                    continue
                frames.append(_frame_record(kind, subject, payload))
                if kind == "-ERR":
                    rejected = True
            if rejected:
                break  # auth refused — no point listening further
        if buffer and not rejected and not closed:
            frames.append(_raw_record(buffer))
    finally:
        try:
            ws.close()
        except Exception:  # noqa: BLE001
            pass
    return {"url": url, "topics": topics, "frames": frames,
            "error": None, "rejected": rejected,
            "closed": closed, "closed_why": closed_why, "pong": got_pong}


def collect(isin: str, nats_jwt: str, *, seconds: float = 5.0,
            urls=None, ws_factory=None) -> dict:
    """SUBscribe to the symbol's market topics for `seconds` and dump frames.

    Returns {"url", "topics", "frames": [...], "error": None} — frames carry
    subject + text + hex, or a "raw" record when the framing is unknown.
    """
    if not nats_jwt:
        raise AsaWsError("Empty NATS JWT (accessToken2) — re-login needed.")
    topics = [t.format(isin=isin) for t in TOPIC_TEMPLATES]
    errors = []
    for url in (urls or PUSH_URLS):
        try:
            out = _collect_one(url, topics, {"jwt": nats_jwt}, {}, seconds, ws_factory)
            for k in ("rejected", "closed", "closed_why", "pong"):
                out.pop(k, None)
            return out
        except Exception as e:  # noqa: BLE001 — try the next cluster node
            errors.append(f"{url}: {e.__class__.__name__}: {e}")
    raise AsaWsError("All push servers failed — " + " | ".join(errors))


def probe_auth(isin: str, tokens: dict, *, seconds: float = 5.0,
               urls=None, ws_factory=None) -> dict:
    """Try every auth shape until one CONNECT is accepted; dump its frames.

    ACCEPTED is strict: no -ERR AND the connection stayed alive for the whole
    window (the server closes refused connections with WS 1008 even when no
    -ERR text arrives — silence is not acceptance). Returns
    {"accepted": variant_name, "attempts": [...], "url", "dump"}; raises
    AsaWsError when every variant fails, listing exactly what happened.
    """
    variants = auth_variants(tokens)
    if not variants:
        raise AsaWsError("No tokens in the session — run: python agah/asa_api.py login")
    topics = [t.format(isin=isin) for t in TOPIC_TEMPLATES]
    attempts: list[dict] = []
    node_errors: list[str] = []
    for url in (urls or PUSH_URLS):
        for name, fields, headers in variants:
            try:
                out = _collect_one(url, topics, fields, headers, seconds, ws_factory)
            except Exception as e:  # noqa: BLE001 — node-level failure → next node
                node_errors.append(f"{url}: {e.__class__.__name__}: {e}")
                break
            rejected = out.pop("rejected", False)
            closed = out.pop("closed", False)
            closed_why = out.pop("closed_why", "")
            got_pong = out.pop("pong", False)
            if rejected:
                result = "REJECTED (-ERR)"
            elif closed:
                result = f"CLOSED ({closed_why or 'connection closed'})"
            else:
                result = f"ok ({len(out['frames'])} frames, pong={'yes' if got_pong else 'no'})"
            attempts.append({"variant": name, "result": result})
            if result.startswith("ok"):
                return {"accepted": name, "attempts": attempts, "url": url, "dump": out}
    detail = " | ".join(f"{a['variant']}: {a['result']}" for a in attempts)
    if node_errors:
        detail += " || nodes: " + " | ".join(node_errors)
    raise AsaWsError("No auth variant accepted — " + detail)


# ── auth-check: compare the real app's CONNECT with the session ───
def _payload_text(payload) -> str:
    """WS payloads may be stored as Python bytes-literals (b'...') — decode
    those so CONNECT detection works even for binary WS frames."""
    if isinstance(payload, str) and payload[:2] in ("b'", 'b"'):
        try:
            import ast

            raw = ast.literal_eval(payload)
            if isinstance(raw, bytes):
                return raw.decode("utf-8", "replace")
        except Exception:  # noqa: BLE001 — not a bytes literal after all
            pass
    return payload if isinstance(payload, str) else str(payload or "")


def _payload_kind(text: str) -> str:
    """First protocol word of a frame — safe to report (never data values)."""
    words = text.lstrip().split()
    if not words:
        return "empty"
    first = words[0].upper()
    known = ("CONNECT", "SUB", "MSG", "HMSG", "PING", "PONG", "INFO", "-ERR", "+OK")
    return first if first in known else "other"


def _value_json_keys(value: str) -> list[str]:
    """Key names inside a JSON-ish storage value (names only, capped)."""
    text = (value or "").lstrip()
    if not text.startswith(("{", "[")):
        return []
    return sorted({m.group(1) for m in re.finditer(
        r'"([A-Za-z_][A-Za-z0-9_]*)"\s*:', text)})[:25]


def _connect_values(records) -> dict:
    """Extract the REAL client's CONNECT auth values from recorded frames.

    Values live in memory only — used as needles for containment checks, never
    written into any record."""
    for rec in records:
        if rec.get("type") != "ws-sent":
            continue
        text = _payload_text(rec.get("payload") or "")
        if not text.lstrip().startswith("CONNECT"):
            continue
        start = text.find("{")
        if start < 0:
            continue
        try:
            data = json.loads(text[start:])
        except ValueError:
            data = _partial_json_scalars(text[start:])
        return {k: v for k, v in data.items()
                if isinstance(v, str) and v and k not in ("name", "lang", "version", "echo")}
    return {}


def _fingerprint_record(kind: str, key: str, value: str, needles: dict,
                        extra: dict | None = None) -> dict:
    import hashlib

    rec = {
        "type": kind,
        "ts": time.strftime("%Y-%m-%dT%H:%M:%S"),
        "sha256": hashlib.sha256((value or "").encode("utf-8", "replace")).hexdigest(),
        "len": len(value or ""),
        "contains": sorted(k for k, v in needles.items() if v and v in (value or "")),
        "json_keys": _value_json_keys(value or ""),
    }
    rec.update(extra or {})
    return rec


def _storage_records(page, needles: dict | None = None) -> list[dict]:
    """Inventory browser storage as SAFE fingerprints (names + sha256 + len),
    plus whether a value CONTAINS a CONNECT field (names only) and the JSON
    key names inside it. Values are hashed/compared in memory only — the push
    key material (nkey seed / NATS user JWT) most likely lives here."""
    js = """
    () => {
        const out = [];
        for (const area of ['localStorage', 'sessionStorage']) {
            try {
                const s = window[area];
                for (let i = 0; i < s.length; i++) {
                    const k = s.key(i);
                    out.push({area, key: k, value: s.getItem(k)});
                }
            } catch (e) {}
        }
        return out;
    }
    """
    out = []
    for entry in (page.evaluate(js) or []):
        out.append(_fingerprint_record(
            "storage", entry.get("key"), entry.get("value") or "", needles or {},
            extra={"area": entry.get("area"), "key": entry.get("key")}))
    return out


def _cookie_records(context, needles: dict | None = None) -> list[dict]:
    """Cookie inventory — same safe fingerprints as storage."""
    try:
        cookies = context.cookies() or []
    except Exception:  # noqa: BLE001 — context may be gone
        return []
    out = []
    for c in cookies:
        out.append(_fingerprint_record(
            "cookie", c.get("name"), c.get("value") or "", needles or {},
            extra={"area": "cookies", "key": c.get("name")}))
    return out


_BAND_FIELD_RE = re.compile(
    r"(?:min|max|low|high)[A-Za-z_]*(?:price|allowed|gel)"
    r"|(?:price|allowed)[A-Za-z_]*(?:min|max|low|high)"
    r"|threshold|band", re.I)


def _price_band_field_names(body: str) -> list[str]:
    """JSON field names in a response body that look like price-band data.
    Names only — values are never returned."""
    import re as _re

    names = []
    for m in _re.finditer(r'"([A-Za-z_][A-Za-z0-9_]*)"\s*:', body):
        name = m.group(1)
        if _BAND_FIELD_RE.search(name) and name not in names:
            names.append(name)
    return names[:20]


def auth_check(capture_path: str, session: dict) -> dict:
    """Match the captured CONNECT auth fields against cached session tokens.

    Reads an asa_capture ndjson (ws-sent/ws-recv + request/response records),
    pulls the CONNECT payload(s) of the REAL client, reports which session
    token (if any) each field equals, and locates the token's HTTP source
    inside the capture. Also self-diagnoses what the recording actually saw
    (ws_events) so "no CONNECT" can be told apart from "no push stream at
    all". Booleans and key names only — values are never returned or printed.
    """
    connects, pongs = [], []
    challenge = False
    http_records = []
    storage_entries = []
    body_band_hints: list = []
    body_token_hints: list = []
    ws_stats: dict = {"open": 0, "sent": 0, "recv": 0, "urls": [],
                      "sent_kinds": {}, "recv_kinds": {}}
    with open(capture_path, encoding="utf-8") as f:
        for line in f:
            try:
                rec = json.loads(line)
            except ValueError:
                continue
            rtype = rec.get("type", "")
            if rtype == "ws-open":
                ws_stats["open"] += 1
                u = rec.get("url") or ""
                if u and u not in ws_stats["urls"]:
                    ws_stats["urls"].append(u)
                continue
            if rtype in ("storage", "cookie"):
                storage_entries.append(rec)
                continue
            if rtype == "body-hints":
                if rec.get("band_fields"):
                    body_band_hints.append({
                        "method": rec.get("method"), "url": rec.get("url"),
                        "fields": list(rec["band_fields"])})
                if rec.get("token_fields"):
                    body_token_hints.append({
                        "method": rec.get("method"), "url": rec.get("url"),
                        "fields": list(rec["token_fields"])})
                continue
            if rtype in ("ws-sent", "ws-recv"):
                direction = "sent" if rtype == "ws-sent" else "recv"
                ws_stats[direction] += 1
                text = _payload_text(rec.get("payload") or "")
                kind = _payload_kind(text)
                bucket = ws_stats[f"{direction}_kinds"]
                bucket[kind] = bucket.get(kind, 0) + 1
                if direction == "sent" and text.lstrip().startswith("CONNECT"):
                    connects.append(text)
                elif direction == "sent" and text.startswith("PONG") and len(text.strip()) > 4:
                    pongs.append(text)
                elif direction == "recv" and text.startswith("PING") and len(text.strip()) > 4:
                    challenge = True  # PING <nonce> — challenge-response auth
                elif direction == "recv" and kind == "INFO" and '"nonce"' in text:
                    challenge = True  # nkey auth: the nonce to sign ships in INFO
                continue
            if rtype in ("request", "response", "requestfailed"):
                http_records.append(rec)

    report = {
        "capture": capture_path,
        "connect_found": bool(connects),
        "connect_truncated": False,
        "connect_keys": [],
        "matches": [],
        "matches_by_prefix": [],
        "matches_storage": [],
        "token_source_in_http": [],
        "token_field_name_hints": body_token_hints,
        "http_band_field_hints": list(body_band_hints),
        "server_challenge_nonce": challenge,
        "pong_carried_signature": bool(pongs),
        "ws_events": ws_stats,
        "storage": [{"area": e.get("area"), "key": e.get("key"),
                     "sha256_8": (e.get("sha256") or "")[:8], "len": e.get("len"),
                     "contains": e.get("contains") or [],
                     "json_keys": e.get("json_keys") or []}
                    for e in storage_entries],
        "note": "",
    }
    if not connects:
        if ws_stats["open"] == 0:
            report["note"] = ("No WebSocket was created in this recording — the push client "
                              "did not start at all. Keep the watchlist (دیده‌بان) open with a "
                              "symbol selected; the push stream may only run during market "
                              "hours — retry 08:30–08:40 on a trading day.")
        else:
            report["note"] = (f"WebSocket connected ({', '.join(ws_stats['urls']) or '?'}) but no "
                              "text CONNECT frame was captured — see ws_events kinds "
                              "(binary framing, or the frame preceded the recorder).")
        return report

    fields_all: dict[str, str] = {}
    for raw in connects:
        start = raw.find("{")
        parsed = None
        if start >= 0:
            try:
                parsed = json.loads(raw[start:])
            except ValueError:
                report["connect_truncated"] = True
                parsed = _partial_json_scalars(raw[start:])
                if not report["note"]:
                    report["note"] = ("CONNECT frame was truncated in the capture — re-run "
                                      "asa_capture (payload cap raised) for a full compare.")
        if not parsed:
            if not report["note"]:
                report["note"] = "CONNECT frame had no parseable JSON body."
            continue
        report["connect_keys"] = sorted(set(report["connect_keys"])
                                        | {k for k in parsed if parsed.get(k)})
        for k, v in parsed.items():
            if isinstance(v, str) and v and k not in ("name", "lang", "version", "echo"):
                fields_all.setdefault(k, v)

    for ckey, cval in fields_all.items():
        for skey, sval in (session or {}).items():
            if not isinstance(sval, str) or not sval:
                continue
            if cval == sval:
                report["matches"].append({"connect_key": ckey, "session_key": skey})
            elif report["connect_truncated"] and sval.startswith(cval):
                report["matches_by_prefix"].append({"connect_key": ckey, "session_key": skey})

    # where did the REAL app get this token? scan HTTP records (never print values)
    for ckey, cval in fields_all.items():
        if len(cval) < 12:
            continue
        for rec in http_records:
            haystacks = [str(rec.get("body") or "")]
            haystacks += [str(v) for v in (rec.get("headers") or {}).values()]
            if any(cval in h for h in haystacks):
                report["token_source_in_http"].append({
                    "connect_key": ckey,
                    "where": rec.get("type"),
                    "method": rec.get("method"),
                    "url": (rec.get("url") or "").split("?")[0],
                })

    # which storage entry holds a CONNECT value? (sha256 compare — values never shown)
    import hashlib

    for ckey, cval in fields_all.items():
        digest = hashlib.sha256(cval.encode("utf-8", "replace")).hexdigest()
        for e in storage_entries:
            if e.get("sha256") == digest:
                report["matches_storage"].append({
                    "connect_key": ckey, "area": e.get("area"), "key": e.get("key")})

    # REST responses that LOOK like they carry price-band fields (names only)
    for rec in http_records:
        if rec.get("type") != "response":
            continue
        names = _price_band_field_names(str(rec.get("body") or ""))
        if names:
            report["http_band_field_hints"].append({
                "method": rec.get("method"),
                "url": (rec.get("url") or "").split("?")[0],
                "fields": names,
            })
    return report


def _partial_json_scalars(text: str) -> dict:
    """Extract `"key": "value"` pairs from truncated/invalid JSON."""
    import re

    out = {}
    # trailing quote optional — the capture may cut the value mid-string
    for m in re.finditer(r'"([A-Za-z_][A-Za-z0-9_]*)"\s*:\s*"([^"]*)', text):
        out[m.group(1)] = m.group(2)
    return out


# ── pusher/nats credentials (GET /api/v1/pusher/nats) ─────────────
def _info_nonce(info_text: str) -> str:
    """The challenge nonce from a server INFO line ('INFO {...}')."""
    start = info_text.find("{")
    if start < 0:
        return ""
    try:
        data = json.loads(info_text[start:])
    except ValueError:
        return ""
    return str(data.get("nonce") or "")


def _jwt_shaped(value: str) -> bool:
    parts = value.split(".")
    return len(parts) == 3 and all(parts) and value.startswith("ey")


def _b32decode(text: str) -> bytes:
    pad = "=" * (-len(text) % 8)
    return base64.b32decode(text.upper() + pad)


def _seed_candidates(value: str) -> list[bytes]:
    """Bytes that could be an Ed25519 private seed, from a field value."""
    out: list[bytes] = []
    raw = (value or "").strip()
    if not raw:
        return out
    if raw[0] == "S" and len(raw) >= 50:  # NATS seed string
        try:
            data = _b32decode(raw)
            if len(data) >= 34:
                out.append(data[2:34])
                out.append(data[1:33])
        except Exception:  # noqa: BLE001
            pass
    if len(raw) in (64, 128) and all(c in "0123456789abcdefABCDEF" for c in raw):
        out.append(bytes.fromhex(raw)[:32])
    for decoder in (base64.b64decode, base64.urlsafe_b64decode):
        try:
            pad = "=" * (-len(raw) % 4)
            data = decoder(raw + pad)
            if len(data) in (32, 64):
                out.append(data[:32])
        except Exception:  # noqa: BLE001
            continue
    return list(dict.fromkeys(out))  # b64/urlsafe overlap — dedupe, keep order


def _nkey_pub_candidates(nkey: str) -> list[bytes]:
    try:
        data = _b32decode((nkey or "").strip())
    except Exception:  # noqa: BLE001
        return []
    if len(data) < 34:
        return []
    return [data[2:34], data[1:33], data[0:32]]


def _creds_blocks(text: str) -> dict:
    """JWT / SEED blocks from a NATS .creds-style blob."""
    out = {}
    m = re.search(r"-+BEGIN [A-Z ]*?JWT-+\s*([A-Za-z0-9._=-]+?)\s*-+END", text)
    if m:
        out["jwt"] = m.group(1)
    m = re.search(r"-+BEGIN [A-Z ]*?SEED-+\s*([A-Za-z0-9]+?)\s*-+END", text)
    if m:
        out["seed"] = m.group(1)
    return out


def _validated_seed(cands: list[bytes], jwt, nkey) -> bytes | None:
    """The candidate whose public key matches the nkey / JWT claim (if any)."""
    check: list[str] = []
    if nkey:
        check.append(nkey)
    if jwt:
        try:
            payload = jwt.split(".")[1]
            payload += "=" * (-len(payload) % 4)
            claims = json.loads(base64.urlsafe_b64decode(payload))
            for v in claims.values():
                if isinstance(v, str) and v[:1] == "U" and 50 <= len(v) <= 60:
                    check.append(v)
        except Exception:  # noqa: BLE001 — claim parse is best-effort
            pass
    if not check:
        return None
    try:
        from nacl.signing import SigningKey
    except ImportError:
        return None
    for cand in cands:
        try:
            pub = SigningKey(cand).verify_key.encode()
        except Exception:  # noqa: BLE001
            continue
        for nk in check:
            if pub in _nkey_pub_candidates(nk):
                return cand
    return None


def extract_pusher_creds(data) -> dict:
    """Tolerant extraction of push-auth material from the pusher/nats payload.

    Candidates are recognized by FORM (JWT-shaped strings, NATS 'U…'/'S…'
    keys, .creds blobs, raw base64/hex seeds under private-ish names) since
    the exact payload shape is discovered live. Returns
    {"jwt","nkey","seed": bytes|None, "seed_unverified", "shape": [...]} —
    `shape` lists names/lengths/kinds ONLY and is safe to print; the values
    never leave this function."""
    found_jwt = found_nkey = None
    seed_cands: list[bytes] = []
    shape: list[dict] = []
    urls_found: list[str] = []

    def walk(obj, path=""):
        nonlocal found_jwt, found_nkey
        if isinstance(obj, dict):
            for k, v in obj.items():
                walk(v, f"{path}.{k}" if path else str(k))
        elif isinstance(obj, list):
            for i, v in enumerate(obj[:10]):
                walk(v, f"{path}[{i}]")
        elif isinstance(obj, str) and obj:
            kind = "text"
            if "BEGIN" in obj and ("SEED" in obj or "JWT" in obj):
                kind = "creds-blob"
                blocks = _creds_blocks(obj)
                if blocks.get("jwt") and not found_jwt:
                    found_jwt = blocks["jwt"]
                if blocks.get("seed"):
                    seed_cands.extend(_seed_candidates(blocks["seed"]))
            elif _jwt_shaped(obj):
                kind = "jwt"
                if not found_jwt and "refresh" not in path.lower():
                    found_jwt = obj
            elif obj[:1] == "U" and 50 <= len(obj) <= 60:
                kind = "nkey"
                found_nkey = found_nkey or obj
            elif obj[:1] == "S" and 50 <= len(obj) <= 60:
                kind = "nkey-seed"
                seed_cands.extend(_seed_candidates(obj))
            elif re.search(r"private|seed", path, re.I):
                cands = _seed_candidates(obj)
                if cands:
                    kind = f"seed-bytes({len(cands)} cand)"
                    seed_cands.extend(cands)
            if obj.startswith(("ws://", "wss://")) and "url" in path.lower():
                urls_found.append(obj)  # official push cluster — not a secret
            shape.append({"path": path, "len": len(obj), "kind": kind})

    walk(data)

    seed = None
    seed_unverified = True
    if seed_cands:
        validated = _validated_seed(seed_cands, found_jwt, found_nkey)
        if validated:
            seed, seed_unverified = validated, False
        else:
            seed = seed_cands[0]
    return {"jwt": found_jwt, "nkey": found_nkey, "seed": seed,
            "seed_unverified": seed_unverified, "shape": shape,
            "urls": urls_found}


def collect_signed(isin: str, creds: dict, *, seconds: float = 5.0,
                   urls=None, ws_factory=None) -> dict:
    """Dump the symbol's market frames over a REAL signed push connection.

    Signs the server INFO nonce with the pusher's Ed25519 private key and
    CONNECTs with {jwt, nkey, sig} — the exact shape the AsaTrader app uses
    (the missing sig is why every unsigned variant got 'Authorization
    Violation')."""
    seed = creds.get("seed")
    jwt = creds.get("jwt")
    if not seed or not jwt:
        raise AsaWsError("pusher/nats gave no usable jwt/privateKey — "
                         "see the shape report above.")
    try:
        from nacl.signing import SigningKey
    except ImportError as e:
        raise AsaWsError(
            "PyNaCl is required for push auth — run: pip install -r requirements.txt") from e
    sk = SigningKey(seed)
    nkey = creds.get("nkey") or ""

    def signer(info_text: str) -> dict:
        nonce = _info_nonce(info_text)
        if not nonce:
            raise AsaWsError("Server INFO carried no nonce to sign.")
        sig = base64.urlsafe_b64encode(
            sk.sign(nonce.encode("utf-8")).signature).decode().rstrip("=")
        fields = {"jwt": jwt, "sig": sig}
        if nkey:
            fields["nkey"] = nkey
        return fields

    topics = [t.format(isin=isin) for t in TOPIC_TEMPLATES]
    errors: list[str] = []
    for url in (urls or creds.get("urls") or PUSH_URLS):
        try:
            out = _collect_one(url, topics, {}, {}, seconds, ws_factory, signer=signer)
        except Exception as e:  # noqa: BLE001 — try the next cluster node
            errors.append(f"{url}: {type(e).__name__}: {e}")
            continue
        if out.pop("rejected", False):
            err_text = next((f["text"] for f in out["frames"] if f["kind"] == "-ERR"), "")
            raise AsaWsError(f"Signed CONNECT refused: {err_text or '-ERR'}")
        for k in ("closed", "closed_why", "pong"):
            out.pop(k, None)
        out["auth"] = {"jwt": True, "nkey": bool(nkey),
                       "seed_unverified": bool(creds.get("seed_unverified"))}
        return out
    raise AsaWsError("All push servers failed — " + " | ".join(errors))


# ── price band (mdpThreshold) — strict parse, refuse on ambiguity ─
def find_threshold_frame(frames: list[dict], isin: str):
    """The payload text of the mdpThreshold.<isin> MSG frame, or None."""
    want = f"mdpThreshold.{isin}"
    for f in frames or []:
        if f.get("kind") in ("MSG", "HMSG") and f.get("subject") == want:
            return f.get("text") or ""
    return None


def _numbers_after_isin(text: str, isin: str) -> list:
    """Candidate numeric fields that follow the ISIN token in a CSV-ish frame."""
    parts = re.split(r"[;,\t|]", text)
    idx = -1
    for i, p in enumerate(parts):
        if isin in p:
            idx = i
            break
    out = []
    for p in (parts[idx + 1:] if idx >= 0 else parts):
        p = p.strip()
        if re.fullmatch(r"-?\d+", p):
            out.append(int(p))
    return out


def _first_numeric(data: dict, names: tuple) -> int | None:
    for name in names:
        v = data.get(name)
        if isinstance(v, (int, float)) and v > 0:
            return v
    return None


def parse_threshold(payload, isin: str) -> dict | None:
    """Strict best-effort parse of an mdpThreshold frame → {"low","high","how"}.

    Returns None unless exactly ONE plausible (low<high) adjacent numeric pair
    exists after the ISIN (span within sane daily-band limits) — an
    unconfirmed parse must NEVER become an order price. JSON frames are
    matched by known field names. The layout gets pinned hard after the first
    live dump; this safety-first parser refuses everything ambiguous."""
    text = payload.decode("utf-8", "replace") if isinstance(payload, bytes) else (payload or "")
    stripped = text.lstrip()
    if stripped.startswith("{"):
        try:
            data = json.loads(stripped)
        except ValueError:
            return None
        if isinstance(data, dict):
            low = _first_numeric(data, ("minAllowedPrice", "lowAllowedPrice",
                                        "psGelStaMin", "minPrice", "low", "min"))
            high = _first_numeric(data, ("maxAllowedPrice", "highAllowedPrice",
                                         "psGelStaMax", "maxPrice", "high", "max"))
            if low and high and 0 < low < high:
                return {"low": int(low), "high": int(high), "how": "json-names"}
        return None
    nums = _numbers_after_isin(text, isin)
    pairs = []
    for i in range(len(nums) - 1):
        lo, hi = nums[i], nums[i + 1]
        if 0 < lo < hi and 1.0 < (hi / lo) <= 1.5:
            pairs.append((lo, hi))
    if len(pairs) == 1:
        lo, hi = pairs[0]
        return {"low": lo, "high": hi, "how": "isin-adjacent-pair"}
    return None


def fetch_band(isin: str, creds: dict, *, seconds: float = 8.0,
               urls=None, ws_factory=None) -> dict:
    """Live-fetch the daily price band over the signed push connection.

    Returns {"low","high","how","raw","url"} — or raises AsaWsError, including
    when the frame is unparseable: an unconfirmed band is never returned."""
    out = collect_signed(isin, creds, seconds=seconds, urls=urls, ws_factory=ws_factory)
    raw = find_threshold_frame(out["frames"], isin)
    if raw is None:
        raise AsaWsError(
            f"No mdpThreshold.{isin} frame in {seconds:.0f}s — is the market "
            "open? (the band pushes during market hours)")
    parsed = parse_threshold(raw, isin)
    if not parsed:
        raise AsaWsError(
            f"mdpThreshold frame not parseable yet (layout unpinned): {raw[:120]!r}")
    parsed.update({"raw": raw[:300], "url": out["url"]})
    return parsed


# ── live capture (one command, no placeholders) ───────────────────
def capture_live(seconds: float = 30.0, out_dir: str = "artifacts",
                 url: str = "https://online.agah.com/") -> str:
    """Open AsaTrader in the saved profile and record WS + HTTP frames.

    The push (NATS) CONNECT fires on page load; the operator just leaves the
    watchlist (دیده‌بان) open until the recording ends. Saves
    artifacts/asa-network-<timestamp>.ndjson and returns its path.
    """
    import asa_capture  # reuse the recorder (agah-internal module)
    from playwright.sync_api import sync_playwright

    os.makedirs(out_dir, exist_ok=True)
    out_path = os.path.join(
        out_dir, f"asa-network-{time.strftime('%Y%m%d-%H%M%S')}.ndjson")
    recorder = asa_capture.TrafficRecorder()
    try:
        with sync_playwright() as pw:
            context = pw.chromium.launch_persistent_context(
                user_data_dir="chrome-profiles/asa", headless=False, viewport=None)
            page = context.pages[0] if context.pages else context.new_page()
            try:
                recorder.attach(page)  # BEFORE goto — the CONNECT fires on load
                try:  # context-level too: catches worker-scoped sockets (dedup by id)
                    context.on("websocket", recorder._on_websocket)
                except Exception:  # noqa: BLE001 — older Playwright
                    pass
                page.goto(url, wait_until="domcontentloaded")
                end = time.time() + seconds
                while time.time() < end:
                    page.wait_for_timeout(250)  # pump the sync-API dispatcher
            finally:
                try:
                    needles = _connect_values(recorder.records)
                    for rec in _storage_records(page, needles):
                        recorder.records.append(rec)
                    for rec in _cookie_records(context, needles):
                        recorder.records.append(rec)
                except Exception:  # noqa: BLE001 — page may be gone
                    pass
                try:
                    context.close()
                except Exception:  # noqa: BLE001 — window may already be closed
                    pass
    finally:
        recorder.dump(out_path)  # even on Ctrl+C — nothing is lost
    return out_path


# ── CLI ───────────────────────────────────────────────────────────
def main(argv=None) -> int:
    import argparse

    p = argparse.ArgumentParser(description="Agah push-server (NATS) probe — READ-ONLY.")
    p.add_argument("cmd", choices=["probe", "auth-check"])
    p.add_argument("--isin", help="probe: the symbol's ISIN (e.g. IRO1NOVN0001)")
    p.add_argument("--seconds", type=float, default=5.0, help="probe: listen time per variant (default 5)")
    p.add_argument("--session", default="asa-token.json", help="session cache file")
    p.add_argument("--capture", help="auth-check: analyze an existing asa_capture ndjson "
                                    "(omit to record a live one right now)")
    p.add_argument("--record-seconds", type=float, default=30.0,
                   help="auth-check: live recording time (default 30s)")
    args = p.parse_args(argv)

    if args.cmd == "auth-check":
        capture_path = args.capture
        if capture_path:
            import glob

            if not os.path.isfile(capture_path):
                print(f"Capture file not found: {capture_path}")
                print("Note: '<ts>' / '<timestamp>' in a command is a PLACEHOLDER — the real")
                print("file name looks like asa-network-20261214-184530.ndjson")
                existing = sorted(glob.glob(os.path.join("artifacts", "asa-network-*.ndjson")))
                if existing:
                    print("Captures found in artifacts/:")
                    for one in existing:
                        print(f"  {one}")
                    print(f"Use the newest:  python agah/asa_ws.py auth-check --capture {existing[-1]}")
                else:
                    print("No captures found — record one with a single command:")
                    print("  python agah/asa_ws.py auth-check")
                return 2
        else:
            print("Opening the browser to record one live push session…")
            print(f"For the next {args.record_seconds:.0f}s: just leave the watchlist open.")
            try:
                capture_path = capture_live(seconds=args.record_seconds)
            except Exception as e:  # noqa: BLE001 — friendly CLI errors
                print(f"Live recording failed: {e}")
                if "Executable doesn't exist" in str(e) or "playwright install" in str(e):
                    print("Playwright browsers are missing — run once:  python -m playwright install chromium")
                return 1
            print(f"Recorded → {capture_path}")
        try:
            with open(args.session, encoding="utf-8") as f:
                session = json.load(f)
        except (OSError, ValueError):
            session = {}
        try:
            report = auth_check(capture_path, session)
        except OSError as e:
            print(f"Cannot read capture {capture_path}: {e}")
            return 2
        print(json.dumps(report, ensure_ascii=False, indent=2))
        if report["matches"]:
            for m in report["matches"]:
                print(f"VERDICT: the real app sends session.{m['session_key']} "
                      f"as connect.{m['connect_key']}.")
        elif report["matches_by_prefix"]:
            for m in report["matches_by_prefix"]:
                print(f"VERDICT (truncated capture): session.{m['session_key']} "
                      f"~ connect.{m['connect_key']}.")
        elif report["connect_found"]:
            print("VERDICT: the CONNECT token matches NONE of the session tokens —")
            print("see token_source_in_http for the endpoint that issued it.")
        else:
            print("VERDICT: no CONNECT frame was recorded.")
            print(report["note"])
        for m in report.get("matches_storage", []):
            print(f"VERDICT: connect.{m['connect_key']} lives in "
                  f"{m['area']}.{m['key']} — push key material located.")
        for e in report.get("storage", []):
            for c in e.get("contains", []):
                print(f"VERDICT: {e['area']}.{e['key']} CONTAINS connect.{c} — "
                      "push key material located.")
        if report.get("storage") and not report.get("matches_storage"):
            keys = ", ".join(f"{e['area']}.{e['key']}" for e in report["storage"])
            print(f"Storage inventory (names only): {keys or '(empty)'}")
        if report.get("token_field_name_hints"):
            print("RESPONSES WITH PUSH-KEY-ISH FIELD NAMES (names only):")
            for h in report["token_field_name_hints"]:
                print(f"  {h['method']} {h['url']} -> {', '.join(h['fields'])}")
        if report.get("http_band_field_hints"):
            print("REST PRICE-BAND CANDIDATES (field names only):")
            for h in report["http_band_field_hints"]:
                print(f"  {h['method']} {h['url']} -> {', '.join(h['fields'])}")
        return 0

    if not args.isin:
        print("probe needs --isin (e.g. --isin IRO1NOVN0001)")
        return 2
    try:
        with open(args.session, encoding="utf-8") as f:
            session = json.load(f)
    except (OSError, ValueError):
        session = {}
    tokens = {k: session.get(k) for k in
              ("accessToken2", "accessToken", "refreshToken", "userIdentifier")}
    try:
        report = probe_auth(args.isin, tokens, seconds=args.seconds)
    except AsaWsError as e:
        print(f"push error: {e}")
        return 1
    print(json.dumps(report, ensure_ascii=False, indent=2)[:14000])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
