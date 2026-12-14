"""Minimal NATS-over-WebSocket probe for Agah's push servers (npush*.agah.ir).

Purpose: fetch live market-data frames — notably ``mdpThreshold.<ISIN>``,
the daily price band (سقف/کف قیمت) — and DUMP them so the exact frame
layout can be pinned against real data. Everything here is READ-ONLY: we
only SUBscribe, never PUBLISH.

Protocol facts (from the 2026-12-14 capture): the server is plain NATS 2.11
(``INFO`` with ``auth_required: true``); the client sends ``CONNECT`` with a
short-lived JWT, ``PING``, then ``SUB <topic> <sid>`` lines. The NATS JWT is
best identified as ``accessToken2`` from the login response (8-hour expiry,
``tags: [uaId]`` — matches the captured CONNECT token). If a server frame
does not follow the standard NATS text framing it is preserved as a raw
hex/text dump — that dump is the ground truth for the parser.
"""

from __future__ import annotations

import json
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
    ("MSG"/"HMSG", subject, payload_bytes) or ("PING"/"-ERR", "", line);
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
        if verb == b"PING":
            out.append(("PING", "", b""))
            buffer = rest
            continue
        if verb in (b"PONG", b"+OK", b"INFO"):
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


def _default_ws_factory(url: str):
    import websocket  # lazy — websocket-client package

    ws = websocket.create_connection(url, timeout=1.0)
    return ws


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
            return _collect_one(url, topics, nats_jwt, seconds, ws_factory)
        except Exception as e:  # noqa: BLE001 — try the next cluster node
            errors.append(f"{url}: {e.__class__.__name__}: {e}")
    raise AsaWsError("All push servers failed — " + " | ".join(errors))


def _collect_one(url: str, topics: list[str], nats_jwt: str,
                 seconds: float, ws_factory) -> dict:
    factory = ws_factory or _default_ws_factory
    ws = factory(url)
    frames: list[dict] = []
    try:
        info = ws.recv()
        if isinstance(info, bytes):
            info = info.decode("utf-8", "replace")
        if not str(info).startswith("INFO"):
            frames.append({"kind": "pre-info", "subject": "", "text": str(info)[:500], "hex": ""})
        connect = {"verbose": False, "pedantic": False, "protocol": 1,
                   "no_responders": True, "jwt": nats_jwt}
        ws.send("CONNECT " + json.dumps(connect) + "\r\n")
        ws.send("PING\r\n")
        for sid, topic in enumerate(topics, 1):
            ws.send(f"SUB {topic} {sid}\r\n")

        buffer = b""
        deadline = time.time() + seconds
        while time.time() < deadline:
            try:
                chunk = ws.recv()
            except Exception:  # noqa: BLE001 — per-recv timeout; keep polling
                continue
            if isinstance(chunk, str):
                chunk = chunk.encode("utf-8")
            buffer += chunk
            msgs, buffer = nats_parse(buffer)
            for kind, subject, payload in msgs:
                if kind == "PING":
                    ws.send("PONG\r\n")
                    continue
                frames.append(_frame_record(kind, subject, payload))
        if buffer:
            frames.append(_raw_record(buffer))
    finally:
        try:
            ws.close()
        except Exception:  # noqa: BLE001
            pass
    return {"url": url, "topics": topics, "frames": frames, "error": None}
