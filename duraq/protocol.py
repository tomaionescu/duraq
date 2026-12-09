"""Wire frames (DESIGN.md 5.6): u32 total_len | u16 header_len | header (UTF-8 JSON object) | payload.

total_len counts the bytes after itself. Requests and replies carry the engine's arguments and replies
(engine.py) in the header; job payloads travel as raw bytes after it.
"""

import json
import struct

PREFIX = struct.Struct("<IH")  # total_len, header_len
MAX_HEADER = 0xFFFF
MAX_PAYLOAD = 64 * 1024  # a request: one job payload
LIST_MAX = 256  # jobs in one lease or dead_list reply
MAX_REPLY = LIST_MAX * MAX_PAYLOAD
MAX_LEASE_MS = 24 * 3600 * 1000
FIELDS = {"enqueue": ("key",), "lease": ("n", "lease_ms"), "ack": ("job_id", "attempt"),
          "nack": ("job_id", "attempt"), "dead_list": (), "dead_drop": ("job_id",), "stats": ()}
BOUNDS = {"id": (0, 2**63 - 1), "n": (1, LIST_MAX), "lease_ms": (1, MAX_LEASE_MS), "job_id": (0, 2**64 - 1),
          "attempt": (0, 2**32 - 1)}


class FrameError(Exception):
    """The bytes are not a frame. The connection cannot be read further."""


def frame(header: dict, payload: bytes = b"") -> bytes:
    head = json.dumps(header, separators=(",", ":")).encode()
    if len(head) > MAX_HEADER:
        raise ValueError("header over 64 KiB")
    return PREFIX.pack(2 + len(head) + len(payload), len(head)) + head + payload


def parse(buf: bytes | bytearray, max_payload: int) -> tuple[dict, bytes, int] | None:
    """(header, payload, frame size) of the frame at the start of buf, or None if it is not complete yet.
    A frame that claims more than max_payload bytes is refused as soon as its prefix arrives."""
    if len(buf) < PREFIX.size:
        return None
    total, head_len = PREFIX.unpack_from(buf)
    if not 2 + head_len <= total <= 2 + head_len + max_payload:
        raise FrameError(f"frame of {total} bytes with a header of {head_len}")
    size = 4 + total
    if len(buf) < size:
        return None
    try:
        header = json.loads(bytes(buf[PREFIX.size:PREFIX.size + head_len]))
    except (ValueError, RecursionError) as e:  # bad UTF-8 or JSON, or arrays nested thousands deep
        raise FrameError(f"header is not JSON: {e!r}") from e
    if type(header) is not dict or not (header.get("id") is None or _fits(header["id"], "id")):
        raise FrameError("header is not an object with an integer id or null")
    return header, bytes(buf[PREFIX.size + head_len:size]), size


def _fits(value, name: str) -> bool:
    low, high = BOUNDS[name]
    return type(value) is int and low <= value <= high  # type(), so that true and 1.0 are refused


def request(rid: int, op: str, args: tuple) -> bytes:
    """Frame a call with the engine's arguments, without now. enqueue's args are (payload, key)."""
    if op == "enqueue":
        return frame({"id": rid, "op": op, "key": args[1].decode()}, args[0])
    return frame({"id": rid, "op": op, **dict(zip(FIELDS[op], args))})


def request_args(header: dict, payload: bytes) -> tuple[str, tuple]:
    """The inverse of request. Raises ValueError for an unknown op or a missing or out-of-range field."""
    op = header.get("op")
    if type(op) is not str or op not in FIELDS:  # a list or an object cannot even be looked up
        raise ValueError(f"unknown op {op!r}")
    if op == "enqueue":
        key = header.get("key", "")
        if type(key) is not str:
            raise ValueError("key must be a string")
        return op, (payload, key.encode())
    if payload:
        raise ValueError(f"{op} takes no payload")
    if not all(_fits(header.get(name), name) for name in FIELDS[op]):
        raise ValueError(f"{op} needs integer fields {FIELDS[op]} in range")
    return op, tuple(header[name] for name in FIELDS[op])


def reply(rid: int, op: str, result: tuple[str, object], now: int) -> bytes:
    """Frame an engine reply (status, value). A list is cut to LIST_MAX jobs; lease_ms is deadline - now."""
    status, value = result
    header: dict = {"id": rid, "status": status}
    payloads: list[bytes] = []
    if op == "lease" and status == "OK":
        value = value[:LIST_MAX]
        header["jobs"] = [[job_id, attempt, deadline - now, len(p), deadline] for job_id, attempt, deadline, p in value]
        payloads = [job[3] for job in value]
    elif op == "dead_list" and status == "OK":
        value = value[:LIST_MAX]
        header["jobs"] = [[job_id, len(p)] for job_id, p in value]
        payloads = [p for _, p in value]
    elif value is not None:
        header["value"] = value  # a job id, "retry" or "dead", or the stats object
    return frame(header, b"".join(payloads))


def reply_value(op: str, header: dict, payload: bytes) -> tuple[str, object]:
    """The inverse of reply: (status, value) as the engine returned it. lease jobs are (id, attempt, deadline, payload)."""
    if "jobs" not in header:
        return header["status"], header.get("value")
    jobs, off = [], 0
    for job in header["jobs"]:
        size = job[3] if op == "lease" else job[1]
        p, off = payload[off:off + size], off + size
        jobs.append((job[0], job[1], job[4], p) if op == "lease" else (job[0], p))
    return header["status"], jobs
