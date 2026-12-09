"""CODEC for the wire frames of DESIGN.md 5.6: round trips, damaged and truncated frames, hostile lengths."""

import json
import struct

import pytest
from hypothesis import given
from hypothesis import strategies as st

from duraq import protocol
from duraq.protocol import FrameError, frame, parse, reply, reply_value, request, request_args

ints = st.integers(0, 2**32 - 1)
keys = st.text(max_size=20).filter(lambda k: len(k.encode()) <= 64).map(str.encode)
calls = st.one_of(
    st.tuples(st.just("enqueue"), st.tuples(st.binary(max_size=300), keys)),
    st.tuples(st.just("lease"), st.tuples(st.integers(1, protocol.LIST_MAX), st.integers(1, protocol.MAX_LEASE_MS))),
    st.tuples(st.sampled_from(["ack", "nack"]), st.tuples(st.integers(0, 2**64 - 1), ints)),
    st.tuples(st.just("dead_drop"), st.tuples(st.integers(0, 2**64 - 1))),
    st.tuples(st.sampled_from(["dead_list", "stats"]), st.just(())))


@given(st.integers(0, 2**63 - 1), calls)
def test_request_round_trip(rid, call):
    op, args = call
    data = request(rid, op, args)
    header, payload, size = parse(data + b"next", protocol.MAX_PAYLOAD)
    assert size == len(data) and header["id"] == rid
    assert request_args(header, payload) == (op, args)


replies = st.one_of(
    st.tuples(st.just("enqueue"), st.tuples(st.sampled_from(["OK", "DUP"]), st.integers(1, 2**64 - 1))),
    st.tuples(st.just("lease"), st.tuples(st.just("OK"), st.lists(
        st.tuples(st.integers(1, 2**64 - 1), ints, st.integers(10**12, 2 * 10**12), st.binary(max_size=50)),
        max_size=protocol.LIST_MAX))),
    st.tuples(st.just("dead_list"), st.tuples(st.just("OK"), st.lists(
        st.tuples(st.integers(1, 2**64 - 1), st.binary(max_size=50)), max_size=protocol.LIST_MAX))),
    st.tuples(st.just("nack"), st.tuples(st.just("OK"), st.sampled_from(["retry", "dead"]))),
    st.tuples(st.just("stats"), st.tuples(st.just("OK"), st.fixed_dictionaries({"jobs": ints, "leased": ints}))),
    st.tuples(st.sampled_from(list(protocol.FIELDS)),
              st.tuples(st.sampled_from(["STALE", "GONE", "BUSY", "BAD_REQUEST"]), st.none())))


@given(st.integers(0, 2**63 - 1), replies)
def test_reply_round_trip(rid, case):
    op, result = case
    header, payload, _ = parse(reply(rid, op, result, now=10**12), protocol.MAX_REPLY)
    assert header["id"] == rid and reply_value(op, header, payload) == result


def test_lease_reply_gives_lease_ms_relative_to_now():
    header, _, _ = parse(reply(1, "lease", ("OK", [(7, 2, 5000, b"p")]), now=1000), protocol.MAX_REPLY)
    assert header["jobs"] == [[7, 2, 4000, 1, 5000]]


def test_long_lists_are_cut():
    jobs = [(i, 1, 100, b"x") for i in range(1, protocol.LIST_MAX + 10)]
    header, payload, _ = parse(reply(1, "lease", ("OK", jobs), now=0), protocol.MAX_REPLY)
    assert reply_value("lease", header, payload) == ("OK", jobs[:protocol.LIST_MAX])


@pytest.mark.parametrize("op, job", [("lease", lambda i, p: (i, 1, 9, p)), ("dead_list", lambda i, p: (i, p))])
def test_list_replies_are_cut_to_list_max_and_fit_max_reply(op, job):
    jobs = [job(i, b"x" * protocol.MAX_PAYLOAD) for i in range(protocol.LIST_MAX + 1)]
    header, payload, _ = parse(reply(1, op, ("OK", jobs), 0), protocol.MAX_REPLY)
    assert len(reply_value(op, header, payload)[1]) == protocol.LIST_MAX


@given(calls, st.data())
def test_every_truncated_frame_waits(call, data):
    whole = request(1, *call)
    cut = data.draw(st.integers(0, len(whole) - 1))
    assert parse(whole[:cut], protocol.MAX_PAYLOAD) is None


@given(calls, st.data())
def test_every_damaged_frame_is_refused_or_parsed_whole(call, data):
    """Any single changed byte gives a FrameError, an incomplete frame, a frame that request_args refuses,
    or a frame that parses; never another exception. A changed length is caught by the bounds or by JSON."""
    whole = bytearray(request(1, *call))
    i = data.draw(st.integers(0, len(whole) - 1))
    whole[i] ^= data.draw(st.integers(1, 255))
    try:
        got = parse(whole, protocol.MAX_PAYLOAD)
    except FrameError:
        return
    if got is not None:
        try:
            request_args(got[0], got[1])
        except ValueError:
            pass


@given(st.binary(max_size=200))
def test_arbitrary_bytes_raise_only_frame_error(data):
    try:
        got = parse(data, protocol.MAX_PAYLOAD)
    except FrameError:
        return
    if got is not None:
        try:
            request_args(got[0], got[1])
        except ValueError:
            pass


@pytest.mark.parametrize("total,head", [(2**32 - 1, 10), (2 + 10 + protocol.MAX_PAYLOAD + 1, 10), (1, 0), (5, 10)])
def test_hostile_lengths_are_refused_from_the_prefix_alone(total, head):
    with pytest.raises(FrameError):
        parse(struct.pack("<IH", total, head), protocol.MAX_PAYLOAD)


def test_the_largest_request_fits():
    data = frame({"id": 1, "op": "enqueue", "key": "k"}, bytes(protocol.MAX_PAYLOAD))
    assert parse(data, protocol.MAX_PAYLOAD)[2] == len(data)
    with pytest.raises(FrameError):
        parse(frame({"id": 1, "op": "enqueue", "key": "k"}, bytes(protocol.MAX_PAYLOAD + 1)), protocol.MAX_PAYLOAD)


# The 60,000 brackets catch a missing RecursionError catch only on Python 3.10; newer json does not recurse.
@pytest.mark.parametrize("head", [b"[1]", b"{\"id\": [7]}", b"{\"id\": true}", b"{\"id\": -1}", b"{\"id\": 1.0}",
                                  b"{\"id\": \"7\"}", b"\xff\xfe", b"[" * 60000, b"{\"id\": 2" + b"0" * 30 + b"}",
                                  b"{\"id\": %d}" % 2**63])
def test_bad_headers_are_frame_errors(head):
    with pytest.raises(FrameError):
        parse(struct.pack("<IH", 2 + len(head), len(head)) + head, protocol.MAX_PAYLOAD)


@pytest.mark.parametrize("header,payload", [
    ({"op": "nope"}, b""), ({"op": "lease", "n": 0, "lease_ms": 5}, b""),
    ({"op": "lease", "n": protocol.LIST_MAX + 1, "lease_ms": 5}, b""),
    ({"op": "lease", "n": 1, "lease_ms": protocol.MAX_LEASE_MS + 1}, b""), ({"op": "lease", "n": 1}, b""),
    ({"op": "ack", "job_id": 1, "attempt": True}, b""), ({"op": "ack", "job_id": 2**64, "attempt": 1}, b""),
    ({"op": "ack", "job_id": 1, "attempt": 2**32}, b""), ({"op": "nack", "job_id": "1", "attempt": 1}, b""),
    ({"op": "stats"}, b"x"), ({"op": "enqueue", "key": 5}, b""), ({"op": "enqueue", "key": "\ud800"}, b""),
    ({"op": []}, b""), ({"op": {}}, b"")])
def test_bad_arguments_are_refused(header, payload):
    with pytest.raises(ValueError):
        request_args({"id": 1, **header}, payload)


def test_a_header_without_an_id_is_a_frame_whose_reply_has_id_null():
    """The server can still answer it, so it is a bad request, not a broken stream."""
    head = b"{\"op\": 1}"
    header, _, _ = parse(struct.pack("<IH", 2 + len(head), len(head)) + head, protocol.MAX_PAYLOAD)
    assert header.get("id") is None
    with pytest.raises(ValueError):
        request_args(header, b"")


def test_enqueue_without_key_has_an_empty_key():
    assert request_args({"id": 1, "op": "enqueue"}, b"p") == ("enqueue", (b"p", b""))


def test_frame_layout():
    data = frame({"id": 7, "op": "stats"})
    head = json.dumps({"id": 7, "op": "stats"}, separators=(",", ":")).encode()
    assert data == struct.pack("<IH", 2 + len(head), len(head)) + head
    with pytest.raises(ValueError):
        frame({"id": 1, "x": "y" * 70000})
