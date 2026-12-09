"""HC: check a client-side history against rules H1 to H9 of DESIGN.md 9.3.

A history is a list of events, in the order they happened:

    ("invoke", time, op_id, op, args)   ops and args as in Engine, without `now`
    ("ok", time, op_id, reply)          reply is (status, value) as the Engine returned it
    ("error", time, op_id)              the request was refused and not run (server down)
    ("unknown", time, op_id)            the reply was lost: the op may or may not have run
    ("crash", time)                     the server crashed

Times are the host's wall clock, which may jump. Rules on time compare server times taken from
lease replies (grant = deadline - lease_ms) with each other, and with the invoke time of a nack,
which the server read at or before it processed that nack.
"""


class Op:
    def __init__(self, op: str, args: tuple, start: int, time: int) -> None:
        self.op, self.args, self.start, self.time = op, args, start, time
        self.end: int | None = None  # index of the completion event
        self.outcome: str | None = None  # "ok", "error", "unknown"; None if it never completed
        self.reply: tuple | None = None

    def status(self) -> str | None:
        return self.reply[0] if self.reply else None


def lost_enqueues(history: list[tuple]) -> int:
    """Keys whose enqueue ran but lost its reply: a retry got DUP, and no enqueue of the key got OK."""
    ops = {e[2]: e for e in history if e[0] == "invoke"}
    statuses: dict[bytes, set] = {}
    for e in history:
        if e[0] == "ok" and ops[e[2]][3] == "enqueue":
            statuses.setdefault(ops[e[2]][4][1], set()).add(e[3][0])
    return sum("DUP" in s and "OK" not in s for s in statuses.values())


def backoff(cfg, k: int) -> int:
    return min(cfg.backoff_base_ms * 2 ** (k - 1), cfg.backoff_cap_ms)


def check(history: list[tuple], cfg) -> list[str]:
    """Return the broken rules, one line each. The last dead_list reply is taken as the drained end state."""
    ops: dict[int, Op] = {}
    for i, event in enumerate(history):
        if event[0] == "invoke":
            ops[event[2]] = Op(event[3], event[4], i, event[1])
        elif event[0] != "crash":
            op = ops[event[2]]
            op.end, op.outcome = i, event[0]
            op.reply = event[3] if event[0] == "ok" else None
    # One entry per job in each lease reply: (op, job_id, attempt, deadline, payload).
    leases = [(op, *item) for op in ops.values() if op.op == "lease" and op.status() == "OK" for item in op.reply[1]]
    by_job: dict[int, list] = {}
    for lease in sorted(leases, key=lambda lease: lease[0].end):
        by_job.setdefault(lease[1], []).append(lease)
    bad = []
    _no_loss(ops, bad)
    _no_phantom(ops, leases, bad)
    acked = _first(ops, "ack", lambda op: [op.args[0]])
    seen_dead = _first(ops, "dead_list", lambda op: [job_id for job_id, _ in op.reply[1]])
    for op, job_id, attempt, _, _ in leases:
        if op.start > acked.get(job_id, len(history)):
            bad.append(f"H3: job {job_id} leased (attempt {attempt}) after an OK ack")
        if op.start > seen_dead.get(job_id, len(history)):
            bad.append(f"H6: job {job_id} leased (attempt {attempt}) after it was seen dead")
    for job_id, items in by_job.items():
        attempts = [item[2] for item in items]
        if len(set(attempts)) < len(attempts) or any(
                a[2] >= b[2] for a in items for b in items if a[0].end < b[0].start):
            bad.append(f"H4: job {job_id} lease attempts {attempts} repeat, or one went back")
        if max(attempts) > cfg.max_attempts:
            bad.append(f"H6: job {job_id} leased on attempt {max(attempts)} > max_attempts {cfg.max_attempts}")
    for op in ops.values():
        if op.op in ("ack", "nack") and op.status() == "OK":
            job_id, attempt = op.args
            for later_op, _, a, _, _ in by_job.get(job_id, []):
                if a > attempt and later_op.end < op.start:
                    bad.append(f"H5: {op.op} of job {job_id} attempt {attempt} returned OK after attempt {a}")
                    break
    _keys(ops, leases, bad)
    _redelivery(ops, by_job, cfg, bad)
    return bad


def _first(ops: dict[int, Op], kind: str, jobs) -> dict[int, int]:
    """job_id -> index of the first OK reply of this kind whose jobs(op) names the job."""
    first: dict[int, int] = {}
    for op in sorted((op for op in ops.values() if op.op == kind and op.status() == "OK"), key=lambda op: op.end):
        for job_id in jobs(op):
            first.setdefault(job_id, op.end)
    return first


def _no_loss(ops: dict[int, Op], bad: list[str]) -> None:
    """H1, drained form: every job with an OK or DUP enqueue is removed, or dead in the last dead_list."""
    enqueued = [op.reply[1] for op in ops.values() if op.op == "enqueue" and op.status() in ("OK", "DUP")]
    removal = [op for op in ops.values() if op.op in ("ack", "dead_drop")]
    removed = {op.args[0] for op in removal if op.status() == "OK"}
    unsure = {op.args[0] for op in removal if op.outcome == "unknown"}
    # GONE means the job no longer exists; it counts only after a removal whose outcome was lost.
    removed |= {op.args[0] for op in removal if op.status() == "GONE" and op.args[0] in unsure}
    final = [op for op in ops.values() if op.op == "dead_list" and op.status() == "OK"]
    if not final:
        bad.append("H1: the history has no final dead_list")
        return
    dead = {job_id for job_id, _ in max(final, key=lambda op: op.end).reply[1]}
    for job_id in dict.fromkeys(enqueued):
        if job_id not in removed and job_id not in dead:
            bad.append(f"H1: job {job_id} was enqueued and is neither removed nor dead at the end")


def _no_phantom(ops: dict[int, Op], leases: list, bad: list[str]) -> None:
    """H2: a leased job carries the payload of an enqueue that returned OK, or that may have run."""
    known = {op.reply[1]: op.args[0] for op in ops.values() if op.op == "enqueue" and op.status() == "OK"}
    maybe = {op.args[0] for op in ops.values()
             if op.op == "enqueue" and (op.outcome in ("unknown", None) or op.status() == "DUP")}
    for _, job_id, attempt, _, payload in leases:
        if known.get(job_id, payload) != payload or (job_id not in known and payload not in maybe):
            bad.append(f"H2: job {job_id} leased with a payload no enqueue sent")


def _keys(ops: dict[int, Op], leases: list, bad: list[str]) -> None:
    """H7: all OK and DUP replies for one key carry one job_id, and a leased job with the payload of a key
    is that job. The second part sees a retry after a lost reply that made a second job. It assumes that
    each key is sent with one payload of its own, as in the simulation."""
    ids: dict[bytes, list[int]] = {}
    for op in ops.values():
        if op.op == "enqueue" and op.args[1] and op.status() in ("OK", "DUP"):
            ids.setdefault(op.args[1], []).append(op.reply[1])
    for key, job_ids in ids.items():
        if len(set(job_ids)) > 1:
            bad.append(f"H7: key {key!r} got job_ids {job_ids}")
    key_of = {op.args[0]: op.args[1] for op in ops.values() if op.op == "enqueue" and op.args[1]}
    for _, job_id, _, _, payload in leases:
        key = key_of.get(payload)
        if key in ids and job_id not in ids[key]:
            bad.append(f"H7: job {job_id} leased with the payload of key {key!r}, which is job {ids[key][0]}")


def _redelivery(ops: dict[int, Op], by_job: dict[int, list], cfg, bad: list[str]) -> None:
    """H8 (backoff) and H9 (cause) for each pair of leases k, k+1 of a job that were both seen."""
    for job_id, items in by_job.items():
        first = {}
        for item in items:
            first.setdefault(item[2], item)
        for k, (op, _, _, deadline, _) in sorted(first.items()):
            if k + 1 not in first:
                continue
            next_op, _, _, next_deadline, _ = first[k + 1]
            granted = next_deadline - next_op.args[1]  # the server's now
            nacks = [n.time for n in ops.values() if n.op == "nack" and n.args == (job_id, k)
                     and (n.status() == "OK" or n.outcome in ("unknown", None))]
            ended = min([deadline] + nacks)
            if granted < ended + backoff(cfg, k):
                bad.append(f"H8: job {job_id} attempt {k + 1} granted at {granted}, before {ended} + backoff")
            if granted < deadline and not nacks:
                bad.append(f"H9: job {job_id} attempt {k + 1} granted at {granted}, before the deadline "
                           f"{deadline} of attempt {k}, with no nack")
