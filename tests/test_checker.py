"""HC: the checker passes a correct history and fails one hand-written bad history per rule H1 to H9."""

from checker import check
from duraq.engine import Config

CFG = Config(max_attempts=2, backoff_base_ms=100, backoff_cap_ms=1000)
P = b"job"


class History:
    def __init__(self) -> None:
        self.events: list[tuple] = []

    def op(self, op: str, args: tuple, reply=None, t: int = 0, outcome: str = "ok") -> "History":
        op_id = len(self.events)
        self.events.append(("invoke", t, op_id, op, args))
        self.events.append(("ok", t, op_id, reply) if outcome == "ok" else (outcome, t, op_id))
        return self

    def enqueue(self, job_id=1, key=b"k", status="OK", payload=P):
        return self.op("enqueue", (payload, key), (status, job_id))

    def lease(self, job_id=1, attempt=1, now=10, payload=P, lease_ms=1000):
        return self.op("lease", (1, lease_ms), ("OK", [(job_id, attempt, now + lease_ms, payload)]))

    def ack(self, job_id=1, attempt=1, status="OK", outcome="ok"):
        return self.op("ack", (job_id, attempt), (status, None), outcome=outcome)

    def nack(self, job_id=1, attempt=1, t=0, outcome="ok"):
        return self.op("nack", (job_id, attempt), ("OK", "retry"), t=t, outcome=outcome)

    def dead_list(self, *job_ids):
        return self.op("dead_list", (), ("OK", [(job_id, P) for job_id in job_ids]))


def rules(history: History) -> set[str]:
    return {line[:2] for line in check(history.events, CFG)}


def test_correct_history_passes():
    h = History().enqueue().enqueue(status="DUP").lease().nack(t=20).lease(attempt=2, now=200)
    h.ack(attempt=2, outcome="unknown").ack(attempt=2, status="GONE").dead_list()
    assert check(h.events, CFG) == []


def test_lease_reply_lost_and_crash_marker_pass():
    h = History().enqueue().op("lease", (1, 1000), outcome="unknown")
    h.events.append(("crash", 5))
    h.lease(attempt=2, now=2000).ack(attempt=2).dead_list()
    assert check(h.events, CFG) == []


def test_h1_lost_job():
    assert rules(History().enqueue().dead_list()) == {"H1"}


def test_h1_gone_counts_only_after_a_lost_removal():
    assert rules(History().enqueue().lease().ack(status="GONE").dead_list()) == {"H1"}
    assert rules(History().enqueue().lease().ack(outcome="unknown").ack(status="GONE").dead_list()) == set()


def test_h1_needs_a_final_dead_list():
    assert rules(History().enqueue().lease().ack()) == {"H1"}


def test_h2_phantom_payload():
    assert rules(History().enqueue().lease(payload=b"other").ack().dead_list()) == {"H2"}


def test_h2_payload_of_an_enqueue_with_unknown_outcome_is_allowed():
    h = History().op("enqueue", (P, b"k"), outcome="unknown").lease(job_id=4).ack(job_id=4).dead_list()
    assert rules(h) == set()
    h = History().op("enqueue", (P, b"k"), outcome="error").lease(job_id=4).ack(job_id=4).dead_list()
    assert rules(h) == {"H2"}


def test_h3_leased_after_ok_ack():
    assert rules(History().enqueue().lease().ack().lease(attempt=2, now=2000).dead_list()) == {"H3"}


def test_h3_a_lease_invoked_before_the_ack_completed_may_hold_the_job():
    h = History().enqueue()
    h.events += [("invoke", 0, 10, "lease", (1, 1000)), ("invoke", 0, 11, "ack", (1, 1)), ("ok", 0, 11, ("OK", None)),
                 ("ok", 0, 10, ("OK", [(1, 1, 1010, P)]))]
    assert rules(h.dead_list()) == set()


def test_h4_attempt_repeats():
    assert rules(History().enqueue().lease().lease(now=50).ack().dead_list()) == {"H4"}


def test_h4_one_attempt_in_two_overlapping_leases():
    """Two lease calls in flight at once that both get attempt 1: the order of completion cannot show it."""
    h = History().enqueue()
    h.events += [("invoke", 0, 10, "lease", (1, 1000)), ("invoke", 0, 11, "lease", (1, 1000)),
                 ("ok", 0, 10, ("OK", [(1, 1, 1010, P)])), ("ok", 0, 11, ("OK", [(1, 1, 1010, P)]))]
    assert rules(h.ack().dead_list()) == {"H4"}


def test_h5_ok_ack_after_a_higher_attempt_was_leased():
    assert rules(History().enqueue().lease().lease(attempt=2, now=2000).ack(attempt=1).dead_list()) == {"H5"}


def test_h6_attempt_above_max_attempts():
    h = History().enqueue().lease().lease(attempt=2, now=2000).lease(attempt=3, now=5000).ack(attempt=3)
    assert rules(h.dead_list()) == {"H6"}


def test_h6_leased_after_seen_dead():
    h = History().enqueue().lease().nack(t=20).dead_list(1).lease(attempt=2, now=2000).dead_list(1)
    assert rules(h) == {"H6"}


def test_h7_one_key_two_jobs():
    assert rules(History().enqueue().enqueue(job_id=2, status="DUP").dead_list(1, 2)) == {"H7"}


def test_h7_a_retry_after_a_lost_reply_made_a_second_job():
    h = History().op("enqueue", (P, b"k"), outcome="unknown").lease(job_id=1).ack(job_id=1)
    h.enqueue(job_id=2).lease(job_id=2).ack(job_id=2)
    assert rules(h.dead_list()) == {"H7"}


def test_h1_job_known_only_from_a_dup_reply():
    assert rules(History().enqueue(status="DUP").dead_list()) == {"H1"}


def test_h5_nack_after_a_higher_attempt_was_leased():
    h = History().enqueue().lease().lease(attempt=2, now=2000).nack(attempt=1, t=2500).ack(attempt=2)
    assert rules(h.dead_list()) == {"H5"}


def test_h8_h9_a_stale_nack_explains_nothing():
    h = History().enqueue().lease().op("nack", (1, 1), ("STALE", None), t=300).lease(attempt=2, now=500)
    assert rules(h.ack(attempt=2).dead_list()) == {"H8", "H9"}


def test_h8_regranted_before_deadline_plus_backoff():
    assert rules(History().enqueue().lease().lease(attempt=2, now=1050).ack(attempt=2).dead_list()) == {"H8"}


def test_h8_after_a_nack_counts_from_the_nack():
    h = History().enqueue().lease().nack(t=500).lease(attempt=2, now=550).ack(attempt=2).dead_list()
    assert rules(h) == {"H8"}
    h = History().enqueue().lease().nack(t=500).lease(attempt=2, now=600).ack(attempt=2).dead_list()
    assert rules(h) == set()


def test_h9_regranted_before_deadline_without_nack():
    # Lease 2 starts at 500, before the deadline 1010 of lease 1. H8 fails too: its bound is later.
    h = History().enqueue().lease().lease(attempt=2, now=500).ack(attempt=2).dead_list()
    assert rules(h) == {"H8", "H9"}


def test_h9_a_nack_with_unknown_outcome_explains_the_redelivery():
    h = History().enqueue().lease().nack(t=300, outcome="unknown").lease(attempt=2, now=500).ack(attempt=2)
    assert rules(h.dead_list()) == set()


def test_h1_uses_the_last_dead_list():
    h = History().enqueue().lease().nack(t=20).lease(attempt=2, now=200).op("nack", (1, 2), ("OK", "dead"))
    assert rules(h.dead_list(1).dead_list()) == {"H1"}  # dead once, then gone without a drop


def test_h8_h9_a_nack_of_an_earlier_attempt_explains_nothing():
    h = History().enqueue().lease().nack(t=20).lease(attempt=2, now=200).lease(attempt=3, now=400)
    h.ack(attempt=3).dead_list()
    cfg = Config(max_attempts=3, backoff_base_ms=100, backoff_cap_ms=1000)
    assert {line[:2] for line in check(h.events, cfg)} == {"H8", "H9"}


def test_h9_boundary_at_the_deadline():
    # Lease 1 ends at 1010. A grant at 1009 has no cause (H9); at 1010 it is only early for the backoff (H8).
    assert rules(History().enqueue().lease().lease(attempt=2, now=1009).ack(attempt=2).dead_list()) == {"H8", "H9"}
    assert rules(History().enqueue().lease().lease(attempt=2, now=1010).ack(attempt=2).dead_list()) == {"H8"}
