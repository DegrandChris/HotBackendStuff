"""
Failure-injection tests: dropped messages, lost client answers and
crashed leaders.
"""

from HotBackend.src.Messages import BackendReply, BackendRequest
from HotBackend.src.Mode import ProtocolMode
from HotBackend.src.Orchestrator import Orchestrator


WORKLOAD = [
    ("SET", 10),
    ("ADD", 2),
    ("MULT", 3),
    ("ADD", 4),
]

EXPECTED = {
    1: 10,
    2: 12,
    3: 36,
    4: 40,
}

FAST = {
    "view_timeout": 10,
    "retry_interval": 3,
    "reply_retry_interval": 5,
    "client_retry_interval": 8,
}


def test_dropped_backend_request_is_retried():
    orchestrator = Orchestrator(
        mode=ProtocolMode.optimized(),
        **FAST
    )

    dropped = {"count": 0}

    def drop_first_broadcast(sender, receiver, message):
        if isinstance(message, BackendRequest) and dropped["count"] < 4:
            dropped["count"] += 1
            return True
        return False

    orchestrator.network.drop_filter = drop_first_broadcast
    orchestrator.submit(WORKLOAD)

    result = orchestrator.run(max_ticks=3000)

    assert result["client_results"] == EXPECTED
    assert dropped["count"] == 4
    assert result["ticks"] > 0


def test_dropped_backend_reply_is_retried():
    orchestrator = Orchestrator(
        mode=ProtocolMode.optimized(),
        **FAST
    )

    dropped = {"count": 0}

    def drop_first_broadcast(sender, receiver, message):
        if (
            isinstance(message, BackendReply)
            and receiver < 4
            and dropped["count"] < 4
        ):
            dropped["count"] += 1
            return True
        return False

    orchestrator.network.drop_filter = drop_first_broadcast
    orchestrator.submit([("ADD", 2)])

    result = orchestrator.run(max_ticks=3000)

    assert result["client_results"] == {1: 2}
    assert dropped["count"] == 4
    assert result["ticks"] > 0


def test_lost_client_result_is_recovered():
    orchestrator = Orchestrator(
        mode=ProtocolMode.optimized(),
        **FAST
    )

    dropped = {"count": 0}

    def drop_first_results(sender, client_id, result_qc):
        if dropped["count"] < 5:
            dropped["count"] += 1
            return True
        return False

    orchestrator.network.client_drop_filter = drop_first_results
    orchestrator.submit([("ADD", 2)])

    result = orchestrator.run(max_ticks=3000)

    assert result["client_results"] == {1: 2}
    assert dropped["count"] == 5
    assert result["ticks"] > 0


def test_single_a_replica_crash():
    for crash_id in range(4):
        orchestrator = Orchestrator(
            mode=ProtocolMode.optimized(),
            **FAST
        )
        orchestrator.crash(crash_id)
        orchestrator.submit(WORKLOAD)

        result = orchestrator.run(max_ticks=3000)

        assert result["client_results"] == EXPECTED


def test_single_b_replica_crash():
    for crash_id in range(4, 8):
        orchestrator = Orchestrator(
            mode=ProtocolMode.optimized(),
            **FAST
        )
        orchestrator.crash(crash_id)
        orchestrator.submit(WORKLOAD)

        result = orchestrator.run(max_ticks=3000)

        assert result["client_results"] == EXPECTED


def test_naive_mode_survives_crashes():
    for crash_id in [0, 4]:
        orchestrator = Orchestrator(
            mode=ProtocolMode.naive(),
            **FAST
        )
        orchestrator.crash(crash_id)
        orchestrator.submit(WORKLOAD)

        result = orchestrator.run(max_ticks=3000)

        assert result["client_results"] == EXPECTED


def test_small_random_drop_rate():
    for mode in [ProtocolMode.optimized(), ProtocolMode.naive()]:
        orchestrator = Orchestrator(
            mode=mode,
            fail_rate=0.02,
            seed=0,
            **FAST
        )
        orchestrator.submit(WORKLOAD)

        result = orchestrator.run(max_ticks=4000)

        assert result["client_results"] == EXPECTED
