"""
End-to-end and certificate tests for the two-group protocol.
"""

import copy

from common.QC import QC
from common.ResultVote import ResultVote, result_statement
from common.create_genesis import create_genesis

from HotBackend.src.Messages import NewViewMessage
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


def run_workload(mode=None, operations=None, **kwargs):
    max_ticks = kwargs.pop("max_ticks", 3000)
    orchestrator = Orchestrator(mode=mode, **kwargs)
    orchestrator.submit(operations or WORKLOAD)
    result = orchestrator.run(max_ticks=max_ticks)
    return orchestrator, result


def test_optimized_happy_path():
    orchestrator, result = run_workload(
        mode=ProtocolMode.optimized()
    )

    assert result["client_results"] == EXPECTED
    assert result["client_received_order"] == [1, 2, 3, 4]
    assert result["client_rejected"] == 0
    assert orchestrator.client.is_done()


def test_naive_happy_path():
    orchestrator, result = run_workload(
        mode=ProtocolMode.naive()
    )

    assert result["client_results"] == EXPECTED
    assert result["client_received_order"] == [1, 2, 3, 4]
    assert result["client_rejected"] == 0


def test_optimized_skips_precommit_outside_a1():
    _, optimized = run_workload(
        mode=ProtocolMode.optimized(),
        operations=[("ADD", 2)]
    )
    _, naive = run_workload(
        mode=ProtocolMode.naive(),
        operations=[("ADD", 2)]
    )

    # A1 always runs normal 3-phase HotStuff: four broadcast messages and
    # four vote messages = 8 PRECOMMIT messages.
    assert optimized["metrics"]["per_type"]["PRECOMMIT"] == 8

    # The naive baseline runs PRECOMMIT in A1, B and A2: 24 messages.
    assert naive["metrics"]["per_type"]["PRECOMMIT"] == 24


def test_leader_fanout_saves_cross_group_messages():
    _, optimized = run_workload(
        mode=ProtocolMode.optimized(),
        operations=[("ADD", 2)]
    )
    _, naive = run_workload(
        mode=ProtocolMode.naive(),
        operations=[("ADD", 2)]
    )

    # Optimized: A leader -> 4 B replicas, B leader -> 4 A replicas.
    assert optimized["metrics"]["cross_group"] == 8

    # Naive: every A -> every B and every B -> every A.
    assert naive["metrics"]["cross_group"] == 32


def test_certificate_statement_binds_result():
    genesis, genesis_qc = create_genesis("GENESIS_TEST")
    commit_qc = QC(
        "COMMIT",
        1,
        genesis,
        {},
        aggregate_signature=None
    )

    statement_a = result_statement(
        "client", 1, genesis.id, "result-a", commit_qc
    )
    statement_b = result_statement(
        "client", 1, genesis.id, "result-b", commit_qc
    )

    assert statement_a != statement_b

    vote_a = ResultVote(
        sender=0,
        client_id="client",
        request_id=1,
        node_id=genesis.id,
        result="result-a",
        commit_qc=commit_qc,
        partial_signature="sig-a"
    )
    vote_b = ResultVote(
        sender=0,
        client_id="client",
        request_id=1,
        node_id=genesis.id,
        result="result-b",
        commit_qc=commit_qc,
        partial_signature="sig-b"
    )

    assert vote_a.get_tuple_string() != vote_b.get_tuple_string()


def test_view_change_watermark_is_adopted():
    orchestrator = Orchestrator(
        mode=ProtocolMode.optimized(),
        view_timeout=10,
        retry_interval=3,
        reply_retry_interval=5,
        client_retry_interval=8
    )
    orchestrator.submit([("ADD", 2)])
    orchestrator.run(max_ticks=1000)

    leader = orchestrator.b_replicas[
        orchestrator.config_b.get_leader_index(
            orchestrator.b_replicas[0].viewNumber
        )
    ]

    leader.newViewMessages.clear()

    message = NewViewMessage(
        qc=leader.prepareQC,
        view_number=leader.viewNumber - 1,
        sender=orchestrator.b_replicas[0].id,
        watermark=7
    )

    leader.handle_new_view(message)

    assert leader.watermark >= 7


def test_replayed_backend_request_does_not_execute_again():
    orchestrator = Orchestrator(
        mode=ProtocolMode.optimized(),
        view_timeout=10,
        retry_interval=3,
        reply_retry_interval=5,
        client_retry_interval=8
    )
    orchestrator.submit([("ADD", 2)])
    orchestrator.run(max_ticks=1000)

    request = None
    sender = None

    for replica in orchestrator.a_replicas:
        if (1000, 1) in replica.backend_requests:
            request = replica.backend_requests[(1000, 1)]
            sender = replica.id
            break

    assert request is not None

    before = [
        len(replica.executedCommands)
        for replica in orchestrator.b_replicas
    ]

    for replica in orchestrator.b_replicas:
        orchestrator.network.send(sender, replica.id, request)

    orchestrator.network.process_all()

    after = [
        len(replica.executedCommands)
        for replica in orchestrator.b_replicas
    ]

    assert after == before

    for replica in orchestrator.b_replicas:
        if replica.watermark >= 1:
            assert 1 in replica.replies


def test_tampered_final_result_is_rejected():
    orchestrator = Orchestrator(mode=ProtocolMode.optimized())
    orchestrator.submit([("ADD", 2)])
    orchestrator.run(max_ticks=1000)

    request_key = (1000, 1)
    final_qc = orchestrator.a_replicas[0].final_results[request_key]

    tampered = copy.deepcopy(final_qc)
    tampered.result = "tampered"

    orchestrator.client.results.clear()
    orchestrator.client.received_order.clear()
    orchestrator.client.receive_result(tampered)

    assert orchestrator.client.results == {}
    assert len(orchestrator.client.rejected) == 1


def test_many_sequential_requests():
    operations = [("ADD", 1) for _ in range(10)]
    expected = {
        request_id: request_id
        for request_id in range(1, 11)
    }

    for mode in [ProtocolMode.optimized(), ProtocolMode.naive()]:
        _, result = run_workload(
            mode=mode,
            operations=operations,
            max_ticks=5000,
            view_timeout=15,
            retry_interval=4,
            reply_retry_interval=8,
            client_retry_interval=12
        )

        assert result["client_results"] == expected
        assert result["client_received_order"] == list(range(1, 11))


def test_duplicate_client_request_uses_cached_result():
    orchestrator = Orchestrator(
        mode=ProtocolMode.optimized(),
        view_timeout=10,
        retry_interval=3,
        reply_retry_interval=5,
        client_retry_interval=8
    )
    orchestrator.submit([("ADD", 2)])
    orchestrator.run(max_ticks=1000)

    executed_before = [
        len(replica.executedCommands)
        for replica in orchestrator.b_replicas
    ]

    command = orchestrator.client.pending_command
    # The client already completed the request; rebuild the same command.
    from common.Command import Command

    command = Command(
        client_id=1000,
        request_id=1,
        operation=("ADD", 2)
    )

    orchestrator.network.send_client_request_to_all(
        command,
        orchestrator.config_a
    )
    orchestrator.network.process_all()

    executed_after = [
        len(replica.executedCommands)
        for replica in orchestrator.b_replicas
    ]

    assert executed_after == executed_before
    assert orchestrator.client.results[1] == 2
