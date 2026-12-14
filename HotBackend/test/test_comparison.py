"""
Comparison tests for the two protocol modes.
"""

from HotBackend.src.Comparison import run_comparison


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


def test_optimized_uses_fewer_messages_than_naive():
    results = run_comparison(
        operations=WORKLOAD,
        max_ticks=3000
    )

    naive = results["naive"]
    optimized = results["optimized"]

    assert naive["runs"][0]["client_results"] == EXPECTED
    assert optimized["runs"][0]["client_results"] == EXPECTED

    assert optimized["average_sent"] < naive["average_sent"]
    assert (
        optimized["average_cross_group"]
        < naive["average_cross_group"]
    )
    assert (
        optimized["average_precommit"]
        < naive["average_precommit"]
    )


def test_comparison_is_stable_under_moderate_loss():
    results = run_comparison(
        operations=WORKLOAD,
        seeds=[0, 1],
        fail_rate=0.02,
        max_ticks=5000,
        view_timeout=15,
        retry_interval=4,
        reply_retry_interval=8,
        client_retry_interval=12
    )

    for summary in results.values():
        for run in summary["runs"]:
            assert run["client_results"] == EXPECTED
