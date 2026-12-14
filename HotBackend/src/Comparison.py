"""
Naive-versus-optimized comparison helper.
"""

from .Mode import ProtocolMode
from .Orchestrator import Orchestrator


def run_comparison(
    operations,
    seeds=None,
    max_ticks=5000,
    **orchestrator_kwargs
):
    """
    Run the same workload with the naive and optimized protocol modes.

    ``seeds`` is an optional list of random seeds.  When supplied, every
    seed is run for both modes and averaged.
    """
    modes = [
        ProtocolMode.naive(),
        ProtocolMode.optimized(),
    ]

    seeds = seeds or [None]
    results = {}

    for mode in modes:
        runs = []

        for seed in seeds:
            orchestrator = Orchestrator(
                mode=mode,
                seed=seed,
                **orchestrator_kwargs
            )
            orchestrator.submit(operations)
            runs.append(orchestrator.run(max_ticks=max_ticks))

        results[mode.name] = {
            "runs": runs,
            "average_sent": sum(
                run["metrics"]["sent"] for run in runs
            ) / len(runs),
            "average_cross_group": sum(
                run["metrics"]["cross_group"] for run in runs
            ) / len(runs),
            "average_precommit": sum(
                run["metrics"]["per_type"].get("PRECOMMIT", 0)
                for run in runs
            ) / len(runs),
            "average_ticks": sum(
                run["ticks"] for run in runs
            ) / len(runs),
        }

    return results


def format_comparison(results):
    lines = [
        (
            f"{'mode':<12} {'messages':>10} {'cross':>10} "
            f"{'precommit':>10} {'ticks':>10}"
        )
    ]

    for mode_name in ("naive", "optimized"):
        summary = results[mode_name]
        lines.append(
            f"{mode_name:<12} "
            f"{summary['average_sent']:>10.1f} "
            f"{summary['average_cross_group']:>10.1f} "
            f"{summary['average_precommit']:>10.1f} "
            f"{summary['average_ticks']:>10.1f}"
        )

    naive = results["naive"]
    optimized = results["optimized"]

    savings = (
        1.0
        - optimized["average_sent"] / naive["average_sent"]
    )

    cross_savings = (
        1.0
        - optimized["average_cross_group"]
        / naive["average_cross_group"]
    )

    lines.append("")
    lines.append(f"total message savings: {savings:.1%}")
    lines.append(f"cross-group savings:   {cross_savings:.1%}")

    return "\n".join(lines)
