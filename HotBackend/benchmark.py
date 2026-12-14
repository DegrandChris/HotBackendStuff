"""
Compare the naive and optimized two-group protocols.
"""

import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from HotBackend.src.Comparison import (
    format_comparison,
    run_comparison
)


DEFAULT_WORKLOAD = [
    ("SET", 10),
    ("ADD", 2),
    ("MULT", 3),
    ("ADD", 4),
]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--requests",
        type=int,
        default=20,
        help="number of sequential client requests"
    )
    parser.add_argument(
        "--fail-rate",
        type=float,
        default=0.0,
        help="per-message drop probability"
    )
    parser.add_argument(
        "--seeds",
        type=int,
        default=1,
        help="number of random seeds to average"
    )
    parser.add_argument(
        "--verbose",
        action="store_true",
        help="print per-request client results"
    )
    args = parser.parse_args()

    operations = []

    for index in range(args.requests):
        if index == 0:
            operations.append(("SET", 10))
        elif index % 3 == 1:
            operations.append(("ADD", 2))
        elif index % 3 == 2:
            operations.append(("MULT", 3))
        else:
            operations.append(("ADD", 4))

    results = run_comparison(
        operations=operations,
        seeds=list(range(args.seeds)),
        fail_rate=args.fail_rate,
        view_timeout=15,
        retry_interval=4,
        reply_retry_interval=8,
        client_retry_interval=12
    )

    print(format_comparison(results))

    if args.verbose:
        for mode_name, summary in results.items():
            print()
            print(mode_name)

            for index, run in enumerate(summary["runs"]):
                print(
                    f"  seed {index}: "
                    f"results={run['client_results']} "
                    f"ticks={run['ticks']} "
                    f"sent={run['metrics']['sent']}"
                )


if __name__ == "__main__":
    main()
