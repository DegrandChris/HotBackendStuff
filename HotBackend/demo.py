"""
Small end-to-end demo: Client -> A -> B -> A -> Client.
"""

import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from HotBackend.src.Mode import ProtocolMode
from HotBackend.src.Orchestrator import Orchestrator


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--mode",
        choices=["optimized", "naive"],
        default="optimized"
    )
    parser.add_argument("--logging", action="store_true")
    args = parser.parse_args()

    mode = (
        ProtocolMode.optimized()
        if args.mode == "optimized"
        else ProtocolMode.naive()
    )

    orchestrator = Orchestrator(
        mode=mode,
        logging=args.logging,
        view_timeout=15,
        retry_interval=4,
        reply_retry_interval=8,
        client_retry_interval=12
    )

    orchestrator.submit([
        ("SET", 10),
        ("ADD", 2),
        ("MULT", 3),
        ("ADD", 4),
    ])

    result = orchestrator.run(max_ticks=3000)

    print(f"Mode: {result['mode']}")
    print(f"Client results: {result['client_results']}")
    print(f"Received order: {result['client_received_order']}")
    print(f"Simulated ticks: {result['ticks']}")
    print(f"Messages sent: {result['metrics']['sent']}")
    print(f"Cross-group messages: {result['metrics']['cross_group']}")
    print(f"Messages by type: {result['metrics']['per_type']}")


if __name__ == "__main__":
    main()
