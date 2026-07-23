#!/usr/bin/env python3
"""Run a configurable SmallBank experiment matrix."""

import sys
from pathlib import Path

from common import (
    ExperimentResultSession,
    run_experiments,
    run_remote_txn_overhead_smallbank,
)


MIB = 1024 * 1024


def main() -> None:
    if len(sys.argv) != 2:
        print(f"[usage] {sys.argv[0]} RESULT_ROOT_DIR")
        sys.exit(1)

    result_dir = Path(sys.argv[1]) / "smallbank"
    print(f"Results directory: {result_dir.resolve()}")

    # Shared execution modes are fixed and documented in common.py. The lists
    # below are supported sweep dimensions with small evaluated defaults.
    configs = {
        # Artifact-level system selector. Evaluated systems are TwoPLPasha,
        # SundialPasha, XTRA-NHCC, and XTRA.
        "protocol": ["XTRA"],
        # Number of already running VMs to use. Figure 10 evaluates 1, 2, 4,
        # 6, and 8 hosts.
        "host_num": [8],
        # Transaction workers per host; the evaluated 4-vCPU VM uses three.
        "worker_num": [3],
        # Accounts per host; evaluated scales use 150K, 625K, and 2.5M.
        "keys": [150_000],
        # Zipf theta is 0 for uniform access and lies in (0, 1) for Zipfian
        # access. Figure 9(b) evaluates 0, 0.5, 0.7, 0.9, and 0.99.
        "zipf_theta": [0.7],
        # True samples account operands from the database-wide account space.
        # False keeps each transaction's primary account in its local partition.
        "global_key_space": [True],
        # With partitioned sampling, the percentage (0--100) of two-account
        # transactions that select their second account remotely. Must be 0
        # for global sampling.
        "cross_ratio": [0],
        # Budget in bytes: HCC migrated-row cache for Pasha and Coordination
        # Directory capacity for XTRA/XTRA-NHCC. Figure 11 also evaluates 100,
        # 50, and 10 MiB.
        "hcc_budget_bytes": [200 * MIB],
        # Durations in seconds. Total duration includes warmup, which must be
        # shorter than the total duration.
        "time_to_run": [40],
        "time_to_warmup": [10],
    }

    description = "Custom SmallBank experiments"
    with ExperimentResultSession(result_dir, description) as result_session:
        run_experiments(
            str(result_dir),
            configs,
            run_remote_txn_overhead_smallbank,
            description,
            compact_mode=True,
            benchmark_name="smallbank",
            result_session=result_session,
        )


if __name__ == "__main__":
    main()
