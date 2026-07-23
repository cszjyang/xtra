#!/usr/bin/env python3
"""Run a configurable YCSB experiment matrix."""

import sys
from pathlib import Path

from common import (
    ExperimentResultSession,
    run_experiments,
    run_remote_txn_overhead_ycsb,
)


MIB = 1024 * 1024


def main() -> None:
    if len(sys.argv) != 2:
        print(f"[usage] {sys.argv[0]} RESULT_ROOT_DIR")
        sys.exit(1)

    result_dir = Path(sys.argv[1]) / "ycsb"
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
        # Records per host; evaluated scales use 300K, 1.25M, and 5M.
        "keys": [300_000],
        # Supported range is 1--10. Figure 9(a) evaluates 1, 3, 5, 7, and 9;
        # other Figures use 10.
        "keys_per_transaction": [10],
        # Read percentage in [0, 100]; the evaluated values are 50 and 95.
        "rw_ratio": [95],
        # Zipf theta is 0 for uniform access and lies in (0, 1) for Zipfian
        # access; larger values produce more skew.
        "zipf_theta": [0.7],
        # True samples every access from the database-wide key space. False
        # keeps partition locality and enables the supported partitioned mode.
        "global_key_space": [True],
        # With partitioned sampling, the percentage (0--100) of transactions
        # that may select keys from another partition. Must be 0 for global
        # sampling.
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

    description = "Custom YCSB experiments"
    with ExperimentResultSession(result_dir, description) as result_session:
        run_experiments(
            str(result_dir),
            configs,
            run_remote_txn_overhead_ycsb,
            description,
            compact_mode=True,
            benchmark_name="ycsb",
            result_session=result_session,
        )


if __name__ == "__main__":
    main()
