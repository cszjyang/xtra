#!/usr/bin/env python3
"""Reproduce the in-repository YCSB results in Figure 11(a)."""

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

    result_root = Path(sys.argv[1]) / "fig11" / "ycsb"
    print(f"Results directory: {result_root.resolve()}")

    # Store the 200/100/50/10 MiB HCC-capacity sweep under hcc/. The nhcc/
    # run keeps a 200 MiB Coordination Directory in NHCC memory, representing
    # the logical 0 MiB HCC point in Figure 11.
    hcc_configs = {
        "protocol": ["TwoPLPasha", "SundialPasha", "XTRA"],
        "host_num": [8],
        "worker_num": [3],
        "keys": [300_000],
        "keys_per_transaction": [10],
        "rw_ratio": [95],
        "zipf_theta": [0.7],
        "global_key_space": [True],
        "cross_ratio": [0],
        "hcc_budget_bytes": [
            200 * MIB,
            100 * MIB,
            50 * MIB,
            10 * MIB,
        ],
        "time_to_run": [40],
        "time_to_warmup": [10],
    }

    nhcc_configs = {
        "protocol": ["XTRA-NHCC"],
        "host_num": [8],
        "worker_num": [3],
        "keys": [300_000],
        "keys_per_transaction": [10],
        "rw_ratio": [95],
        "zipf_theta": [0.7],
        "global_key_space": [True],
        "cross_ratio": [0],
        "hcc_budget_bytes": [200 * MIB],
        "time_to_run": [40],
        "time_to_warmup": [10],
    }

    description = "Figure 11(a): YCSB HCC capacity"
    with ExperimentResultSession(result_root, description) as result_session:
        run_experiments(
            str(result_root / "hcc"),
            hcc_configs,
            run_remote_txn_overhead_ycsb,
            "Figure 11(a): YCSB with 200/100/50/10 MiB HCC",
            compact_mode=True,
            benchmark_name="ycsb",
            result_session=result_session,
        )
        run_experiments(
            str(result_root / "nhcc"),
            nhcc_configs,
            run_remote_txn_overhead_ycsb,
            "Figure 11(a): YCSB at 0 MiB HCC with a 200 MiB NHCC directory",
            compact_mode=True,
            benchmark_name="ycsb",
            result_session=result_session,
        )


if __name__ == "__main__":
    main()
