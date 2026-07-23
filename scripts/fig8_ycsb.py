#!/usr/bin/env python3
"""Reproduce the in-repository YCSB results in Figure 8(a)."""

import sys
from pathlib import Path

from common import (
    ExperimentResultSession,
    motor_reference_summary,
    run_experiments,
    run_remote_txn_overhead_ycsb,
)


MIB = 1024 * 1024


def main() -> None:
    if len(sys.argv) != 2:
        print(f"[usage] {sys.argv[0]} RESULT_ROOT_DIR")
        sys.exit(1)

    result_dir = Path(sys.argv[1]) / "fig8" / "ycsb"
    print(f"Results directory: {result_dir.resolve()}")

    configs = {
        "protocol": [
            "TwoPLPasha",
            "SundialPasha",
            "XTRA-NHCC",
            "XTRA",
        ],
        "host_num": [8],
        "worker_num": [3],
        # Figure 8(a) uses 2.4M, 10M, and 40M records in total across
        # eight hosts. The benchmark expects the number of records per host.
        "keys": [300_000, 1_250_000, 5_000_000],
        "keys_per_transaction": [10],
        "rw_ratio": [95],
        "zipf_theta": [0.7],
        "global_key_space": [True],
        "cross_ratio": [0],
        "hcc_budget_bytes": [200 * MIB],
        "time_to_run": [40],
        "time_to_warmup": [10],
    }
    if len(configs["host_num"]) != 1:
        raise ValueError(
            "Figure 8 total-size summaries require one fixed host count"
        )
    host_num = configs["host_num"][0]

    description = "Figure 8(a): YCSB dataset scales"
    with ExperimentResultSession(
        result_dir,
        description,
        reference_summary=motor_reference_summary("fig8", "ycsb"),
        summary_dimension_scales={
            "keys": ("total_records", host_num)
        },
    ) as result_session:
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
