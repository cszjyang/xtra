#!/usr/bin/env python3
"""Reproduce the in-repository TPC-C results in Figure 9(c)."""

import sys
from pathlib import Path

from common import (
    ExperimentResultSession,
    motor_reference_summary,
    run_experiments,
    run_remote_txn_overhead_tpcc,
)


MIB = 1024 * 1024


def main() -> None:
    if len(sys.argv) != 2:
        print(f"[usage] {sys.argv[0]} RESULT_ROOT_DIR")
        sys.exit(1)

    result_dir = Path(sys.argv[1]) / "fig9" / "tpcc"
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
        "partition_num_per_host": [30],
        # Following TPC-C, NewOrder chooses a remote supply warehouse per
        # Order Line. With 5--15 Order Lines per transaction, 1%, 5%, and 11%
        # correspond approximately to the 10%, 40%, and 70% transaction-level
        # points in Figure 9(c). Payment uses the listed per-transaction
        # probabilities.
        "cross_warehouse_pair": [(1, 15), (5, 55), (11, 95)],
        "hcc_budget_bytes": [200 * MIB],
        "time_to_run": [40],
        "time_to_warmup": [10],
    }

    description = "Figure 9(c): TPC-C cross-warehouse transactions"
    with ExperimentResultSession(
        result_dir,
        description,
        reference_summary=motor_reference_summary("fig9", "tpcc"),
    ) as result_session:
        run_experiments(
            str(result_dir),
            configs,
            run_remote_txn_overhead_tpcc,
            description,
            compact_mode=True,
            benchmark_name="tpcc",
            result_session=result_session,
        )


if __name__ == "__main__":
    main()
