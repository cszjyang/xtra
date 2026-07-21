#!/usr/bin/env python3
"""Reproduce the in-repository TPC-C results in Figure 8(c)."""

import sys
from pathlib import Path

from common import (
    FigureResultSession,
    motor_reference_summary,
    run_experiments,
    run_remote_txn_overhead_tpcc,
)


MIB = 1024 * 1024


def main() -> None:
    if len(sys.argv) != 2:
        print(f"[usage] {sys.argv[0]} RESULT_ROOT_DIR")
        sys.exit(1)

    result_dir = Path(sys.argv[1]) / "fig8" / "tpcc"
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
        # Figure 8(c) uses 24, 240, and 960 warehouses in total across
        # eight hosts. The benchmark expects the number of warehouses per host.
        "partition_num_per_host": [3, 30, 120],
        # Following TPC-C, NewOrder chooses a remote supply warehouse per
        # Order Line. With 5--15 Order Lines per transaction, 9% is
        # approximately 60% at the transaction level. Payment uses a
        # per-transaction probability.
        "cross_warehouse_pair": [(9, 90)],
        "use_cxl_trans": [1],
        "use_output_thread": [0],
        "migration_policy": ["Clock"],
        "when_to_move_out": ["OnDemand"],
        "max_migrated_rows_size": [200 * MIB],
        "enable_scc": [1],
        "scc_mechanism": ["WriteThrough"],
        "pre_migrate": ["NonPart"],
        "logging_type": ["CXL_WAL"],
        "wal_group_commit_time": [10_000],
        "model_cxl_search_overhead": [0],
        "time_to_run": [40],
        "time_to_warmup": [10],
    }
    if len(configs["host_num"]) != 1:
        raise ValueError(
            "Figure 8 total-size summaries require one fixed host count"
        )
    host_num = configs["host_num"][0]

    description = "Figure 8(c): TPC-C dataset scales"
    with FigureResultSession(
        result_dir,
        description,
        reference_summary=motor_reference_summary("fig8", "tpcc"),
        summary_dimension_scales={
            "partition_num_per_host": (
                "total_warehouses",
                host_num,
            )
        },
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
