#!/usr/bin/env python3
"""Reproduce the in-repository TPC-C results in Figure 10(c)."""

import sys
from pathlib import Path

from common import FigureResultSession, run_experiments, run_remote_txn_overhead_tpcc


MIB = 1024 * 1024


def main() -> None:
    if len(sys.argv) != 2:
        print(f"[usage] {sys.argv[0]} RESULT_ROOT_DIR")
        sys.exit(1)

    result_dir = Path(sys.argv[1]) / "fig10" / "tpcc"
    print(f"Results directory: {result_dir.resolve()}")

    configs = {
        "protocol": [
            "TwoPLPasha",
            "SundialPasha",
            "XTRA-NHCC",
            "XTRA",
        ],
        "host_num": [1, 2, 4, 6, 8],
        "worker_num": [3],
        "partition_num_per_host": [30],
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

    description = "Figure 10(c): TPC-C host scalability"
    with FigureResultSession(result_dir, description) as result_session:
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
