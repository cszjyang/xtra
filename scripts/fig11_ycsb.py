#!/usr/bin/env python3
"""Reproduce the in-repository YCSB results in Figure 11(a)."""

import sys
from pathlib import Path

from common import run_experiments, run_remote_txn_overhead_ycsb


MIB = 1024 * 1024


def main() -> None:
    if len(sys.argv) != 2:
        print(f"[usage] {sys.argv[0]} RESULT_ROOT_DIR")
        sys.exit(1)

    result_root = Path(sys.argv[1]) / "fig11" / "ycsb"
    print(f"Results directory: {result_root.resolve()}")

    hcc_configs = {
        "protocol": ["TwoPLPasha", "SundialPasha", "XTRA"],
        "host_num": [8],
        "worker_num": [3],
        "workload": ["rmw"],
        "keys": [300_000],
        "keys_per_transaction": [10],
        "rw_ratio": [95],
        "zipf_theta": [0.7],
        "global_key_space": [True],
        "cross_ratio": [0],
        "use_cxl_trans": [1],
        "use_output_thread": [0],
        "migration_policy": ["Clock"],
        "when_to_move_out": ["OnDemand"],
        "max_migrated_rows_size": [
            200 * MIB,
            100 * MIB,
            50 * MIB,
            10 * MIB,
        ],
        "enable_scc": [1],
        "scc_mechanism": ["WriteThrough"],
        "pre_migrate": ["NonPart"],
        "logging_type": ["CXL_WAL"],
        "wal_group_commit_time": [10_000],
        "model_cxl_search_overhead": [0],
        "time_to_run": [40],
        "time_to_warmup": [10],
    }

    run_experiments(
        str(result_root / "hcc"),
        hcc_configs,
        run_remote_txn_overhead_ycsb,
        "Figure 11(a): YCSB with 200/100/50/10 MiB HCC",
        compact_mode=True,
        benchmark_name="ycsb",
    )

    nhcc_configs = {
        "protocol": ["XTRA-NHCC"],
        "host_num": [8],
        "worker_num": [3],
        "workload": ["rmw"],
        "keys": [300_000],
        "keys_per_transaction": [10],
        "rw_ratio": [95],
        "zipf_theta": [0.7],
        "global_key_space": [True],
        "cross_ratio": [0],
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

    run_experiments(
        str(result_root / "hcc0"),
        nhcc_configs,
        run_remote_txn_overhead_ycsb,
        "Figure 11(a): YCSB at 0 MiB HCC with a 200 MiB NHCC directory",
        compact_mode=True,
        benchmark_name="ycsb",
    )


if __name__ == "__main__":
    main()
