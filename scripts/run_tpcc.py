#!/usr/bin/env python3
"""Run a configurable TPC-C experiment matrix."""

import sys
from pathlib import Path

from common import (
    ExperimentResultSession,
    run_experiments,
    run_remote_txn_overhead_tpcc,
)


MIB = 1024 * 1024


def main() -> None:
    if len(sys.argv) != 2:
        print(f"[usage] {sys.argv[0]} RESULT_ROOT_DIR")
        sys.exit(1)

    result_dir = Path(sys.argv[1]) / "tpcc"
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
        # Warehouses per host; Figure 8 evaluates 3, 30, and 120.
        "partition_num_per_host": [3],
        # (NewOrder remote Order-Line %, Payment remote transaction %), with
        # both values in [0, 100]. With 5--15 Order Lines per NewOrder, 9% per
        # Order Line corresponds to approximately 60% cross-warehouse NewOrder
        # transactions.
        # The main setting is (9, 90); Figure 9(c) evaluates (1, 15),
        # (5, 55), and (11, 95).
        "cross_warehouse_pair": [(9, 90)],
        # Budget in bytes: HCC migrated-row cache for Pasha and Coordination
        # Directory capacity for XTRA/XTRA-NHCC. Figure 11 also evaluates 100,
        # 50, and 10 MiB.
        "hcc_budget_bytes": [200 * MIB],
        # Durations in seconds. Total duration includes warmup, which must be
        # shorter than the total duration.
        "time_to_run": [40],
        "time_to_warmup": [10],
    }

    description = "Custom TPC-C experiments"
    with ExperimentResultSession(result_dir, description) as result_session:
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
