#!/usr/bin/env python3
"""Reproduce the TPC-C unified-coherence ablation in Figure 12(c)."""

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

    result_dir = Path(sys.argv[1]) / "fig12" / "tpcc"
    print(f"Results directory: {result_dir.resolve()}")

    configs = {
        "protocol": [
            "NonTemporal",
            "UnifiedCoherence",
            "DRAMCache",
        ],
        "host_num": [8],
        "worker_num": [3],
        # Figure 12 uses the Figure 8 L-scale dataset: 960 warehouses in total.
        "partition_num_per_host": [120],
        # TPC-C NewOrder selects 5--15 Order-Lines (10 on average). A 9%
        # per-Order-Line remote probability therefore gives approximately 60%
        # cross-warehouse NewOrder transactions; Payment uses 90% directly.
        "cross_warehouse_pair": [(9, 90)],
        "hcc_budget_bytes": [200 * MIB],
        "time_to_run": [40],
        "time_to_warmup": [10],
    }

    description = "Figure 12(c): TPC-C unified-coherence ablation"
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
