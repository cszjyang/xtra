#!/usr/bin/env python3
"""Reproduce the YCSB unified-coherence ablation in Figure 12(a)."""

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

    result_dir = Path(sys.argv[1]) / "fig12" / "ycsb"
    print(f"Results directory: {result_dir.resolve()}")

    configs = {
        "protocol": [
            "NonTemporal",
            "UnifiedCoherence",
            "DRAMCache",
        ],
        "host_num": [8],
        "worker_num": [3],
        # Figure 12 uses the Figure 8 L-scale dataset: 40M records in total.
        "keys": [5_000_000],
        "keys_per_transaction": [10],
        "rw_ratio": [95],
        "zipf_theta": [0.7],
        "global_key_space": [True],
        "cross_ratio": [0],
        "hcc_budget_bytes": [200 * MIB],
        "time_to_run": [40],
        "time_to_warmup": [10],
    }

    description = "Figure 12(a): YCSB unified-coherence ablation"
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
