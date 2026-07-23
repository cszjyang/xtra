#!/usr/bin/env python3
"""Reproduce the in-repository SmallBank results in Figure 9(b)."""

import sys
from pathlib import Path

from common import (
    ExperimentResultSession,
    motor_reference_summary,
    run_experiments,
    run_remote_txn_overhead_smallbank,
)


MIB = 1024 * 1024


def main() -> None:
    if len(sys.argv) != 2:
        print(f"[usage] {sys.argv[0]} RESULT_ROOT_DIR")
        sys.exit(1)

    result_dir = Path(sys.argv[1]) / "fig9" / "smallbank"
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
        "keys": [625_000],
        "zipf_theta": [0.0, 0.5, 0.7, 0.9, 0.99],
        "global_key_space": [True],
        "cross_ratio": [0],
        "hcc_budget_bytes": [200 * MIB],
        "time_to_run": [40],
        "time_to_warmup": [10],
    }

    description = "Figure 9(b): SmallBank access skew"
    with ExperimentResultSession(
        result_dir,
        description,
        reference_summary=motor_reference_summary("fig9", "smallbank"),
    ) as result_session:
        run_experiments(
            str(result_dir),
            configs,
            run_remote_txn_overhead_smallbank,
            description,
            compact_mode=True,
            benchmark_name="smallbank",
            result_session=result_session,
        )


if __name__ == "__main__":
    main()
