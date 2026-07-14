#!/usr/bin/env python3
"""
Smallbank Benchmark Runner

This script runs Smallbank benchmarks with different configurations.
It generates all combinations of specified parameters using Cartesian product
and runs experiments for each configuration.

Usage:
    ./run_smallbank.py RESULT_ROOT_DIR
"""

import sys
import os
from pathlib import Path

# Import common benchmark functions
from common import run_remote_txn_overhead_smallbank, run_experiments  # type: ignore


def print_smallbank_config(config, idx, total_configs):
    """Print SmallBank-specific configuration details."""
    print(f"  Keys per partition: {config['keys']}")
    print(f"  Zipf Theta: {config['zipf_theta']}")
    print(f"  Global Key Space: {config['global_key_space']}")
    if not config['global_key_space']:
        print(f"  Cross Ratio: {config['cross_ratio']}%")


def main():
    """Main function to run Smallbank benchmarks with various configurations."""
    
    # Parse command line arguments
    if len(sys.argv) != 2:
        print(f"[usage] {sys.argv[0]} RESULT_ROOT_DIR")
        sys.exit(1)
    
    result_root_dir = sys.argv[1]
    result_dir = os.path.join(result_root_dir, "smallbank")
    
    # Create result directory
    Path(result_dir).mkdir(parents=True, exist_ok=True)
    
    ########### Baselines BEGIN ###########
    
    # Uncomment to run baseline configurations
    # Each key is a parameter name, each value is a list of options to test
    
    # baseline_configs = {
    #     'protocol': ['TwoPL', 'Sundial'],
    #     'host_num': [8],
    #     'worker_num': [3],
    #     'keys': [10000000],  # 10M accounts per partition
    #     'zipf_theta': [0.7],
    #     'global_key_space': [True],
    #     'cross_ratio': [0],
    #     'use_cxl_trans': [1],
    #     'use_output_thread': [0],
    #     'migration_policy': ['NoMoveOut'],
    #     'when_to_move_out': ['OnDemand'],
    #     'max_migrated_rows_size': [0],
    #     'enable_scc': [0],
    #     'scc_mechanism': ['NoOP'],
    #     'pre_migrate': ['None'],
    #     'logging_type': ['GROUP_WAL'],
    #     'wal_group_commit_time': [10000],
    #     'model_cxl_search_overhead': [0],
    #     'time_to_run': [30],
    #     'time_to_warmup': [10],
    # }
    # 
    # run_experiments(result_dir, baseline_configs, run_remote_txn_overhead_smallbank,
    #                 "Baseline Configurations", print_smallbank_config)
    
    ########### Baselines END ###########
    
    
    ########### Tigon Experiments BEGIN ###########
    
    # Define candidate values for each parameter
    # Modify these lists to add or remove configuration options
    # Each key is a parameter name, each value is a list of options to test
    
    # Smallbank Transaction Mix (standard):
    # - Balance: 15% (read-only, single partition)
    # - DepositChecking: 15% (single partition)
    # - TransactSaving: 15% (single partition)
    # - Amalgamate: 15% (can be cross-partition)
    # - WriteCheck: 15% (single partition)
    # - SendPayment: 25% (can be cross-partition)
    
    tigon_configs = {
        'protocol': ['TwoPLPasha', 'SundialPasha'],  # Can add 'TwoPLPasha', 'XTRA', etc.
        'host_num': [8],
        'worker_num': [3],
        'keys': [k // 8 for k in [20000000, ]],  # 20M accounts in total across 8 hosts
        'zipf_theta': [0.7,],
        'global_key_space': [True],  # paper configuration; set to False for partitioned sampling
        'cross_ratio': [0],  # used only when global_key_space is False
        'use_cxl_trans': [1],
        'use_output_thread': [0],
        'migration_policy': ['Clock'],
        'when_to_move_out': ['OnDemand'],
        'max_migrated_rows_size': [1024 * 1024 * 200],  # bytes
        'enable_scc': [1],
        'scc_mechanism': ['WriteThrough'],
        'pre_migrate': ['NonPart'],
        'logging_type': ['CXL_WAL'],
        'wal_group_commit_time': [10000],  # milliseconds
        'model_cxl_search_overhead': [0],
        'time_to_run': [30],  # seconds
        'time_to_warmup': [10],  # seconds
    }
    
    run_experiments(
        result_dir,
        tigon_configs,
        run_remote_txn_overhead_smallbank,
        "Tigon-TwoPL Experiments",
        print_smallbank_config,
        compact_mode=True,
        benchmark_name="smallbank"
    )
    
    ########### Tigon Experiments END ###########


if __name__ == "__main__":
    main()
