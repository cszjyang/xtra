#!/usr/bin/env python3
"""
TPCC Benchmark Runner

This script runs TPCC benchmarks with different configurations.
It generates all combinations of specified parameters using Cartesian product
and runs experiments for each configuration.

Usage:
    ./run_tpcc.py RESULT_ROOT_DIR
"""

import sys
import os
from pathlib import Path

# Import common benchmark functions
from common import run_remote_txn_overhead_tpcc, run_experiments  # type: ignore


def print_tpcc_config(config, idx, total_configs):
    """Print TPCC-specific configuration details."""
    neworder_ratio, payment_ratio = config['cross_warehouse_pair']
    print(f"  Partition per host: {config['partition_num_per_host']}")
    print(f"  NewOrder Remote Order-Line Ratio: {neworder_ratio}%")
    print(f"  Payment Cross-Warehouse Transaction Ratio: {payment_ratio}%")
    print(f"  Pre-migrate: {config['pre_migrate']}")
    print(f"  Logging type: {config['logging_type']}")


def main():
    """Main function to run TPCC benchmarks with various configurations."""
    
    # Parse command line arguments
    if len(sys.argv) != 2:
        print(f"[usage] {sys.argv[0]} RESULT_ROOT_DIR")
        sys.exit(1)
    
    result_root_dir = sys.argv[1]
    result_dir = os.path.join(result_root_dir, "tpcc")
    
    # Create result directory
    Path(result_dir).mkdir(parents=True, exist_ok=True)
    
    ########### Baselines BEGIN ###########
    
    # Uncomment to run baseline configurations
    # Each key is a parameter name, each value is a list of options to test
    
    # baseline_configs = {
    #     'protocol': ['TwoPL', 'Sundial'],
    #     'host_num': [8],
    #     'worker_num': [3],
    #     'partition_num_per_host': [1],
    #     'cross_warehouse_pair': [(9, 90)],
    #     'use_cxl_trans': [1],
    #     'use_output_thread': [0],
    #     'migration_policy': ['Clock'],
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
    # run_experiments(result_dir, baseline_configs, run_remote_txn_overhead_tpcc,
    #                 "Baseline Configurations", print_tpcc_config)
    
    ########### Baselines END ###########
    
    
    ########### Tigon Experiments BEGIN ###########
    
    # Define candidate values for each parameter
    # Modify these lists to add or remove configuration options
    # Each key is a parameter name, each value is a list of options to test
    
    tigon_configs = {
        'protocol': ['TwoPLPasha', 'SundialPasha', 'XTRA'],  # Can add 'TwoPLPasha', 'XTRA', etc.
        'host_num': [8],
        'worker_num': [3],
        # 'partition_num_per_host': [1, 5, 10, 15, 20],
        'partition_num_per_host': [1, 10, 40],
        # Following TPC-C, NewOrder chooses a remote supply warehouse per
        # Order Line; Payment uses a per-transaction probability. Figure 9(c)
        # uses the actual flag pairs [(1, 15), (5, 55), (11, 95)] for its
        # approximate transaction-level points [(10, 15), (40, 55), (70, 95)].
        'cross_warehouse_pair': [(9, 90)],
        'use_cxl_trans': [1],
        'use_output_thread': [0],
        'migration_policy': ['Clock',],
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
        run_remote_txn_overhead_tpcc,
        "Tigon-TwoPL Experiments",
        print_tpcc_config,
        compact_mode=True,
        benchmark_name="tpcc"
    )
    
    ########### Tigon Experiments END ###########

if __name__ == "__main__":
    main()
