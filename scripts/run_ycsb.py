#!/usr/bin/env python3
"""
YCSB Benchmark Runner

This script runs YCSB benchmarks with different configurations.
It generates all combinations of specified parameters using Cartesian product
and runs experiments for each configuration.

Usage:
    ./run_ycsb.py RESULT_ROOT_DIR
"""

import sys
import os
from pathlib import Path

# Import common benchmark functions
from common import run_remote_txn_overhead_ycsb, run_experiments  # type: ignore


def print_ycsb_config(config, idx, total_configs):
    """Print YCSB-specific configuration details."""
    print(f"  RW Ratio: {config['rw_ratio']}")
    print(f"  Zipf Theta: {config['zipf_theta']}")
    print(f"  Keys Per Transaction: {config['keys_per_transaction']}")
    print(f"  Global Key Space: {config['global_key_space']}")
    if not config['global_key_space']:
        print(f"  Cross Ratio: {config['cross_ratio']}%")


def main():
    """Main function to run YCSB benchmarks with various configurations."""
    
    # Parse command line arguments
    if len(sys.argv) != 2:
        print(f"[usage] {sys.argv[0]} RESULT_ROOT_DIR")
        sys.exit(1)
    
    result_root_dir = sys.argv[1]
    result_dir = os.path.join(result_root_dir, "ycsb")
    
    # Create result directory
    Path(result_dir).mkdir(parents=True, exist_ok=True)
    
    ########### Baselines BEGIN ###########
    
    # Uncomment to run baseline configurations
    # Each key is a parameter name, each value is a list of options to test
    
    # baseline_configs = {
    #     'protocol': ['TwoPL', 'Sundial'],
    #     'host_num': [8],
    #     'worker_num': [4],
    #     'workload': ['rmw'],
    #     'keys': [300000],
    #     'keys_per_transaction': [10],
    #     'rw_ratio': [100, 0, 95, 50],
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
    #     'time_to_warmup': [10]
    # }
    # 
    # run_experiments(result_dir, baseline_configs, run_remote_txn_overhead_ycsb,
    #                 "Baseline Configurations", print_ycsb_config)
    
    ########### Baselines END ###########
    
    
    ########### Tigon Experiments BEGIN ###########
    
    # Define candidate values for each parameter
    # Modify these lists to add or remove configuration options
    # Each key is a parameter name, each value is a list of options to test
    
    # YCSB Transaction Characteristics:
    # - rmw: keys_per_transaction keys per transaction (default 10)
    # - scan: 2 scan operations per transaction
    # - insert: 1 insert (scans 10 keys to find a hole first)
    # - delete: 1 delete (scans 1 key first)
    # - mixed: 80% scan, 10% insert, 10% delete
    
    tigon_configs = {
        'protocol': ['TwoPLPasha', 'SundialPasha', 'XTRA'],  # Can add 'TwoPLPasha', 'SundialPasha', 'XTRA', etc.
        'host_num': [8],
        'worker_num': [3],
        'workload': ['rmw'],  # Options: 'rmw', 'scan', 'insert', 'delete', 'mixed'
        'keys': [k // 8 for k in [2400000, 10000000, 40000000, 80000000]],  # number of keys per partition, 300000, max 15000000
        'keys_per_transaction': [10],  # used by rmw workload
        # 'rw_ratio': [100, 0, 95, 50],  # read-only, write-only, read-intensive, write-intensive
        'rw_ratio': [95],  # read-only, write-only, read-intensive, write-intensive
        'zipf_theta': [0, 0.3, 0.7, 0.9, 0.99],  # skewness of key access distribution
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
        run_remote_txn_overhead_ycsb,
        "Tigon-TwoPL Experiments",
        print_ycsb_config,
        compact_mode=True,
        benchmark_name="ycsb"
    )
    
    ########### Tigon Experiments END ###########


if __name__ == "__main__":
    main()
