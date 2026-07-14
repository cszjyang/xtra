#!/usr/bin/env python3
"""
TATP Benchmark Runner

This script runs TATP benchmarks with different configurations.
It generates all combinations of specified parameters using Cartesian product
and runs experiments for each configuration.

TATP (Telecommunication Application Transaction Processing) Benchmark:
- Simulates a Home Location Register (HLR) database in a cellular network
- Standard transaction mix:
  - GetSubscriberData: 35% (read-only)
  - GetAccessData: 35% (read-only)
  - GetNewDestination: 10% (read-only)
  - UpdateLocation: 14% (read-write)
  - UpdateSubscriberData: 2% (read-write)
  - InsertCallForwarding: 2% (read-write)
  - DeleteCallForwarding: 2% (read-write)

Usage:
    ./run_tatp.py RESULT_ROOT_DIR
"""

import sys
import os
from pathlib import Path

# Import common benchmark functions
from common import run_remote_txn_overhead_tatp, run_experiments  # type: ignore


def print_tatp_config(config, idx, total_configs):
    """Print TATP-specific configuration details."""
    print(f"  Subscribers per partition: {config['keys']}")
    print(f"  Zipf Theta: {config['zipf_theta']}")


def main():
    """Main function to run TATP benchmarks with various configurations."""
    
    # Parse command line arguments
    if len(sys.argv) != 2:
        print(f"[usage] {sys.argv[0]} RESULT_ROOT_DIR")
        sys.exit(1)
    
    result_root_dir = sys.argv[1]
    result_dir = os.path.join(result_root_dir, "tatp")
    
    # Create result directory
    Path(result_dir).mkdir(parents=True, exist_ok=True)
    
    ########### Baselines BEGIN ###########
    
    # Uncomment to run baseline configurations
    # Each key is a parameter name, each value is a list of options to test
    
    # baseline_configs = {
    #     'protocol': ['TwoPL', 'Sundial'],
    #     'host_num': [8],
    #     'worker_num': [3],
    #     'keys': [250000],  # 250K subscribers per partition (default)
    #     'zipf_theta': [0.7],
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
    # run_experiments(result_dir, baseline_configs, run_remote_txn_overhead_tatp,
    #                 "Baseline Configurations", print_tatp_config)
    
    ########### Baselines END ###########
    
    
    ########### Tigon Experiments BEGIN ###########
    
    # Define candidate values for each parameter
    # Modify these lists to add or remove configuration options
    # Each key is a parameter name, each value is a list of options to test
    
    # TATP Transaction Characteristics:
    # - Primarily read-heavy workload (80% reads: 35% + 35% + 10%)
    # - 20% write transactions (14% + 2% + 2% + 2%)
    # - Single-partition transactions by default
    # - Each subscriber has associated access_info, special_facility, and call_forwarding records
    
    tigon_configs = {
        'protocol': ['TwoPLPasha'],  # Can add 'TwoPLPasha', 'XTRA', etc.
        'host_num': [8],
        'worker_num': [3],
        'keys': [250000],  # 250K subscribers per partition (default TATP scaling)
        'zipf_theta': [0.7, 0.99],
        'use_cxl_trans': [1],
        'use_output_thread': [0],
        'migration_policy': ['Clock'],
        'when_to_move_out': ['OnDemand'],
        'max_migrated_rows_size': [1024 * 1024 * 200],  # bytes
        'enable_scc': [1],
        'scc_mechanism': ['WriteThrough'],
        'pre_migrate': ['NonPart'],
        'logging_type': ['BLACKHOLE'],
        'wal_group_commit_time': [10000],  # milliseconds
        'model_cxl_search_overhead': [0],
        'time_to_run': [30],  # seconds
        'time_to_warmup': [10],  # seconds
        'dist_txn_only': [1]  # Only run distributed transactions
    }
    
    run_experiments(result_dir, tigon_configs, run_remote_txn_overhead_tatp,
                    "Tigon-TwoPL Experiments", print_tatp_config)
    
    ########### Tigon Experiments END ###########


if __name__ == "__main__":
    main()
