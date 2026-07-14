#!/usr/bin/env python3
"""
Common benchmark execution functions for TPCC and YCSB workloads.
Provides functions to run database benchmarks and save results to files.
"""

import subprocess
import re
from pathlib import Path
from typing import List, Callable, Dict, Any, Optional, Tuple
from itertools import product


def _get_script_dir() -> Path:
    """Get the scripts directory path."""
    return Path(__file__).parent


def run_experiments(
    result_dir: str,
    configs: Dict[str, List[Any]],
    benchmark_func: Callable,
    description: str = "",
    print_config_func: Callable[[Dict[str, Any], int, int], None] = None,  # type: ignore
    compact_mode: bool = False,
    benchmark_name: str = ""
) -> None:
    """
    Run experiments for all configuration combinations.
    
    Args:
        result_dir: Directory to store results
        configs: Dictionary where keys are parameter names and values are lists of options
        benchmark_func: Function to call for each configuration (e.g., run_remote_txn_overhead_tpcc)
        description: Optional description of the experiment set
        print_config_func: Optional function to print configuration details.
                          Takes (config_dict, current_idx, total_configs) as arguments.
    """
    # Calculate total number of configurations
    total_configs = 1
    for options in configs.values():
        total_configs *= len(options)
    
    if total_configs == 0:
        print(f"No configurations to run for {description}")
        return
    
    param_names = list(configs.keys())
    param_values = list(configs.values())
    varying_param_names = [name for name, options in configs.items() if len(options) > 1]
    fixed_params = {name: options[0] for name, options in configs.items() if len(options) == 1}

    compact_printer: Optional[_CompactSummaryPrinter] = None
    if compact_mode:
        benchmark_identity = benchmark_name or benchmark_func.__name__
        fixed_dims: Dict[str, Any] = {"benchmark": benchmark_identity}
        fixed_dims.update(fixed_params)
        compact_printer = _CompactSummaryPrinter(fixed_dims, varying_param_names)
        compact_printer.print_header()
    else:
        print(f"\n{'='*60}")
        if description:
            print(f"{description}")
        print(f"Total configurations to run: {total_configs}")
        print(f"{'='*60}")
    
    for idx, config_values in enumerate(product(*param_values), 1):
        # Create configuration dictionary
        config = dict(zip(param_names, config_values))

        if compact_mode:
            varying_dims = {name: config[name] for name in varying_param_names}

            def compact_row_callback(
                sub_dims: Dict[str, Any],
                metrics: Optional[Dict[str, float]]
            ) -> None:
                if compact_printer is not None:
                    compact_printer.emit_row(varying_dims, sub_dims, metrics)

            benchmark_func(
                result_dir=result_dir,
                compact_mode=True,
                compact_row_callback=compact_row_callback,
                **config
            )
            continue

        print(f"\n[{idx}/{total_configs}] Running configuration:")
        print(f"  Protocol: {config['protocol']}")

        # Use custom print function if provided
        if print_config_func:
            print_config_func(config, idx, total_configs)

        # Run the benchmark
        benchmark_func(result_dir=result_dir, **config)
    
    if description and not compact_mode:
        print(f"\n{description} completed!")


_NUMBER_PATTERN = r"[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?"


CompactRowCallback = Callable[[Dict[str, Any], Optional[Dict[str, float]]], None]


def _format_compact_dim_value(value: Any) -> str:
    """Format a dimension value for compact terminal summary output."""
    if isinstance(value, tuple):
        return "/".join(str(item) for item in value)
    return str(value)


def _format_compact_metric_value(value: float) -> str:
    """Format a metric value as a compact plain number."""
    return f"{value:g}"


class _CompactSummaryPrinter:
    """Print compact copy-friendly summary lines for benchmark runs."""

    def __init__(self, fixed_dims: Dict[str, Any], varying_dim_names: List[str]) -> None:
        self._fixed_dims = fixed_dims
        self._varying_dim_names = varying_dim_names
        self._sub_dim_names: Optional[List[str]] = None
        self._schema_printed = False

    def print_header(self) -> None:
        fixed_text = ", ".join(
            f"{key}={_format_compact_dim_value(value)}"
            for key, value in self._fixed_dims.items()
        )
        print(f"[fixed] {fixed_text}")
        print()

    def emit_row(
        self,
        varying_dims: Dict[str, Any],
        sub_dims: Dict[str, Any],
        metrics: Optional[Dict[str, float]]
    ) -> None:
        if self._sub_dim_names is None:
            self._sub_dim_names = list(sub_dims.keys())

        if not self._schema_printed:
            schema_dims = self._varying_dim_names + self._sub_dim_names
            if schema_dims:
                print(f"[schema] {'-'.join(schema_dims)} throughput p50 p99")
            else:
                print("[schema] throughput p50 p99")
            self._schema_printed = True

        if metrics is None:
            return

        row_values = [varying_dims[name] for name in self._varying_dim_names]
        row_values.extend(sub_dims.get(name, "") for name in self._sub_dim_names)
        row_key = "-".join(_format_compact_dim_value(value) for value in row_values)
        throughput = _format_compact_metric_value(metrics["total_commit"])
        p50 = _format_compact_metric_value(metrics["p50_latency_us"])
        p99 = _format_compact_metric_value(metrics["p99_latency_us"])

        if row_key:
            print(f"{row_key} {throughput} {p50} {p99}")
        else:
            print(f"{throughput} {p50} {p99}")


def _parse_global_stats_line(line: str) -> Optional[Dict[str, float]]:
    """Parse a single Global Stats line and extract key metrics."""
    if "Global Stats:" not in line:
        return None

    total_commit_match = re.search(rf"\btotal_commit:\s*({_NUMBER_PATTERN})", line)
    p50_match = re.search(rf"\bP50_latency:\s*({_NUMBER_PATTERN})\s+us", line)
    p99_match = re.search(rf"\bP99_latency:\s*({_NUMBER_PATTERN})\s+us", line)
    if not total_commit_match or not p50_match or not p99_match:
        return None

    return {
        "total_commit": float(total_commit_match.group(1)),
        "p50_latency_us": float(p50_match.group(1)),
        "p99_latency_us": float(p99_match.group(1)),
    }


def _print_global_stats_summary(
    global_stats: Dict[str, float],
    time_to_run: Optional[int],
    run_tag: str = ""
) -> None:
    """Print a concise global metrics summary for terminal output."""
    # throughput_text = "N/A"
    # if time_to_run and time_to_run > 0:
    #     throughput = global_stats["total_commit"] / float(time_to_run)
    #     throughput_text = f"{throughput:,.2f} txn/s"
    throughput = global_stats["total_commit"]
    throughput_text = f"{throughput:,.2f} txn/s"

    prefix = f"  [{run_tag}] " if run_tag else "  "
    print(
        f"{prefix}Global Stats -> "
        f"Throughput: {throughput_text}, "
        f"P50: {global_stats['p50_latency_us']:g} us, "
        f"P99: {global_stats['p99_latency_us']:g} us"
    )


def _run_benchmark(
    script_path: Path,
    args: List,
    output_file: Path,
    time_to_run: Optional[int] = None,
    run_tag: str = "",
    print_summary: bool = True
) -> Optional[Dict[str, float]]:
    """Execute benchmark script, append output to file, and print key metrics."""
    cmd = [str(script_path)] + [str(arg) for arg in args]
    last_global_stats: Optional[Dict[str, float]] = None

    with open(output_file, 'a') as f:
        process = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True
        )
        if process.stdout is not None:
            for line in process.stdout:
                f.write(line)
                parsed = _parse_global_stats_line(line)
                if parsed is not None:
                    last_global_stats = parsed
        return_code = process.wait()

    if return_code != 0:
        print(f"  [warning] Benchmark process exited with code {return_code}.")

    if last_global_stats is None:
        prefix = f" [{run_tag}]" if run_tag else ""
        print(f"  [warning]{prefix} Global Stats not found in this run.")
        return None

    if print_summary:
        _print_global_stats_summary(last_global_stats, time_to_run, run_tag)
    return last_global_stats


def _prepare_output(result_dir: str, filename: str) -> Path:
    """Create result directory and return result file path."""
    result_path = Path(result_dir)
    result_path.mkdir(parents=True, exist_ok=True)
    return result_path / filename


def run_remote_txn_overhead_tpcc(
    result_dir: str,
    protocol: str,
    host_num: int,
    worker_num: int,
    partition_num_per_host: int,
    use_cxl_trans: int,
    use_output_thread: int,
    migration_policy: str,
    when_to_move_out: int,
    max_migrated_rows_size: int,
    enable_scc: int,
    scc_mechanism: str,
    pre_migrate: str,
    logging_type: str,
    wal_group_commit_time: int,
    model_cxl_search_overhead: int,
    time_to_run: int,
    time_to_warmup: int,
    cross_warehouse_pair: Tuple[int, int],
    compact_mode: bool = False,
    compact_row_callback: Optional[CompactRowCallback] = None
) -> None:
    """
    Run TPCC with explicit NewOrder and Payment cross-warehouse probabilities.

    cross_warehouse_pair is ordered as (NewOrder, Payment). The standard mixed
    transaction workload is used for all configurations.
    """
    if len(cross_warehouse_pair) != 2:
        raise ValueError(
            "cross_warehouse_pair must contain NewOrder and Payment ratios"
        )

    neworder_cross_ratio, payment_cross_ratio = cross_warehouse_pair
    for name, ratio in (
        ("NewOrder", neworder_cross_ratio),
        ("Payment", payment_cross_ratio),
    ):
        if isinstance(ratio, bool) or not isinstance(ratio, int) or not 0 <= ratio <= 100:
            raise ValueError(
                f"{name} cross-warehouse ratio must be an integer from 0 to 100"
            )

    filename = (
        f"tpcc-{protocol}-{host_num}-{worker_num}-{partition_num_per_host}-"
        f"{use_cxl_trans}-{use_output_thread}-{migration_policy}-{when_to_move_out}-"
        f"{max_migrated_rows_size}-{enable_scc}-{scc_mechanism}-{pre_migrate}-"
        f"{logging_type}-{wal_group_commit_time}-{model_cxl_search_overhead}-"
        f"neworder{neworder_cross_ratio}-payment{payment_cross_ratio}.txt"
    )

    result_file = _prepare_output(result_dir, filename)
    run_script = _get_script_dir() / "run.sh"

    args = [
        "TPCC", protocol, host_num, worker_num, partition_num_per_host, "mixed",
        neworder_cross_ratio, payment_cross_ratio, use_cxl_trans, use_output_thread, 1,
        migration_policy, when_to_move_out, max_migrated_rows_size, enable_scc,
        scc_mechanism, pre_migrate, time_to_run, time_to_warmup, logging_type,
        wal_group_commit_time, model_cxl_search_overhead, 0
    ]
    run_tag = (
        f"neworder_cross_warehouse_ratio={neworder_cross_ratio}%, "
        f"payment_cross_warehouse_ratio={payment_cross_ratio}%"
    )
    stats = _run_benchmark(
        run_script,
        args,
        result_file,
        time_to_run=time_to_run,
        run_tag=run_tag,
        print_summary=not compact_mode
    )
    if compact_row_callback is not None:
        compact_row_callback({}, stats)


def run_remote_txn_overhead_ycsb(
    result_dir: str,
    protocol: str,
    host_num: int,
    worker_num: int,
    workload: str,
    keys: int,
    rw_ratio: int,
    zipf_theta: float,
    use_cxl_trans: int,
    use_output_thread: int,
    migration_policy: str,
    when_to_move_out: int,
    max_migrated_rows_size: int,
    enable_scc: int,
    scc_mechanism: str,
    pre_migrate: str,
    logging_type: str,
    wal_group_commit_time: int,
    model_cxl_search_overhead: int,
    time_to_run: int,
    time_to_warmup: int,
    keys_per_transaction: int = 10,
    global_key_space: bool = True,
    cross_ratio: int = 0,
    compact_mode: bool = False,
    compact_row_callback: Optional[CompactRowCallback] = None
) -> None:
    """
    Run YCSB with explicit global or partitioned key-space sampling.

    cross_ratio controls cross-partition transaction generation only when
    global_key_space is false.
    """
    if not 0 <= cross_ratio <= 100:
        raise ValueError("cross_ratio must be between 0 and 100")
    if global_key_space and cross_ratio != 0:
        raise ValueError("cross_ratio must be 0 when global_key_space is true")

    key_space = "global" if global_key_space else "partitioned"
    key_space_suffix = (
        "" if global_key_space else f"-partitioned-cross{cross_ratio}"
    )
    keys_per_txn_suffix = "" if keys_per_transaction == 10 else f"-kpt{keys_per_transaction}"
    filename = (
        f"ycsb-{protocol}-{workload}-{host_num}-{worker_num}-{keys}-{rw_ratio}-{zipf_theta}-"
        f"{use_cxl_trans}-{use_output_thread}-{migration_policy}-{when_to_move_out}-"
        f"{max_migrated_rows_size}-{enable_scc}-{scc_mechanism}-{pre_migrate}-"
        f"{logging_type}-{wal_group_commit_time}-{model_cxl_search_overhead}"
        f"{key_space_suffix}{keys_per_txn_suffix}.txt"
    )

    result_file = _prepare_output(result_dir, filename)
    run_script = _get_script_dir() / "run.sh"

    args = [
        "YCSB", protocol, host_num, worker_num, workload, keys, rw_ratio, zipf_theta,
        cross_ratio, use_cxl_trans, use_output_thread, 1, migration_policy,
        when_to_move_out, max_migrated_rows_size, enable_scc, scc_mechanism,
        pre_migrate, time_to_run, time_to_warmup,
        logging_type, wal_group_commit_time, model_cxl_search_overhead, 0,
        keys_per_transaction, str(global_key_space).lower()
    ]
    run_tag = (
        "key_space=global"
        if global_key_space
        else f"key_space=partitioned, cross_ratio={cross_ratio}%"
    )
    stats = _run_benchmark(
        run_script,
        args,
        result_file,
        time_to_run=time_to_run,
        run_tag=run_tag,
        print_summary=not compact_mode
    )
    if compact_row_callback is not None:
        compact_row_callback({"key_space": key_space}, stats)


def run_remote_txn_overhead_smallbank(
    result_dir: str,
    protocol: str,
    host_num: int,
    worker_num: int,
    keys: int,
    zipf_theta: float,
    use_cxl_trans: int,
    use_output_thread: int,
    migration_policy: str,
    when_to_move_out: int,
    max_migrated_rows_size: int,
    enable_scc: int,
    scc_mechanism: str,
    pre_migrate: str,
    logging_type: str,
    wal_group_commit_time: int,
    model_cxl_search_overhead: int,
    time_to_run: int,
    time_to_warmup: int,
    global_key_space: bool = True,
    cross_ratio: int = 0,
    compact_mode: bool = False,
    compact_row_callback: Optional[CompactRowCallback] = None
) -> None:
    """
    Run SmallBank with explicit global or partitioned account sampling.

    When global_key_space is false, cross_ratio controls whether a two-account
    transaction selects its second account from another partition.
    """
    if not 0 <= cross_ratio <= 100:
        raise ValueError("cross_ratio must be between 0 and 100")
    if global_key_space and cross_ratio != 0:
        raise ValueError("cross_ratio must be 0 when global_key_space is true")

    key_space = "global" if global_key_space else "partitioned"
    key_space_suffix = (
        "" if global_key_space else f"-partitioned-cross{cross_ratio}"
    )
    filename = (
        f"smallbank-{protocol}-{host_num}-{worker_num}-{keys}-{zipf_theta}-"
        f"{use_cxl_trans}-{use_output_thread}-{migration_policy}-{when_to_move_out}-"
        f"{max_migrated_rows_size}-{enable_scc}-{scc_mechanism}-{pre_migrate}-"
        f"{logging_type}-{wal_group_commit_time}-{model_cxl_search_overhead}"
        f"{key_space_suffix}.txt"
    )

    result_file = _prepare_output(result_dir, filename)
    run_script = _get_script_dir() / "run.sh"

    args = [
        "SmallBank", protocol, host_num, worker_num, keys, zipf_theta,
        cross_ratio, use_cxl_trans, use_output_thread, 1, migration_policy,
        when_to_move_out, max_migrated_rows_size, enable_scc, scc_mechanism,
        pre_migrate, time_to_run, time_to_warmup, logging_type,
        wal_group_commit_time, model_cxl_search_overhead, 0,
        str(global_key_space).lower()
    ]
    run_tag = (
        "key_space=global"
        if global_key_space
        else f"key_space=partitioned, cross_ratio={cross_ratio}%"
    )
    stats = _run_benchmark(
        run_script,
        args,
        result_file,
        time_to_run=time_to_run,
        run_tag=run_tag,
        print_summary=not compact_mode
    )
    if compact_row_callback is not None:
        compact_row_callback({"key_space": key_space}, stats)


def run_remote_txn_overhead_tatp(
    result_dir: str,
    protocol: str,
    host_num: int,
    worker_num: int,
    keys: int,
    zipf_theta: float,
    use_cxl_trans: int,
    use_output_thread: int,
    migration_policy: str,
    when_to_move_out: int,
    max_migrated_rows_size: int,
    enable_scc: int,
    scc_mechanism: str,
    pre_migrate: str,
    logging_type: str,
    wal_group_commit_time: int,
    model_cxl_search_overhead: int,
    time_to_run: int,
    time_to_warmup: int,
    dist_txn_only: bool = False
) -> None:
    """
    Run TATP benchmark with varying cross-partition transaction ratios.
    Tests with cross-partition ratios from 0% to 100% in 10% increments.
    
    TATP Standard Transaction Mix (all transactions are single-partition by default):
    - GetSubscriberData: 35% (read-only)
    - GetAccessData: 35% (read-only)
    - GetNewDestination: 10% (read-only)
    - UpdateLocation: 14% (read-write)
    - UpdateSubscriberData: 2% (read-write)
    - InsertCallForwarding: 2% (read-write)
    - DeleteCallForwarding: 2% (read-write)
    
    Args:
        dist_txn_only: If True, only run with 100% cross-partition transactions.
    """
    dist_str = "-distonly" if dist_txn_only else ""
    filename = (
        f"tatp-{protocol}-{host_num}-{worker_num}-{keys}-{zipf_theta}-"
        f"{use_cxl_trans}-{use_output_thread}-{migration_policy}-{when_to_move_out}-"
        f"{max_migrated_rows_size}-{enable_scc}-{scc_mechanism}-{pre_migrate}-"
        f"{logging_type}-{wal_group_commit_time}-{model_cxl_search_overhead}{dist_str}.txt"
    )
    
    result_file = _prepare_output(result_dir, filename)
    run_script = _get_script_dir() / "run.sh"
    
    # Determine cross-partition ratios to test
    if dist_txn_only:
        # Only distributed transactions (100% cross-partition)
        cross_ratios = [100]
    else:
        # Mixed local and distributed transactions
        cross_ratios = range(10, 101, 10)
    
    for cross_ratio in cross_ratios:
        args = [
            "TATP", protocol, host_num, worker_num, keys, zipf_theta,
            cross_ratio, use_cxl_trans, use_output_thread, 1, migration_policy,
            when_to_move_out, max_migrated_rows_size, enable_scc, scc_mechanism,
            pre_migrate if cross_ratio > 0 else "None", time_to_run, time_to_warmup,
            logging_type, wal_group_commit_time, model_cxl_search_overhead, 0
        ]
        _run_benchmark(
            run_script,
            args,
            result_file,
            time_to_run=time_to_run,
            run_tag=f"cross_ratio={cross_ratio}%"
        )


def run_tpcc_single(
    result_dir: str,
    protocol: str,
    host_num: int,
    worker_num: int,
    partition_num_per_host: int,
    remote_payment_perc: int,
    remote_neworder_perc: int,
    use_cxl_trans: int,
    use_output_thread: int,
    migration_policy: str,
    when_to_move_out: int,
    max_migrated_rows_size: int,
    enable_scc: int,
    scc_mechanism: str,
    pre_migrate: str,
    logging_type: str,
    wal_group_commit_time: int,
    model_cxl_search_overhead: int,
    time_to_run: int,
    time_to_warmup: int
) -> None:
    """
    Run a single TPCC benchmark with specified remote transaction percentages.
    """
    filename = (
        f"tpcc-{protocol}-{host_num}-{worker_num}-{partition_num_per_host}-"
        f"{use_cxl_trans}-{use_output_thread}-{migration_policy}-{when_to_move_out}-"
        f"{max_migrated_rows_size}-{enable_scc}-{scc_mechanism}-{pre_migrate}-"
        f"{logging_type}-{wal_group_commit_time}-{model_cxl_search_overhead}.txt"
    )
    
    result_file = _prepare_output(result_dir, filename)
    run_script = _get_script_dir() / "run.sh"
    
    args = [
        "TPCC", protocol, host_num, worker_num, partition_num_per_host, "mixed",
        remote_payment_perc, remote_neworder_perc, use_cxl_trans, use_output_thread, 1,
        migration_policy, when_to_move_out, max_migrated_rows_size, enable_scc,
        scc_mechanism, pre_migrate, time_to_run, time_to_warmup, logging_type,
        wal_group_commit_time, model_cxl_search_overhead, 0
    ]
    run_tag = (
        f"neworder={remote_neworder_perc}%, "
        f"payment={remote_payment_perc}%"
    )
    _run_benchmark(
        run_script,
        args,
        result_file,
        time_to_run=time_to_run,
        run_tag=run_tag
    )


def run_ycsb_single(
    result_dir: str,
    protocol: str,
    host_num: int,
    worker_num: int,
    workload: str,
    keys: int,
    rw_ratio: int,
    zipf_theta: float,
    cross_ratio: int,
    use_cxl_trans: int,
    use_output_thread: int,
    migration_policy: str,
    when_to_move_out: int,
    max_migrated_rows_size: int,
    enable_scc: int,
    scc_mechanism: str,
    pre_migrate: str,
    logging_type: str,
    wal_group_commit_time: int,
    model_cxl_search_overhead: int,
    time_to_run: int,
    time_to_warmup: int,
    keys_per_transaction: int = 10,
    global_key_space: bool = True
) -> None:
    """
    Run one YCSB configuration with explicit key-space sampling.
    """
    if not 0 <= cross_ratio <= 100:
        raise ValueError("cross_ratio must be between 0 and 100")
    if global_key_space and cross_ratio != 0:
        raise ValueError("cross_ratio must be 0 when global_key_space is true")

    key_space = "global" if global_key_space else "partitioned"
    key_space_suffix = (
        "" if global_key_space else f"-partitioned-cross{cross_ratio}"
    )
    keys_per_txn_suffix = "" if keys_per_transaction == 10 else f"-kpt{keys_per_transaction}"
    filename = (
        f"ycsb-{protocol}-{workload}-{host_num}-{worker_num}-{keys}-{rw_ratio}-{zipf_theta}-"
        f"{use_cxl_trans}-{use_output_thread}-{migration_policy}-{when_to_move_out}-"
        f"{max_migrated_rows_size}-{enable_scc}-{scc_mechanism}-{pre_migrate}-"
        f"{logging_type}-{wal_group_commit_time}-{model_cxl_search_overhead}"
        f"{key_space_suffix}{keys_per_txn_suffix}.txt"
    )
    
    result_file = _prepare_output(result_dir, filename)
    run_script = _get_script_dir() / "run.sh"
    
    args = [
        "YCSB", protocol, host_num, worker_num, workload, keys, rw_ratio, zipf_theta,
        cross_ratio, use_cxl_trans, use_output_thread, 1, migration_policy,
        when_to_move_out, max_migrated_rows_size, enable_scc, scc_mechanism,
        pre_migrate, time_to_run, time_to_warmup, logging_type,
        wal_group_commit_time, model_cxl_search_overhead, 0,
        keys_per_transaction, str(global_key_space).lower()
    ]
    run_tag = (
        "key_space=global"
        if global_key_space
        else f"key_space={key_space}, cross_ratio={cross_ratio}%"
    )
    _run_benchmark(
        run_script,
        args,
        result_file,
        time_to_run=time_to_run,
        run_tag=run_tag
    )


if __name__ == "__main__":
    print("This module provides benchmark execution functions.")
    print("Import and use the functions in your scripts.")
    print("\nAvailable functions:")
    print("  - run_experiments() - Generic function to run experiment combinations")
    print("  - run_remote_txn_overhead_tpcc() - Run one TPCC cross-warehouse configuration")
    print("  - run_remote_txn_overhead_ycsb() - Run YCSB key-space configurations")
    print("  - run_tpcc_single() - Run single TPCC configuration")
    print("  - run_ycsb_single() - Run single YCSB configuration")
