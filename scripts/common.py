#!/usr/bin/env python3
"""
Common benchmark execution functions for TPC-C, YCSB, and SmallBank workloads.
Provides functions to run database benchmarks and save results to files.
"""

import csv
import json
import re
import shlex
import subprocess
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from functools import lru_cache
from itertools import product
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple


# These constants define the execution modes validated by the AE workflow.
# Supported custom sweep dimensions remain next to the workload-specific
# configs in run_ycsb.py, run_smallbank.py, and run_tpcc.py.

# Standard workload mixes evaluated in the paper.
_TPCC_QUERY_TYPE = "mixed"
_YCSB_QUERY_TYPE = "rmw"

# Carry inter-host messages through the shared CXL ring buffers. A dedicated
# output dispatcher is unnecessary for this transport.
_USE_CXL_TRANSPORT = 1
_USE_OUTPUT_THREAD = 0

# Use Tigon's migrated-row copy elision and the evaluated cache replacement
# combination. Other Pasha policies are outside the validated AE workflow.
_ENABLE_MIGRATION_OPTIMIZATION = 1
_MIGRATION_POLICY = "Clock"
_WHEN_TO_MOVE_OUT = "OnDemand"

# Keep migrated Pasha rows coherent by writing updates through to their shared
# copies, and initialize non-partitioned/shared tables before measurement.
_ENABLE_SCC = 1
_SCC_MECHANISM = "WriteThrough"
_PRE_MIGRATE = "NonPart"

# Figure 12 uses artifact-level system names for the three XTRA data-access
# configurations. The value uses the existing SCC_MECH position while run.sh
# maps every configuration to the XTRA runtime protocol.
_FIGURE12_SCC_MECHANISMS = {
    "NonTemporal": "NonTemporal",
    "UnifiedCoherence": "UnifiedCoherence",
    "DRAMCache": "DRAMCache",
}

# All evaluated systems use per-worker CXL-backed WAL. EPOCH_LENGTH remains a
# required run.sh position but is ignored by CXL_WAL.
_LOGGING_TYPE = "CXL_WAL"
_EPOCH_LENGTH = 10_000

# Do not inject synthetic index-search work or collect auxiliary per-VM logs;
# each Python driver already captures and validates the benchmark output.
_MODEL_CXL_SEARCH_OVERHEAD = 0
_GATHER_OUTPUTS = 0


def _get_script_dir() -> Path:
    """Get the scripts directory path."""
    return Path(__file__).parent


def motor_reference_summary(figure: str, workload: str) -> Path:
    """Return the tracked Motor reference summary for one Figure panel."""
    return (
        _get_script_dir().parent
        / "results"
        / "motor"
        / figure
        / workload
        / "summary.csv"
    )


def _utc_now() -> str:
    """Return a stable, timezone-qualified UTC timestamp."""
    return datetime.now(timezone.utc).isoformat()


@lru_cache(maxsize=1)
def _get_source_identity() -> Tuple[str, bool]:
    """Return the repository commit and whether the source tree is dirty."""
    project_root = _get_script_dir().parent
    try:
        commit = subprocess.run(
            ["git", "-C", str(project_root), "rev-parse", "HEAD"],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()
        dirty = bool(
            subprocess.run(
                ["git", "-C", str(project_root), "status", "--porcelain"],
                check=True,
                capture_output=True,
                text=True,
            ).stdout.strip()
        )
        return commit, dirty
    except (OSError, subprocess.CalledProcessError):
        return "unavailable", False


def _expected_build_mode(system_name: str) -> str:
    """Map the artifact-level system selector to its compiled build mode."""
    return "NHCC" if system_name == "XTRA-NHCC" else "HCC"


def _scc_mechanism_for_system(system_name: str) -> str:
    """Select the validated data-access mechanism for an artifact system."""
    return _FIGURE12_SCC_MECHANISMS.get(system_name, _SCC_MECHANISM)


class BenchmarkRunError(RuntimeError):
    """Raised when a benchmark does not produce a validated result."""


@dataclass(frozen=True)
class BenchmarkRunResult:
    """Validated metrics and provenance for one benchmark process."""

    metrics: Dict[str, float]
    command: str
    started_at_utc: str
    finished_at_utc: str
    source_commit: str
    source_dirty: bool
    system_name: str
    expected_build_mode: str
    observed_build_mode: str
    output_file: Path


def _csv_value(value: Any) -> Any:
    """Serialize compound configuration values without losing structure."""
    if isinstance(value, (dict, list, tuple)):
        return json.dumps(value, separators=(",", ":"))
    if isinstance(value, bool):
        return str(value).lower()
    return value


class ExperimentResultSession:
    """Own one experiment result directory and finalize it atomically."""

    _MANIFEST_PARTIAL = "manifest.json.partial"
    _SUMMARY_PARTIAL = "summary.csv.partial"
    _SUMMARY_METRICS = (
        "throughput_txn_per_sec",
        "p50_latency_us",
        "p99_latency_us",
    )

    def __init__(
        self,
        result_dir: Path,
        description: str,
        reference_summary: Optional[Path] = None,
        summary_dimension_scales: Optional[
            Dict[str, Tuple[str, int]]
        ] = None,
    ) -> None:
        self.result_dir = result_dir
        self.description = description
        self._reference_summary_path = reference_summary
        self._summary_dimension_scales = dict(summary_dimension_scales or {})
        self._reference_fieldnames: List[str] = []
        self._reference_rows: List[Dict[str, Any]] = []
        self._reference_systems: List[str] = []
        self._manifest_path = result_dir / self._MANIFEST_PARTIAL
        self._summary_path = result_dir / self._SUMMARY_PARTIAL
        self._rows: List[Dict[str, Any]] = []
        self._sweep_fieldnames: List[str] = []
        self._experiments: List[Dict[str, Any]] = []
        self._started_at_utc = ""
        self._source_commit = "unavailable"
        self._source_dirty = False

    def __enter__(self) -> "ExperimentResultSession":
        self._load_reference_summary()
        self.result_dir.parent.mkdir(parents=True, exist_ok=True)
        if self.result_dir.exists():
            if not self.result_dir.is_dir():
                raise FileExistsError(
                    f"Result path exists and is not a directory: {self.result_dir}"
                )
            if any(self.result_dir.iterdir()):
                raise FileExistsError(
                    "Result directory is not empty; choose a fresh RESULT_ROOT_DIR: "
                    f"{self.result_dir}"
                )
        else:
            self.result_dir.mkdir()

        self._started_at_utc = _utc_now()
        self._source_commit, self._source_dirty = _get_source_identity()
        manifest = self._manifest("running")
        try:
            with self._manifest_path.open("x", encoding="utf-8") as output:
                json.dump(manifest, output, indent=2)
                output.write("\n")
        except FileExistsError as exc:
            raise FileExistsError(
                f"Another run already owns result directory: {self.result_dir}"
            ) from exc
        print(
            "Progress files: manifest.json.partial (status), "
            "summary.csv.partial (validated runs)",
            flush=True,
        )
        return self

    def __exit__(self, exc_type: Any, exc: Any, traceback: Any) -> bool:
        if exc is not None:
            self._write_manifest(
                "failed",
                error=(
                    f"{exc_type.__name__}: {exc}"
                    if exc_type is not None
                    else str(exc)
                ),
            )
            return False

        expected_runs = sum(
            experiment["configuration_count"] for experiment in self._experiments
        )
        if len(self._rows) != expected_runs:
            error = (
                f"Expected {expected_runs} validated runs, "
                f"but recorded {len(self._rows)}"
            )
            self._write_manifest("failed", error=error)
            raise BenchmarkRunError(error)

        try:
            self._validate_reference_summary()
        except BenchmarkRunError as exc:
            self._write_manifest("failed", error=str(exc))
            raise

        if self._rows or self._reference_rows:
            self._write_summary(include_reference=True)
            self._summary_path.replace(self.result_dir / "summary.csv")
        self._write_manifest("completed")
        self._manifest_path.replace(self.result_dir / "manifest.json")
        final_files = (
            "manifest.json, summary.csv"
            if self._rows or self._reference_rows
            else "manifest.json"
        )
        print(f"Experiment completed: {self.result_dir.resolve()}")
        if self._reference_rows:
            systems = ", ".join(self._reference_systems)
            row_label = "row" if len(self._reference_rows) == 1 else "rows"
            print(
                f"Included pre-measured reference results: {systems} "
                f"({len(self._reference_rows)} {row_label})",
            )
        print(f"Final results: {final_files}", flush=True)
        return False

    def register_experiment(
        self,
        description: str,
        configuration_count: int,
        configuration_matrix: Dict[str, List[Any]],
    ) -> None:
        """Record one configuration sweep before its first benchmark starts."""
        self._experiments.append(
            {
                "description": description,
                "configuration_count": configuration_count,
                "configuration_matrix": {
                    name: list(values)
                    for name, values in configuration_matrix.items()
                },
            }
        )
        self._write_manifest("running")

    def record(
        self,
        sweep_dimensions: Dict[str, Any],
        result: BenchmarkRunResult,
    ) -> None:
        """Persist one validated benchmark result in the aggregate summary."""
        row: Dict[str, Any] = {
            "system": result.system_name,
        }
        summary_dimensions: Dict[str, Any] = {}
        for name, value in sweep_dimensions.items():
            if name in self._summary_dimension_scales:
                output_name, scale = self._summary_dimension_scales[name]
                value = value * scale
            else:
                output_name = name
            summary_dimensions[output_name] = _csv_value(value)
        row.update(summary_dimensions)
        row.update(
            {
                metric: result.metrics[metric]
                for metric in self._SUMMARY_METRICS
            }
        )

        self._rows.append(row)
        for field in summary_dimensions:
            if field not in self._sweep_fieldnames:
                self._sweep_fieldnames.append(field)
        self._write_summary()
        self._write_manifest("running")

    def _manifest(self, status: str, error: Optional[str] = None) -> Dict[str, Any]:
        manifest: Dict[str, Any] = {
            "schema_version": 3,
            "status": status,
            "description": self.description,
            "invocation": shlex.join([sys.executable, *sys.argv]),
            "source_commit": self._source_commit,
            "source_dirty": self._source_dirty,
            "started_at_utc": self._started_at_utc,
            "completed_runs": len(self._rows),
            "experiments": self._experiments,
        }
        if self._reference_summary_path is not None:
            manifest["reference_results"] = [
                {
                    "systems": self._reference_systems,
                    "path": self._reference_path_for_manifest(),
                    "source": "measured on our RDMA cluster",
                    "row_count": len(self._reference_rows),
                }
            ]
        if status != "running":
            manifest["finished_at_utc"] = _utc_now()
        if error is not None:
            manifest["error"] = error
        return manifest

    def _write_manifest(self, status: str, error: Optional[str] = None) -> None:
        temporary_path = self._manifest_path.with_name(
            f"{self._manifest_path.name}.tmp"
        )
        with temporary_path.open("w", encoding="utf-8") as output:
            json.dump(self._manifest(status, error), output, indent=2)
            output.write("\n")
        temporary_path.replace(self._manifest_path)

    def _load_reference_summary(self) -> None:
        if self._reference_summary_path is None:
            return

        try:
            with self._reference_summary_path.open(
                encoding="utf-8", newline=""
            ) as input_file:
                reader = csv.DictReader(input_file)
                fieldnames = list(reader.fieldnames or [])
                rows = list(reader)
        except FileNotFoundError:
            self._reference_summary_path = None
            return
        except OSError as exc:
            raise BenchmarkRunError(
                f"Cannot read reference summary {self._reference_summary_path}: {exc}"
            ) from exc

        if not fieldnames or not rows:
            raise BenchmarkRunError(
                f"Reference summary has no header or rows: "
                f"{self._reference_summary_path}"
            )
        self._reference_fieldnames = fieldnames
        self._reference_rows = rows
        self._reference_systems = sorted(
            {
                str(row.get("system", ""))
                for row in self._reference_rows
                if row.get("system")
            }
        )

    def _validate_reference_summary(self) -> None:
        if self._reference_summary_path is None:
            return

        expected_fieldnames = [
            "system",
            *self._sweep_fieldnames,
            *self._SUMMARY_METRICS,
        ]
        if self._reference_fieldnames != expected_fieldnames:
            raise BenchmarkRunError(
                "Reference summary columns do not match the generated summary: "
                f"expected {expected_fieldnames}, got {self._reference_fieldnames} "
                f"in {self._reference_summary_path}"
            )

        key_fields = ["system", *self._sweep_fieldnames]
        seen = set()
        for row in [*self._rows, *self._reference_rows]:
            key = tuple(str(row[field]) for field in key_fields)
            if key in seen:
                raise BenchmarkRunError(
                    "Duplicate system/sweep row while merging reference results: "
                    f"{key}"
                )
            seen.add(key)

    def _reference_path_for_manifest(self) -> str:
        if self._reference_summary_path is None:
            return ""
        project_root = _get_script_dir().parent.resolve()
        reference_path = self._reference_summary_path.resolve()
        try:
            return reference_path.relative_to(project_root).as_posix()
        except ValueError:
            return str(reference_path)

    def _write_summary(self, include_reference: bool = False) -> None:
        temporary_path = self._summary_path.with_name(
            f"{self._summary_path.name}.tmp"
        )
        fieldnames = [
            "system",
            *self._sweep_fieldnames,
            *self._SUMMARY_METRICS,
        ]
        with temporary_path.open("w", encoding="utf-8", newline="") as output:
            writer = csv.DictWriter(output, fieldnames=fieldnames)
            writer.writeheader()
            if include_reference:
                writer.writerows(self._reference_rows)
            writer.writerows(self._rows)
        temporary_path.replace(self._summary_path)


def run_experiments(
    result_dir: str,
    configs: Dict[str, List[Any]],
    benchmark_func: Callable,
    description: str = "",
    print_config_func: Callable[[Dict[str, Any], int, int], None] = None,  # type: ignore
    compact_mode: bool = False,
    benchmark_name: str = "",
    result_session: Optional[ExperimentResultSession] = None,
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
        result_session: Optional experiment result owner for validated runs.
                        The complete matrix is stored in its manifest, while
                        only parameters with multiple values are stored as
                        summary dimensions.
    """
    # Calculate total number of configurations
    total_configs = 1
    for options in configs.values():
        total_configs *= len(options)
    
    if total_configs == 0:
        print(f"No configurations to run for {description}")
        return

    if result_session is not None and not compact_mode:
        raise ValueError("Experiment result sessions require compact_mode=True")

    if result_session is not None:
        result_session.register_experiment(description, total_configs, configs)
    
    param_names = list(configs.keys())
    param_values = list(configs.values())
    varying_param_names = [name for name, options in configs.items() if len(options) > 1]
    summary_param_names = [
        name for name in varying_param_names if name != "protocol"
    ]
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
            summary_dims = {name: config[name] for name in summary_param_names}
            progress_names = []
            if "protocol" in config:
                progress_names.append("protocol")
            progress_names.extend(
                name for name in varying_param_names if name != "protocol"
            )
            progress_text = ", ".join(
                f"{name}={_format_compact_dim_value(config[name])}"
                for name in progress_names
            )
            progress_label = f"[{idx}/{total_configs}]"
            print(
                f"{progress_label} Starting: {progress_text or 'configuration'}",
                flush=True,
            )
            configuration_started = time.monotonic()

            def compact_row_callback(
                sub_dims: Dict[str, Any],
                result: BenchmarkRunResult,
            ) -> None:
                if compact_printer is not None:
                    compact_printer.emit_row(
                        varying_dims,
                        sub_dims,
                        result.metrics,
                        completion_indent=" " * (len(progress_label) + 1),
                        elapsed_seconds=time.monotonic() - configuration_started,
                    )
                if result_session is not None:
                    result_session.record(summary_dims, result)

            benchmark_func(
                result_dir=result_dir,
                compact_mode=True,
                compact_row_callback=compact_row_callback,
                atomic_output=result_session is not None,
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


CompactRowCallback = Callable[[Dict[str, Any], BenchmarkRunResult], None]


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
        metrics: Optional[Dict[str, float]],
        completion_indent: str = "",
        elapsed_seconds: Optional[float] = None,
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
        throughput = _format_compact_metric_value(
            metrics["throughput_txn_per_sec"]
        )
        p50 = _format_compact_metric_value(metrics["p50_latency_us"])
        p99 = _format_compact_metric_value(metrics["p99_latency_us"])

        result_text = (
            f"{row_key} {throughput} {p50} {p99}"
            if row_key
            else f"{throughput} {p50} {p99}"
        )
        elapsed_text = (
            f" in {elapsed_seconds:.1f}s" if elapsed_seconds is not None else ""
        )
        print(
            f"{completion_indent}Completed{elapsed_text}: {result_text}",
            flush=True,
        )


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
        "throughput_txn_per_sec": float(total_commit_match.group(1)),
        "p50_latency_us": float(p50_match.group(1)),
        "p99_latency_us": float(p99_match.group(1)),
    }


def _print_global_stats_summary(
    global_stats: Dict[str, float],
    time_to_run: Optional[int],
    run_tag: str = ""
) -> None:
    """Print a concise global metrics summary for terminal output."""
    throughput = global_stats["throughput_txn_per_sec"]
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
    system_name: str,
    time_to_run: Optional[int] = None,
    run_tag: str = "",
    print_summary: bool = True,
    atomic_output: bool = False,
) -> BenchmarkRunResult:
    """Execute one benchmark and return only a validated result."""
    cmd = [str(script_path)] + [str(arg) for arg in args]
    command = shlex.join(cmd)
    source_commit, source_dirty = _get_source_identity()
    expected_build_mode = _expected_build_mode(system_name)
    observed_build_modes = set()
    last_global_stats: Optional[Dict[str, float]] = None
    started_at_utc = _utc_now()
    partial_file = output_file.with_name(f"{output_file.name}.partial")
    active_output = partial_file if atomic_output else output_file

    if atomic_output:
        conflicts = [path for path in (output_file, partial_file) if path.exists()]
        if conflicts:
            raise FileExistsError(
                "Benchmark output already exists: "
                + ", ".join(str(path) for path in conflicts)
            )

    open_mode = "x" if atomic_output else "a"
    try:
        with active_output.open(open_mode, encoding="utf-8") as output:
            output.write(f"[artifact] started_at_utc: {started_at_utc}\n")
            output.write(f"[artifact] source_commit: {source_commit}\n")
            output.write(f"[artifact] source_dirty: {str(source_dirty).lower()}\n")
            output.write(f"[artifact] system: {system_name}\n")
            output.write(f"[artifact] expected_build_mode: {expected_build_mode}\n")
            output.write(f"[artifact] command: {command}\n")
            output.flush()

            with subprocess.Popen(
                cmd,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
            ) as process:
                if process.stdout is not None:
                    for line in process.stdout:
                        output.write(line)
                        if "Build mode:" in line:
                            build_mode_match = re.search(
                                r"Build mode:\s*(HCC|NHCC)\b", line
                            )
                            if build_mode_match is not None:
                                observed_build_modes.add(build_mode_match.group(1))
                        parsed = _parse_global_stats_line(line)
                        if parsed is not None:
                            last_global_stats = parsed
                return_code = process.wait()
            finished_at_utc = _utc_now()

            validation_errors = []
            if return_code != 0:
                validation_errors.append(
                    f"benchmark process exited with code {return_code}"
                )
            if last_global_stats is None:
                validation_errors.append("Global Stats not found or invalid")
            if observed_build_modes != {expected_build_mode}:
                observed_text = (
                    ",".join(sorted(observed_build_modes))
                    if observed_build_modes
                    else "missing"
                )
                validation_errors.append(
                    "build mode mismatch: "
                    f"expected {expected_build_mode}, observed {observed_text}"
                )

            status = "failed" if validation_errors else "completed"
            output.write(f"[artifact] finished_at_utc: {finished_at_utc}\n")
            output.write(f"[artifact] exit_code: {return_code}\n")
            output.write(
                "[artifact] observed_build_mode: "
                + (
                    ",".join(sorted(observed_build_modes))
                    if observed_build_modes
                    else "missing"
                )
                + "\n"
            )
            output.write(f"[artifact] status: {status}\n")
            if validation_errors:
                output.write(
                    f"[artifact] error: {'; '.join(validation_errors)}\n"
                )
    except OSError as exc:
        raise BenchmarkRunError(
            f"Failed to execute benchmark command {command}: {exc}"
        ) from exc

    if validation_errors:
        raise BenchmarkRunError(
            f"Benchmark validation failed for {output_file}: "
            + "; ".join(validation_errors)
        )

    if last_global_stats is None:
        raise AssertionError("Validated benchmark result is missing Global Stats")

    if atomic_output:
        partial_file.replace(output_file)

    result = BenchmarkRunResult(
        metrics=last_global_stats,
        command=command,
        started_at_utc=started_at_utc,
        finished_at_utc=finished_at_utc,
        source_commit=source_commit,
        source_dirty=source_dirty,
        system_name=system_name,
        expected_build_mode=expected_build_mode,
        observed_build_mode=next(iter(observed_build_modes)),
        output_file=output_file,
    )
    if print_summary:
        _print_global_stats_summary(result.metrics, time_to_run, run_tag)
    return result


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
    hcc_budget_bytes: int,
    time_to_run: int,
    time_to_warmup: int,
    cross_warehouse_pair: Tuple[int, int],
    compact_mode: bool = False,
    compact_row_callback: Optional[CompactRowCallback] = None,
    atomic_output: bool = False,
) -> None:
    """
    Run TPCC with explicit NewOrder and Payment remote-access probabilities.

    cross_warehouse_pair is ordered as (NewOrder per-Order-Line probability,
    Payment per-transaction probability). The standard mixed transaction
    workload is used for all configurations.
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

    scc_mechanism = _scc_mechanism_for_system(protocol)
    filename = (
        f"tpcc-{protocol}-{host_num}-{worker_num}-{partition_num_per_host}-"
        f"{_USE_CXL_TRANSPORT}-{_USE_OUTPUT_THREAD}-{_MIGRATION_POLICY}-"
        f"{_WHEN_TO_MOVE_OUT}-{hcc_budget_bytes}-{_ENABLE_SCC}-"
        f"{scc_mechanism}-{_PRE_MIGRATE}-{_LOGGING_TYPE}-{_EPOCH_LENGTH}-"
        f"{_MODEL_CXL_SEARCH_OVERHEAD}-"
        f"neworder{neworder_cross_ratio}-payment{payment_cross_ratio}.txt"
    )

    result_file = _prepare_output(result_dir, filename)
    run_script = _get_script_dir() / "run.sh"

    args = [
        "TPCC", protocol, host_num, worker_num, partition_num_per_host,
        _TPCC_QUERY_TYPE, neworder_cross_ratio, payment_cross_ratio,
        _USE_CXL_TRANSPORT, _USE_OUTPUT_THREAD,
        _ENABLE_MIGRATION_OPTIMIZATION, _MIGRATION_POLICY,
        _WHEN_TO_MOVE_OUT, hcc_budget_bytes, _ENABLE_SCC,
        scc_mechanism, _PRE_MIGRATE, time_to_run, time_to_warmup,
        _LOGGING_TYPE, _EPOCH_LENGTH, _MODEL_CXL_SEARCH_OVERHEAD,
        _GATHER_OUTPUTS,
    ]
    run_tag = (
        f"neworder_cross_warehouse_ratio={neworder_cross_ratio}%, "
        f"payment_cross_warehouse_ratio={payment_cross_ratio}%"
    )
    stats = _run_benchmark(
        run_script,
        args,
        result_file,
        system_name=protocol,
        time_to_run=time_to_run,
        run_tag=run_tag,
        print_summary=not compact_mode,
        atomic_output=atomic_output,
    )
    if compact_row_callback is not None:
        compact_row_callback({}, stats)


def run_remote_txn_overhead_ycsb(
    result_dir: str,
    protocol: str,
    host_num: int,
    worker_num: int,
    keys: int,
    rw_ratio: int,
    zipf_theta: float,
    hcc_budget_bytes: int,
    time_to_run: int,
    time_to_warmup: int,
    keys_per_transaction: int = 10,
    global_key_space: bool = True,
    cross_ratio: int = 0,
    compact_mode: bool = False,
    compact_row_callback: Optional[CompactRowCallback] = None,
    atomic_output: bool = False,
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
    scc_mechanism = _scc_mechanism_for_system(protocol)
    filename = (
        f"ycsb-{protocol}-{_YCSB_QUERY_TYPE}-{host_num}-{worker_num}-{keys}-"
        f"{rw_ratio}-{zipf_theta}-{_USE_CXL_TRANSPORT}-{_USE_OUTPUT_THREAD}-"
        f"{_MIGRATION_POLICY}-{_WHEN_TO_MOVE_OUT}-{hcc_budget_bytes}-"
        f"{_ENABLE_SCC}-{scc_mechanism}-{_PRE_MIGRATE}-{_LOGGING_TYPE}-"
        f"{_EPOCH_LENGTH}-{_MODEL_CXL_SEARCH_OVERHEAD}"
        f"{key_space_suffix}{keys_per_txn_suffix}.txt"
    )

    result_file = _prepare_output(result_dir, filename)
    run_script = _get_script_dir() / "run.sh"

    args = [
        "YCSB", protocol, host_num, worker_num, _YCSB_QUERY_TYPE, keys,
        rw_ratio, zipf_theta, cross_ratio, _USE_CXL_TRANSPORT,
        _USE_OUTPUT_THREAD, _ENABLE_MIGRATION_OPTIMIZATION,
        _MIGRATION_POLICY, _WHEN_TO_MOVE_OUT, hcc_budget_bytes,
        _ENABLE_SCC, scc_mechanism, _PRE_MIGRATE, time_to_run,
        time_to_warmup, _LOGGING_TYPE, _EPOCH_LENGTH,
        _MODEL_CXL_SEARCH_OVERHEAD, _GATHER_OUTPUTS,
        keys_per_transaction, str(global_key_space).lower(),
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
        system_name=protocol,
        time_to_run=time_to_run,
        run_tag=run_tag,
        print_summary=not compact_mode,
        atomic_output=atomic_output,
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
    hcc_budget_bytes: int,
    time_to_run: int,
    time_to_warmup: int,
    global_key_space: bool = True,
    cross_ratio: int = 0,
    compact_mode: bool = False,
    compact_row_callback: Optional[CompactRowCallback] = None,
    atomic_output: bool = False,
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
    scc_mechanism = _scc_mechanism_for_system(protocol)
    filename = (
        f"smallbank-{protocol}-{host_num}-{worker_num}-{keys}-{zipf_theta}-"
        f"{_USE_CXL_TRANSPORT}-{_USE_OUTPUT_THREAD}-{_MIGRATION_POLICY}-"
        f"{_WHEN_TO_MOVE_OUT}-{hcc_budget_bytes}-{_ENABLE_SCC}-"
        f"{scc_mechanism}-{_PRE_MIGRATE}-{_LOGGING_TYPE}-{_EPOCH_LENGTH}-"
        f"{_MODEL_CXL_SEARCH_OVERHEAD}"
        f"{key_space_suffix}.txt"
    )

    result_file = _prepare_output(result_dir, filename)
    run_script = _get_script_dir() / "run.sh"

    args = [
        "SmallBank", protocol, host_num, worker_num, keys, zipf_theta,
        cross_ratio, _USE_CXL_TRANSPORT, _USE_OUTPUT_THREAD,
        _ENABLE_MIGRATION_OPTIMIZATION, _MIGRATION_POLICY,
        _WHEN_TO_MOVE_OUT, hcc_budget_bytes, _ENABLE_SCC,
        scc_mechanism, _PRE_MIGRATE, time_to_run, time_to_warmup,
        _LOGGING_TYPE, _EPOCH_LENGTH, _MODEL_CXL_SEARCH_OVERHEAD,
        _GATHER_OUTPUTS, str(global_key_space).lower(),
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
        system_name=protocol,
        time_to_run=time_to_run,
        run_tag=run_tag,
        print_summary=not compact_mode,
        atomic_output=atomic_output,
    )
    if compact_row_callback is not None:
        compact_row_callback({"key_space": key_space}, stats)


def run_tpcc_single(
    result_dir: str,
    protocol: str,
    host_num: int,
    worker_num: int,
    partition_num_per_host: int,
    remote_payment_perc: int,
    remote_neworder_perc: int,
    hcc_budget_bytes: int,
    time_to_run: int,
    time_to_warmup: int,
) -> None:
    """
    Run a single TPCC benchmark with specified remote transaction percentages.
    """
    filename = (
        f"tpcc-{protocol}-{host_num}-{worker_num}-{partition_num_per_host}-"
        f"{_USE_CXL_TRANSPORT}-{_USE_OUTPUT_THREAD}-{_MIGRATION_POLICY}-"
        f"{_WHEN_TO_MOVE_OUT}-{hcc_budget_bytes}-{_ENABLE_SCC}-"
        f"{_SCC_MECHANISM}-{_PRE_MIGRATE}-{_LOGGING_TYPE}-{_EPOCH_LENGTH}-"
        f"{_MODEL_CXL_SEARCH_OVERHEAD}.txt"
    )
    
    result_file = _prepare_output(result_dir, filename)
    run_script = _get_script_dir() / "run.sh"
    
    args = [
        "TPCC", protocol, host_num, worker_num, partition_num_per_host,
        _TPCC_QUERY_TYPE, remote_payment_perc, remote_neworder_perc,
        _USE_CXL_TRANSPORT, _USE_OUTPUT_THREAD,
        _ENABLE_MIGRATION_OPTIMIZATION, _MIGRATION_POLICY,
        _WHEN_TO_MOVE_OUT, hcc_budget_bytes, _ENABLE_SCC,
        _SCC_MECHANISM, _PRE_MIGRATE, time_to_run, time_to_warmup,
        _LOGGING_TYPE, _EPOCH_LENGTH, _MODEL_CXL_SEARCH_OVERHEAD,
        _GATHER_OUTPUTS,
    ]
    run_tag = (
        f"neworder={remote_neworder_perc}%, "
        f"payment={remote_payment_perc}%"
    )
    _run_benchmark(
        run_script,
        args,
        result_file,
        system_name=protocol,
        time_to_run=time_to_run,
        run_tag=run_tag,
    )


def run_ycsb_single(
    result_dir: str,
    protocol: str,
    host_num: int,
    worker_num: int,
    keys: int,
    rw_ratio: int,
    zipf_theta: float,
    cross_ratio: int,
    hcc_budget_bytes: int,
    time_to_run: int,
    time_to_warmup: int,
    keys_per_transaction: int = 10,
    global_key_space: bool = True,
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
        f"ycsb-{protocol}-{_YCSB_QUERY_TYPE}-{host_num}-{worker_num}-{keys}-"
        f"{rw_ratio}-{zipf_theta}-{_USE_CXL_TRANSPORT}-{_USE_OUTPUT_THREAD}-"
        f"{_MIGRATION_POLICY}-{_WHEN_TO_MOVE_OUT}-{hcc_budget_bytes}-"
        f"{_ENABLE_SCC}-{_SCC_MECHANISM}-{_PRE_MIGRATE}-{_LOGGING_TYPE}-"
        f"{_EPOCH_LENGTH}-{_MODEL_CXL_SEARCH_OVERHEAD}"
        f"{key_space_suffix}{keys_per_txn_suffix}.txt"
    )
    
    result_file = _prepare_output(result_dir, filename)
    run_script = _get_script_dir() / "run.sh"
    
    args = [
        "YCSB", protocol, host_num, worker_num, _YCSB_QUERY_TYPE, keys,
        rw_ratio, zipf_theta, cross_ratio, _USE_CXL_TRANSPORT,
        _USE_OUTPUT_THREAD, _ENABLE_MIGRATION_OPTIMIZATION,
        _MIGRATION_POLICY, _WHEN_TO_MOVE_OUT, hcc_budget_bytes,
        _ENABLE_SCC, _SCC_MECHANISM, _PRE_MIGRATE, time_to_run,
        time_to_warmup, _LOGGING_TYPE, _EPOCH_LENGTH,
        _MODEL_CXL_SEARCH_OVERHEAD, _GATHER_OUTPUTS,
        keys_per_transaction, str(global_key_space).lower(),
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
        system_name=protocol,
        time_to_run=time_to_run,
        run_tag=run_tag,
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
