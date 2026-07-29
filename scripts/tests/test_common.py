#!/usr/bin/env python3

import csv
import io
import json
import shlex
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path


SCRIPTS_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SCRIPTS_DIR))

from common import (  # noqa: E402
    BenchmarkRunError,
    ExperimentResultSession,
    _run_benchmark,
    _scc_mechanism_for_system,
    run_experiments,
)


GLOBAL_STATS = (
    "Global Stats: total_commit: 123 P50_latency: 4 us P99_latency: 9 us"
)


def shell_command(
    build_mode: str, include_stats: bool = True, exit_code: int = 0
) -> str:
    lines = [f"Build mode: {build_mode}"]
    if include_stats:
        lines.append(GLOBAL_STATS)
    arguments = " ".join(shlex.quote(line) for line in lines)
    return f"printf '%s\\n' {arguments}; exit {exit_code}"


class BenchmarkRunTest(unittest.TestCase):
    def test_figure12_systems_select_their_data_access_mechanisms(self) -> None:
        self.assertEqual(
            _scc_mechanism_for_system("NonTemporal"), "NonTemporal"
        )
        self.assertEqual(
            _scc_mechanism_for_system("UnifiedCoherence"),
            "UnifiedCoherence",
        )
        self.assertEqual(_scc_mechanism_for_system("DRAMCache"), "DRAMCache")
        self.assertEqual(_scc_mechanism_for_system("XTRA"), "WriteThrough")

    def test_atomic_output_is_finalized_after_validation(self) -> None:
        with tempfile.TemporaryDirectory() as temporary_dir:
            output_file = Path(temporary_dir) / "result.txt"
            result = _run_benchmark(
                Path("/bin/sh"),
                ["-c", shell_command("HCC")],
                output_file,
                system_name="XTRA",
                print_summary=False,
                atomic_output=True,
            )

            self.assertTrue(output_file.is_file())
            self.assertFalse(Path(f"{output_file}.partial").exists())
            self.assertEqual(
                result.metrics["throughput_txn_per_sec"], 123.0
            )
            self.assertEqual(result.observed_build_mode, "HCC")
            output = output_file.read_text(encoding="utf-8")
            self.assertIn("[artifact] status: completed", output)
            self.assertIn("[artifact] command:", output)

    def test_nhcc_selector_requires_nhcc_output(self) -> None:
        with tempfile.TemporaryDirectory() as temporary_dir:
            output_file = Path(temporary_dir) / "result.txt"
            result = _run_benchmark(
                Path("/bin/sh"),
                ["-c", shell_command("NHCC (LamportFast enabled)")],
                output_file,
                system_name="XTRA-NHCC",
                print_summary=False,
                atomic_output=True,
            )

            self.assertEqual(result.observed_build_mode, "NHCC")

    def test_validation_failures_leave_partial_output(self) -> None:
        cases = {
            "nonzero": shell_command("HCC", exit_code=7),
            "missing_stats": shell_command("HCC", include_stats=False),
            "wrong_mode": shell_command("NHCC"),
        }
        with tempfile.TemporaryDirectory() as temporary_dir:
            for name, command in cases.items():
                with self.subTest(name=name):
                    output_file = Path(temporary_dir) / f"{name}.txt"
                    with self.assertRaises(BenchmarkRunError):
                        _run_benchmark(
                            Path("/bin/sh"),
                            ["-c", command],
                            output_file,
                            system_name="XTRA",
                            print_summary=False,
                            atomic_output=True,
                        )

                    self.assertFalse(output_file.exists())
                    partial_file = Path(f"{output_file}.partial")
                    self.assertTrue(partial_file.is_file())
                    self.assertIn(
                        "[artifact] status: failed",
                        partial_file.read_text(encoding="utf-8"),
                    )


class ExperimentResultSessionTest(unittest.TestCase):
    def test_run_experiments_enables_atomic_output_and_records_rows(self) -> None:
        with tempfile.TemporaryDirectory() as temporary_dir:
            result_dir = Path(temporary_dir) / "fig8" / "ycsb"
            reference_summary = Path(temporary_dir) / "motor.csv"
            reference_summary.write_text(
                "system,total_records,cross_warehouse_pair,"
                "throughput_txn_per_sec,"
                "p50_latency_us,p99_latency_us\n"
                'Motor,2400000,"[1,15]",321,5,10\n',
                encoding="utf-8",
            )
            partial_system_orders = []

            def benchmark(
                result_dir: str,
                protocol: str,
                host_num: int,
                worker_num: int,
                keys: int,
                cross_warehouse_pair,
                compact_mode: bool,
                compact_row_callback,
                atomic_output: bool,
            ) -> None:
                self.assertTrue(compact_mode)
                self.assertTrue(atomic_output)
                neworder_ratio, payment_ratio = cross_warehouse_pair
                output_file = Path(result_dir) / (
                    f"{protocol}-{host_num}-{worker_num}-{keys}-"
                    f"{neworder_ratio}-{payment_ratio}.txt"
                )
                build_mode = (
                    "NHCC (LamportFast enabled)"
                    if protocol == "XTRA-NHCC"
                    else "HCC"
                )
                result = _run_benchmark(
                    Path("/bin/sh"),
                    ["-c", shell_command(build_mode)],
                    output_file,
                    system_name=protocol,
                    print_summary=False,
                    atomic_output=atomic_output,
                )
                compact_row_callback({}, result)
                with (Path(result_dir) / "summary.csv.partial").open(
                    encoding="utf-8", newline=""
                ) as partial_summary:
                    partial_system_orders.append(
                        [
                            row["system"]
                            for row in csv.DictReader(partial_summary)
                        ]
                    )

            terminal_output = io.StringIO()
            with redirect_stdout(terminal_output):
                with ExperimentResultSession(
                    result_dir,
                    "Figure 8(a)",
                    reference_summary=reference_summary,
                    summary_dimension_scales={
                        "keys": ("total_records", 8)
                    },
                ) as session:
                    run_experiments(
                        str(result_dir),
                        {
                            "protocol": ["XTRA", "XTRA-NHCC"],
                            "host_num": [8],
                            "worker_num": [3],
                            "keys": [300_000, 1_250_000],
                            "cross_warehouse_pair": [(1, 15), (5, 55)],
                        },
                        benchmark,
                        "Figure 8(a)",
                        compact_mode=True,
                        benchmark_name="ycsb",
                        result_session=session,
                    )

            progress = terminal_output.getvalue()
            self.assertIn(
                "Progress files: manifest.json.partial (status), "
                "summary.csv.partial (validated runs)",
                progress,
            )
            self.assertIn(
                "[1/8] Starting: protocol=XTRA, keys=300000, "
                "cross_warehouse_pair=1/15",
                progress,
            )
            self.assertRegex(
                progress,
                r"(?m)^      Completed in \d+\.\d+s: "
                r"XTRA-300000-1/15 123 4 9$",
            )
            self.assertIn(
                f"Experiment completed: {result_dir.resolve()}", progress
            )
            self.assertIn(
                "Included pre-measured reference results: Motor (1 row)",
                progress,
            )
            self.assertIn("Final results: manifest.json, summary.csv", progress)

            with (result_dir / "summary.csv").open(
                encoding="utf-8", newline=""
            ) as summary:
                reader = csv.DictReader(summary)
                rows = list(reader)
                self.assertEqual(
                    reader.fieldnames,
                    [
                        "system",
                        "total_records",
                        "cross_warehouse_pair",
                        "throughput_txn_per_sec",
                        "p50_latency_us",
                        "p99_latency_us",
                    ],
                )
            self.assertEqual(len(rows), 9)
            self.assertEqual(
                [row["system"] for row in rows],
                ["Motor"] + ["XTRA"] * 4 + ["XTRA-NHCC"] * 4,
            )
            self.assertEqual(rows[0]["total_records"], "2400000")
            self.assertEqual(rows[0]["cross_warehouse_pair"], "[1,15]")
            self.assertEqual(rows[0]["throughput_txn_per_sec"], "321")
            self.assertNotIn("worker_num", rows[0])
            self.assertNotIn("command", rows[0])
            self.assertTrue(partial_system_orders)
            self.assertTrue(
                all(
                    "Motor" not in system_order
                    for system_order in partial_system_orders
                )
            )

            manifest = json.loads(
                (result_dir / "manifest.json").read_text(encoding="utf-8")
            )
            self.assertEqual(manifest["schema_version"], 3)
            self.assertEqual(manifest["completed_runs"], 8)
            self.assertEqual(
                manifest["reference_results"],
                [
                    {
                        "systems": ["Motor"],
                        "path": str(reference_summary),
                        "source": "measured on our RDMA cluster",
                        "row_count": 1,
                    }
                ],
            )
            experiment = manifest["experiments"][0]
            self.assertEqual(experiment["configuration_count"], 8)
            self.assertEqual(
                experiment["configuration_matrix"]["cross_warehouse_pair"],
                [[1, 15], [5, 55]],
            )
            self.assertEqual(
                experiment["configuration_matrix"]["worker_num"], [3]
            )

    def test_completed_session_writes_manifest_and_summary(self) -> None:
        with tempfile.TemporaryDirectory() as temporary_dir:
            result_dir = Path(temporary_dir) / "fig11" / "ycsb"
            with ExperimentResultSession(
                result_dir, "Figure 11(a)"
            ) as session:
                session.register_experiment(
                    "HCC",
                    2,
                    {
                        "protocol": ["XTRA"],
                        "hcc_budget_bytes": [200, 100],
                    },
                )
                (result_dir / "hcc").mkdir()
                for budget in (200, 100):
                    hcc_result = _run_benchmark(
                        Path("/bin/sh"),
                        ["-c", shell_command("HCC")],
                        result_dir / "hcc" / f"hcc-{budget}.txt",
                        system_name="XTRA",
                        print_summary=False,
                        atomic_output=True,
                    )
                    session.record(
                        {"hcc_budget_bytes": budget}, hcc_result
                    )

                session.register_experiment(
                    "NHCC",
                    1,
                    {
                        "protocol": ["XTRA-NHCC"],
                        "hcc_budget_bytes": [200],
                    },
                )
                (result_dir / "hcc0").mkdir()
                nhcc_result = _run_benchmark(
                    Path("/bin/sh"),
                    ["-c", shell_command("NHCC (LamportFast enabled)")],
                    result_dir / "hcc0" / "nhcc.txt",
                    system_name="XTRA-NHCC",
                    print_summary=False,
                    atomic_output=True,
                )
                session.record({}, nhcc_result)

            manifest = json.loads(
                (result_dir / "manifest.json").read_text(encoding="utf-8")
            )
            self.assertEqual(manifest["status"], "completed")
            self.assertEqual(manifest["schema_version"], 3)
            self.assertEqual(manifest["completed_runs"], 3)
            self.assertEqual(len(manifest["experiments"]), 2)
            self.assertEqual(
                manifest["experiments"][0]["configuration_matrix"],
                {
                    "protocol": ["XTRA"],
                    "hcc_budget_bytes": [200, 100],
                },
            )
            self.assertFalse((result_dir / "manifest.json.partial").exists())

            with (result_dir / "summary.csv").open(
                encoding="utf-8", newline=""
            ) as summary:
                reader = csv.DictReader(summary)
                rows = list(reader)
                self.assertEqual(
                    reader.fieldnames,
                    [
                        "system",
                        "hcc_budget_bytes",
                        "throughput_txn_per_sec",
                        "p50_latency_us",
                        "p99_latency_us",
                    ],
                )
            self.assertEqual(
                [row["system"] for row in rows],
                ["XTRA", "XTRA", "XTRA-NHCC"],
            )
            self.assertEqual(
                [row["hcc_budget_bytes"] for row in rows],
                ["200", "100", ""],
            )
            self.assertNotIn("observed_build_mode", rows[0])
            self.assertNotIn("raw_log", rows[0])
            self.assertIn(
                "[artifact] observed_build_mode: HCC",
                (result_dir / "hcc" / "hcc-200.txt").read_text(
                    encoding="utf-8"
                ),
            )
            self.assertIn(
                "[artifact] observed_build_mode: NHCC",
                (result_dir / "hcc0" / "nhcc.txt").read_text(encoding="utf-8"),
            )

    def test_failed_session_keeps_partial_manifest(self) -> None:
        with tempfile.TemporaryDirectory() as temporary_dir:
            result_dir = Path(temporary_dir) / "fig8" / "ycsb"
            with self.assertRaises(BenchmarkRunError):
                with ExperimentResultSession(result_dir, "Figure 8(a)"):
                    _run_benchmark(
                        Path("/bin/sh"),
                        ["-c", shell_command("HCC", include_stats=False)],
                        result_dir / "failed.txt",
                        system_name="XTRA",
                        print_summary=False,
                        atomic_output=True,
                    )

            manifest = json.loads(
                (result_dir / "manifest.json.partial").read_text(encoding="utf-8")
            )
            self.assertEqual(manifest["status"], "failed")
            self.assertFalse((result_dir / "manifest.json").exists())

    def test_nonempty_result_directory_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as temporary_dir:
            result_dir = Path(temporary_dir) / "fig8" / "ycsb"
            result_dir.mkdir(parents=True)
            (result_dir / "existing.txt").write_text("old", encoding="utf-8")

            with self.assertRaisesRegex(FileExistsError, "fresh RESULT_ROOT_DIR"):
                with ExperimentResultSession(result_dir, "Figure 8(a)"):
                    pass

    def test_empty_result_directory_is_allowed(self) -> None:
        with tempfile.TemporaryDirectory() as temporary_dir:
            result_dir = Path(temporary_dir) / "fig8" / "ycsb"
            result_dir.mkdir(parents=True)

            with ExperimentResultSession(result_dir, "Figure 8(a)"):
                pass

            self.assertTrue((result_dir / "manifest.json").is_file())

    def test_missing_optional_reference_is_silently_ignored(self) -> None:
        with tempfile.TemporaryDirectory() as temporary_dir:
            result_dir = Path(temporary_dir) / "fig8" / "ycsb"
            missing_summary = Path(temporary_dir) / "missing-reference.csv"
            terminal_output = io.StringIO()

            with redirect_stdout(terminal_output):
                with ExperimentResultSession(
                    result_dir,
                    "Figure 8(a)",
                    reference_summary=missing_summary,
                ):
                    pass

            manifest = json.loads(
                (result_dir / "manifest.json").read_text(encoding="utf-8")
            )
            self.assertNotIn("reference_results", manifest)
            self.assertNotIn("reference", terminal_output.getvalue().lower())

    def test_reference_summary_schema_must_match_generated_summary(self) -> None:
        with tempfile.TemporaryDirectory() as temporary_dir:
            result_dir = Path(temporary_dir) / "fig8" / "ycsb"
            reference_summary = Path(temporary_dir) / "motor.csv"
            reference_summary.write_text(
                "system,unexpected,throughput_txn_per_sec,"
                "p50_latency_us,p99_latency_us\n"
                "Motor,value,321,5,10\n",
                encoding="utf-8",
            )

            with self.assertRaisesRegex(
                BenchmarkRunError,
                "Reference summary columns do not match",
            ):
                with ExperimentResultSession(
                    result_dir,
                    "Figure 8(a)",
                    reference_summary=reference_summary,
                ):
                    pass

            manifest = json.loads(
                (result_dir / "manifest.json.partial").read_text(encoding="utf-8")
            )
            self.assertEqual(manifest["status"], "failed")


if __name__ == "__main__":
    unittest.main()
