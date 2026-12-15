#!/usr/bin/env python3
"""Run the XTRA §4.5 fail-stop experiments and replay the transaction traces."""

import argparse
import collections
import contextlib
import json
import os
from pathlib import Path
import re
import shlex
import signal
import socket
import statistics
import struct
import subprocess
import sys
import time
import uuid

ROOT = Path(__file__).resolve().parents[1]
HOSTS = 8
WORKLOADS = ("ycsb", "smallbank", "tpcc")
TPCC_ROWS_PER_WAREHOUSE = 1 + 10 + 10 * 3000 + 100000
FAULTS = ("txn_locked", "wal_published", "mid_unlock", "cascade_recoverer", "collision_stress")
OVERHEAD = "fault_free_overhead"
ROW = struct.Struct("<5Q")  # table, key, slot, target version, byte count
TXN = struct.Struct("<3Q")  # timestamp, outcome, row count


def check(condition, message):
    if not condition:
        raise RuntimeError(message)


def save(path, data):
    path.write_text(json.dumps(data, indent=2) + "\n")


def events(logs, name):
    for host, log in enumerate(logs):
        for line in log.splitlines():
            if name + " " in line:
                fields = dict(re.findall(r"(\w+)=([^ ]+)", line.split(name + " ", 1)[1]))
                yield host, fields


def read_row(stream):
    table, key, slot, version, size = ROW.unpack(stream.read(ROW.size))
    value = stream.read(size)
    check(size and len(value) == size, "Incomplete row image")
    return (table, key), slot, version, value


def snapshot(path, slots, row_count):
    with path.open("rb") as stream:
        check(struct.unpack("<Q", stream.read(8))[0] == slots, "Unexpected directory capacity")
        words = struct.unpack(f"<{slots}Q", stream.read(slots * 8))
        check(all(word & 4095 == 0 for word in words), f"Active lock in {path}")
        versions = [word >> 12 for word in words]
        rows = {}
        for _ in range(row_count):
            key, slot, version, value = read_row(stream)
            check(key not in rows and version == versions[slot], f"Invalid snapshot row {key}")
            rows[key] = (slot, version, value)
        check(not stream.read(1), "Unexpected trailing snapshot data")
    return versions, rows


def audit(folder, logs, scenario, slots, row_count, fences, recovery):
    """Reconstruct all row images and slot increments without consulting the WAL."""
    before, expected = snapshot(folder / "initial.bin", slots, row_count)
    after, actual = snapshot(folder / "final.bin", slots, row_count)
    check(expected.keys() == actual.keys(), "Shared row set changed")
    check(all(a >= b for a, b in zip(after, before)), "Directory version regressed")
    check(
        any(e["name"] == "final" and e["locks"] == "0" for _, e in events(logs, "XTRA_SNAPSHOT")),
        "Missing final directory check",
    )

    completed = {
        i: int(e["commits"])
        for name in ("XTRA_TEST_STOP", "XTRA_FAULT")
        for i, e in events(logs, name)
    }
    recovered_ns = max(
        fences[r["failed_host"]] + round(r["total_takeover_ms"] * 1e6) for r in recovery
    )
    # One version increment per transaction and slot, even for many colliding rows.
    # Unordered worker streams can be replayed by version within each slot.
    seen = set()
    pending = []
    released = {}
    acknowledged = []
    progress = {}
    writes = newer = 0
    for host in range(HOSTS):
        commits = post = 0
        with (folder / f"trace-{host}.bin").open("rb") as stream:
            while header := stream.read(TXN.size):
                stamp, kind, count = TXN.unpack(header)
                rows = [read_row(stream) for _ in range(count)]
                if kind:
                    check(host == 0 and not pending and rows, "Unexpected interrupted transaction")
                    check(kind == (2 if scenario == "txn_locked" else 1), "Wrong fault phase")
                    pending = rows
                    if scenario == "mid_unlock":
                        released = {key: version for key, _, version, _ in rows[:-1]}
                    if kind == 2:
                        continue
                else:
                    commits += 1
                    post += stamp > recovered_ns

                versions = {}
                for key, slot, version, value in rows:
                    base_slot, last, old = expected[key]
                    check(slot == base_slot and len(value) == len(old), f"Row schema changed {key}")
                    check(before[slot] < version <= after[slot], f"Uninstalled write at {slot}")
                    check(versions.setdefault(slot, version) == version, "Split slot version")
                    if version > last:
                        expected[key] = (slot, version, value)
                    if host and key in released and version > released[key] and stamp < fences[0]:
                        newer += 1
                    writes += 1
                for pair in versions.items():
                    check(pair not in seen, f"Duplicate slot commit {pair}")
                    seen.add(pair)
        check(commits == completed[host], f"Commit counter mismatch on host {host}")
        acknowledged.append(commits)
        if host not in fences:
            check(post > 0, f"Host {host} did not commit after recovery")
            progress[host] = post

    check(pending, "No interrupted transaction")
    missing = sum(after) - sum(before) - len(seen)
    diffs = [
        key
        for key, (slot, _, value) in expected.items()
        if slot != actual[key][0] or value != actual[key][2]
    ]
    check(not missing and not diffs, f"Version gaps {missing}, row mismatches {diffs[:10]}")
    if scenario == "mid_unlock":
        check(newer > 0, "No newer survivor write to the released row before fencing")

    groups = collections.Counter(row[1] for row in pending)
    victim = next(r for r in recovery if r["failed_host"] == 0)
    if scenario == "collision_stress":
        check(len(groups) == 1 and len(pending) > 1, "Expected a multi-row collision")
    else:
        check(len(groups) >= 2, "Expected distinct locked slots")
    if scenario == "mid_unlock":
        check(len(groups) == len(pending) >= 3, "Expected independent partial unlocks")
        for _, slot, _, _ in pending[:-1]:
            del groups[slot]
    if scenario == "cascade_recoverer":
        (partial,) = events(logs, "XTRA_PARTIAL_REDO")
        first, detail = partial
        slot = int(detail["slot"])
        check(
            first in fences and first != 0 and groups.pop(slot) == int(detail["rows"]),
            "First recovery did not publish exactly one group",
        )
        check(
            victim["generation"] == int(detail["generation"]) + 1,
            "Second recovery did not take over the previous token",
        )
    abort = scenario == "txn_locked"
    check(
        victim["slots_held"] == len(groups)
        and victim["slots_redone"] == (0 if abort else len(groups))
        and victim["slots_aborted"] == (len(groups) if abort else 0)
        and victim["rows_redone"] == (0 if abort else sum(groups.values())),
        "Recovery counts disagree with the interrupted transaction",
    )
    return dict(
        acknowledged=sum(acknowledged),
        commits_by_host=acknowledged,
        commits_after_recovery=progress,
        interrupted_rows=len(pending),
        installed_transactions=sum(acknowledged) + int(not abort),
        row_writes=writes,
        audited_rows=row_count,
        slot_increments=len(seen),
        newer_before_fence=newer,
        active_slots=0,
        missing_commits=missing,
        row_diffs=len(diffs),
    )


def utility(name, *args):
    return [
        "bash",
        "-ec",
        'source "$1"; shift; "$@"',
        "bash",
        str(ROOT / "scripts/utilities.sh"),
        name,
        *map(str, args),
    ]


def ssh(host, command):
    return utility("ssh_command", command, host)


def deploy(options, remote):
    # Match the project's VM layout, using a fresh directory for this evaluation.
    with (options.output / "deployment.log").open("wb") as log:
        for host in range(HOSTS):
            subprocess.run(
                ssh(host, f"mkdir -p {remote}"), check=True, stdout=log, stderr=subprocess.STDOUT
            )
        binaries = ["cxl_fence"]
        for workload in options.workloads:
            binaries.extend([f"bench_{workload}", f"bench_{workload}_recovery_test"])
        for name in binaries:
            subprocess.run(
                utility("sync_files", options.build / name, remote, HOSTS),
                check=True,
                stdout=log,
                stderr=subprocess.STDOUT,
            )


def server_list(vm):
    if vm:
        return ";".join(f"192.168.100.{i + 2}:1234" for i in range(HOSTS))
    with contextlib.ExitStack() as stack:
        addresses = []
        for _ in range(HOSTS):
            sock = stack.enter_context(socket.socket())
            sock.bind(("127.0.0.1", 0))
            addresses.append("127.0.0.1:" + str(sock.getsockname()[1]))
        return ";".join(addresses)


def run(options, workload, scenario, folder, enabled=True):
    folder.mkdir(parents=True)
    vm = options.mode == "vm"
    fault = scenario in FAULTS
    name = "bench_" + workload + ("_recovery_test" if fault else "")
    slots = 1 if scenario == "collision_stress" else options.slots
    keys = options.keys if fault else options.overhead_keys
    cpus = sorted(os.sched_getaffinity(0))
    servers = server_list(vm)
    binary = options.remote if vm else options.build
    run_id = uuid.uuid4().hex
    output = Path("/root/xtra_log") / run_id if vm else folder
    env = {"CXL_BACKEND": "ivshmem" if vm else "shm"}
    if not vm:
        env["CXL_SHM_NAME"] = "/xtra-" + run_id
        env["CXL_MEM_SIZE"] = str(options.mem_size or 2 ** 31)
    elif options.mem_size:
        env["CXL_MEM_SIZE"] = str(options.mem_size)
    if fault:
        env.update(XTRA_AUDIT_DIR=str(output), XTRA_FAULT=scenario)
    prefix = ["env", *(f"{key}={value}" for key, value in env.items())]
    if vm:
        with (folder / "init.log").open("wb") as log:
            subprocess.run(
                utility("init_cxl_for_vms", HOSTS), check=True, stdout=log, stderr=subprocess.STDOUT
            )

    commands = []
    for host in range(HOSTS):
        core = 0 if vm else cpus[host % len(cpus)]
        cmd = [
            *prefix,
            str(binary / name),
            "--logtostderr=1",
            "--protocol=XTRA",
            "--lotus_checkpoint=1",
            "--use_cxl_transport=true",
            "--cxl_trans_entry_num=128",
            "--threads=1",
            f"--partition_num={HOSTS}",
            f"--host_recovery={str(enabled).lower()}",
            f"--time_to_run={options.seconds}",
            f"--time_to_warmup={options.warmup}",
            f"--id={host}",
            f"--servers={servers}",
            f"--cpu_core_id={core}",
            f"--hw_cc_budget={8 * slots}",
        ]
        if workload == "tpcc":
            cmd.extend(
                ["--query=mixed", "--neworder_dist=9", "--payment_dist=90", "--pre_migrate=NonPart"]
            )
        else:
            cmd.extend(["--global_key_space=true", f"--keys={keys}"])
        if workload == "ycsb":
            cmd.extend(["--query=rmw", "--keys_per_txn=4", "--read_write_ratio=0"])
        if vm:
            # The remote shell waits for the benchmark and reports its exit status.
            cmd = ssh(
                host,
                f"mkdir -p {output} && cd {output} || exit 1; "
                f"{shlex.join(cmd)}; rc=$?; echo XTRA_REMOTE_EXIT=$rc; exit $rc",
            )
        elif len(cpus) >= 4 * HOSTS:
            # Keep management and I/O threads off the eight worker cores.
            cmd = ["taskset", "-c", ",".join(map(str, cpus[HOSTS : 4 * HOSTS])), *cmd]
        commands.append(cmd)
    save(folder / "commands.json", commands)

    paths = [folder / f"host-{i}.log" for i in range(HOSTS)]
    processes = {}
    fences = {}
    exits = {}
    try:
        for host, cmd in enumerate(commands):
            with paths[host].open("wb") as log:
                processes[host] = subprocess.Popen(
                    cmd, cwd=folder, stdout=log, stderr=subprocess.STDOUT
                )
        while processes:
            for host, process in list(processes.items()):
                rc = process.poll()
                if rc is None:
                    continue
                del processes[host]
                exits[host] = rc
                if not rc:
                    continue

                # Only a confirmed exit at the requested test point authorizes fencing.
                log = paths[host].read_text()
                point = scenario if scenario in ("txn_locked", "mid_unlock") else "wal_published"
                if host != 0:
                    check(
                        scenario == "cascade_recoverer" and set(fences) == {0},
                        f"Unexpected second failure on host {host}",
                    )
                    point = "recovery_unlocked"
                confirmed = (
                    rc == 137 and "XTRA_REMOTE_EXIT=137" in log if vm else rc == -signal.SIGKILL
                )
                check(
                    fault and confirmed and f"XTRA_FAULT host={host} point={point} " in log,
                    f"Unexpected exit {rc} on host {host}, see {paths[host]}",
                )
                if scenario == "mid_unlock":
                    # Allow other hosts to commit on the released row before replay.
                    time.sleep(0.5)
                fence = [*prefix, str(binary / "cxl_fence"), str(host), str(HOSTS), "1"]
                if vm:
                    fence = ssh(host, shlex.join(fence))
                path = folder / f"fence-{host}.log"
                with path.open("wb") as log_file:
                    subprocess.run(
                        fence, check=True, cwd=folder, stdout=log_file, stderr=subprocess.STDOUT
                    )
                match = re.search(rf"XTRA_FENCED failed_host={host} at_ns=(\d+)", path.read_text())
                check(match, f"Missing fence receipt for host {host}")
                fences[host] = int(match[1])
            if processes:
                time.sleep(0.002)
    finally:
        for process in processes.values():
            if process.poll() is None:
                process.terminate()
        for process in processes.values():
            process.wait()
        if not vm:
            (Path("/dev/shm") / env["CXL_SHM_NAME"][1:]).unlink(missing_ok=True)
        save(folder / "exits.json", exits)

    logs = [path.read_text() for path in paths]
    tps = [[int(n) for n in re.findall(r"\] commit: (\d+) ", log)] for log in logs]
    survivors = [i for i in range(HOSTS) if i not in fences]
    for i in survivors:
        check(
            len(tps[i]) == options.seconds and tps[i][0] and tps[i][-1],
            f"Missing throughput window for host {i}",
        )
    result = dict(
        scenario=scenario,
        workload=workload,
        host_recovery=enabled,
        slots=slots,
        keys_per_partition=TPCC_ROWS_PER_WAREHOUSE if workload == "tpcc" else keys,
        tps=tps,
        survivors=survivors,
        fenced_at_ns=fences,
    )
    if workload == "tpcc":
        for i in survivors:
            check(
                logs[i].count("TPC-C consistency check passed!") == 2,
                f"Missing TPC-C consistency check on host {i}",
            )
    if fault:
        check(
            0 in fences and len(fences) == (2 if scenario == "cascade_recoverer" else 1),
            "Wrong number of confirmed failures",
        )
        recovery = []
        for i, event in events(logs, "XTRA_HOST_RECOVERY"):
            metrics = {k: float(v) if k.endswith("_ms") else int(v) for k, v in event.items()}
            check(i == metrics["recoverer"] and i in survivors, "Invalid recovery owner")
            recovery.append(metrics)
        check(
            sorted(r["failed_host"] for r in recovery) == sorted(fences),
            "Expected exactly one completion per failed host",
        )
        result["recovery"] = sorted(recovery, key=lambda r: r["generation"])
        result["faults"] = [e for _, e in events(logs, "XTRA_FAULT")]
        result["partial"] = [e for _, e in events(logs, "XTRA_PARTIAL_REDO")]
        if vm:
            files = [(i, f"trace-{i}.bin") for i in range(HOSTS)]
            files += [(i, e["name"] + ".bin") for i, e in events(logs, "XTRA_SNAPSHOT")]
            for i, filename in files:
                with (folder / filename).open("wb") as f:
                    subprocess.run(ssh(i, f"cat {output / filename}"), check=True, stdout=f)
            for i in range(HOSTS):
                subprocess.run(ssh(i, f"rm -f {output}/*.bin && rmdir {output}"), check=True)
        rows = HOSTS * result["keys_per_partition"] * (2 if workload == "smallbank" else 1)
        if workload == "tpcc" and scenario != "txn_locked":
            check(
                "XTRA_TEST_WAL shared=4 private_inserts=4" in logs[0],
                "Missing mixed TPC-C WAL frame",
            )
        result["audit"] = audit(folder, logs, scenario, slots, rows, fences, recovery)
        if workload == "tpcc":
            check(result["audit"]["interrupted_rows"] == 4, "Incomplete TPC-C write set")
    else:
        result["mean_tps"] = sum(statistics.mean(series[options.warmup :]) for series in tps)
    save(folder / "result.json", result)
    return result


def measure_overhead(options, workload, folder):
    # Reverse the order of each pair to balance drift over the experiment.
    samples = {"false": [], "true": []}
    for pair in range(options.repeats):
        for enabled in (False, True) if pair % 2 == 0 else (True, False):
            flag = str(enabled).lower()
            directory = folder / f"pair-{pair + 1}-{flag}"
            sample = run(options, workload, OVERHEAD, directory, enabled)
            samples[flag].append(sample["mean_tps"])
            print(f"{workload} {directory.name} {sample['mean_tps']:.2f} TPS", flush=True)
    means = {flag: statistics.mean(values) for flag, values in samples.items()}
    overhead = 100 * (1 - means["true"] / means["false"])
    result = dict(
        scenario=OVERHEAD,
        workload=workload,
        samples=samples,
        mean_tps=means,
        overhead_pct=overhead,
        passed=overhead < 1,
    )
    save(folder / "result.json", result)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", required=True, choices=("multiproc", "vm"))
    parser.add_argument("--output", type=Path, required=True, help="New directory for raw results")
    parser.add_argument("--build", type=Path, default=ROOT / "build/hcc")
    parser.add_argument(
        "--workloads", "--workload", nargs="+", choices=WORKLOADS, default=WORKLOADS
    )
    parser.add_argument("--cases", nargs="+", choices=(*FAULTS, OVERHEAD))
    parser.add_argument("--keys", type=int, default=256, help="Keys per partition in fault runs")
    parser.add_argument("--overhead-keys", type=int, default=2048)
    parser.add_argument("--slots", type=int, default=262144)
    parser.add_argument("--seconds", type=int, default=5)
    parser.add_argument("--warmup", type=int, default=1)
    parser.add_argument("--repeats", type=int, default=4, help="Pairs of production runs")
    parser.add_argument("--mem-size", type=int, help="Shared pool size in bytes")
    options = parser.parse_args()
    check(options.seconds >= 4 and 0 <= options.warmup < options.seconds, "Invalid run duration")
    check(
        min(options.keys, options.overhead_keys, options.slots) >= 2 and options.repeats > 0,
        "Invalid dataset, directory size or repetition count",
    )
    options.output = options.output.resolve()
    options.build = options.build.resolve()
    options.output.mkdir(parents=True, exist_ok=False)
    options.remote = Path("/root/xtra") / ("recovery-" + uuid.uuid4().hex)
    save(
        options.output / "options.json",
        {k: str(v) if isinstance(v, Path) else v for k, v in vars(options).items()},
    )
    if options.mode == "vm":
        deploy(options, options.remote)

    results = []
    for scenario in options.cases or (*FAULTS, OVERHEAD):
        for workload in options.workloads:
            # Enabling TPC-C recovery also changes table placement. Include
            # that comparison only when explicitly requested.
            if workload == "tpcc" and scenario == OVERHEAD and not options.cases:
                continue
            directory = options.output / workload / scenario
            print(f"Running {workload} {scenario}", flush=True)
            if scenario == OVERHEAD:
                result = measure_overhead(options, workload, directory)
                print(f"Throughput overhead {result['overhead_pct']:.3f}%", flush=True)
            else:
                result = run(options, workload, scenario, directory)
                print(json.dumps(result["audit"]), flush=True)
            results.append(result)
            save(options.output / "summary.json", results)
    return 0 if all(result.get("passed", True) for result in results) else 1


if __name__ == "__main__":
    sys.exit(main())
