# XTRA host failure recovery (§4.5)

XTRA can recover transactions left in flight by a failed host while the other
hosts continue processing transactions. The shared CXL pool and at least one
host must survive. Recovery covers fail-stop failures after group startup.
It assumes the failed host can no longer write to the pool.

## Build and configuration

Use the hardware cache-coherent (HCC) build with YCSB read-modify-write
(`--query=rmw`), SmallBank or TPC-C. All three keep the shared indexes fixed
during execution. The NHCC build and the Pasha baselines do not support
host recovery. NHCC builds the fence and fault-test targets for compile
checks only. It rejects recovery at runtime.

After [setting up the host dependencies](../README.md#testbed-setup), run
these commands from the repository root.

```bash
cmake -S . -B build/hcc -DCMAKE_BUILD_TYPE=Release -DENABLE_LAMPORT_FAST=0
cmake --build build/hcc -j8 --target bench_ycsb bench_smallbank bench_tpcc cxl_fence \
  bench_ycsb_recovery_test bench_smallbank_recovery_test bench_tpcc_recovery_test wal_frame_test
build/hcc/wal_frame_test
```

Recovery defaults to `--host_recovery=false`. To enable it manually, pass
`--protocol=XTRA --host_recovery=true --lotus_checkpoint=1` on every host.
Leave `--log_path` empty to use the per-worker CXL write-ahead log (WAL).
File-based group commit is incompatible with recovery. Use the same host
list, worker count, workload configuration and shared pool on every host.

By default, `--xtra_read_wait=true` lets an optimistic XTRA read wait up to
64 µs for a conflicting writer during execution. A read that still encounters
the lock restarts the transaction. Set `--xtra_read_wait=false` to restart
immediately. Commit validation does not wait.

Per-transaction phase timers default to off. Set `--detailed_timing=true`
to collect the phase breakdown. Throughput counters and overall transaction
latency remain available in both modes.

## TPC-C recovery scope

Use `--pre_migrate=NonPart` or the default `None`. With recovery off, XTRA
shares `customer` and `stock`. With recovery on, it also places `warehouse`
and `district` in fixed CXL indexes. Each host verifies the placement of
every table before starting its workers. The `All` mode would introduce
shared indexes that can split or merge during execution and is unsupported
for TPC-C recovery.

The WAL contains **all** redo records, including private inserts and deletes.
After validating a whole frame, a survivor replays the four mutable shared
tables and releases the failed host's directory locks. Other hosts can
continue processing TPC-C transactions, including remote accesses to
customers and stock in the failed host's warehouses.

The failed host's `new_order`, `order`, `order_line` and `history` rows are
volatile private DRAM state. Survivors cannot rebuild those tables from a
single per-worker WAL slot. Restoring those partitions would require host
persistence and a rejoin procedure. The `order_customer` and
`customer_name_idx` indexes and read-only `item` table also stay local.
At shutdown each survivor checks its home warehouse and district totals
and compares the shared next order IDs with its own order tables. These
checks cover surviving home partitions only.

## External fencing

**Confirm that the failed process or VM has stopped before running
`cxl_fence`.** Use `waitpid` for a local child or confirm termination through
the VM manager. A timeout or lost connection alone is insufficient. The tool
announces the failure to the survivors. It cannot stop a writer, and announcing
a live host can corrupt the database.

Run `cxl_fence <failed_host_id> <hosts_num> <workers_per_host>` against the
same pool, with the same backend and size settings as the benchmark. For
example, after confirming the exit of host 0 in an eight-host group with one
worker each, run the following command from a machine with access to the pool.

```bash
build/hcc/cxl_fence 0 8 1
```

The command changes the host state from `Alive` to `Fenced`. The evaluation
driver handles this step automatically for its injected failures.

## How survivors recover transactions

1. Before execution, the worker invalidates any previous frame in its WAL slot.
   The first redo entry starts a frame. A read-only transaction creates none.
   While appending records the worker computes a running payload CRC32C and
   writes back completed cache lines after the first line. It finalizes the
   header and writes back the first and remaining partial lines, then issues
   a store fence. The trailer contains a copy of the header and the CRC32C
   of the finalized header followed by the payload. A second store fence
   completes the trailer writeback before the worker installs the updates.
2. One survivor acquires the recovery lock and scans the Coordination Directory
   (CoordDir) for slots owned by workers of the fenced host. It checks each
   relevant frame's bounds, header, trailer and checksum.
3. The survivor releases unpublished work without advancing the slot version.
   For a complete frame it looks up the shared rows and groups redo entries
   by slot. It skips slots that have already been released, preserving later
   writes by survivors. It writes back all rows in a group before advancing
   that slot's version once and releasing it.
4. The survivor marks the failed host `Recovered`. If the survivor also fails,
   externally fence it as well. Another host can then take over the lock and
   rescan the remaining slots. At shutdown, survivors retry until every
   observed fenced host has completed recovery.

## Run the evaluation

Both modes run eight hosts with one worker each. Use a fresh output directory
with room for binary traces and snapshots. Select a subset with
`--workloads ycsb smallbank`, `--workload=tpcc` or `--cases` followed by case
names. Five TPC-C fault runs need about 7 GiB for snapshots and traces.

### One machine with eight processes

```bash
python3 scripts/eval_host_recovery.py --mode multiproc --build build/hcc --output /tmp/xtra-recovery-local
python3 scripts/eval_host_recovery.py --mode multiproc --build build/hcc --workload=tpcc --output /tmp/xtra-recovery-tpcc
```

The driver sets `CXL_BACKEND=shm` and a unique `CXL_SHM_NAME` for
each run. The POSIX shared memory adapter stores the pool in `/dev/shm`.
The driver sets `CXL_MEM_SIZE` to 2 GiB by default, accepts a byte
count via `--mem-size`, and removes the shared object after each run.
For manual runs, give all processes the same fresh name such as
`/xtra-local-1` and the same size in bytes. Host 0 creates the object.
Remove only that object after all processes have exited.

### Eight VMs with ivshmem

Use a dedicated [eight-VM pod](../README.md#emulating-a-cxl-pod-with-vms)
with synchronized guest clocks for cross-host timing. **The driver
reinitializes the shared pool before every run.** It uses `scripts/utilities.sh`
to deploy the binaries, selects the default `ivshmem` backend and runs a
benchmark process in each guest. The remote shell confirms the exit of an
injected process before the driver announces the failure.

```bash
python3 scripts/eval_host_recovery.py --mode vm --build build/hcc --output /tmp/xtra-recovery-vm
```

### Evaluation matrix and results

| Case | What the driver checks |
| --- | --- |
| `txn_locked` | A failure before publication releases locks without advancing versions. |
| `wal_published` | A complete frame restores all affected rows and advances each held slot once. |
| `mid_unlock` | A newer survivor write to an already released row survives replay of the remaining slot. |
| `cascade_recoverer` | A second survivor finishes recovery after the first releases one slot and fails. |
| `collision_stress` | Multiple rows sharing a single directory slot recover together. |
| `fault_free_overhead` | Production throughput drops by less than 1% with recovery enabled. |

Only the recovery test binaries inject failures and record transaction
values. The TPC-C test uses a fixed transaction that updates one row in
each of the four shared tables and inserts a new order, order, order line
and history record locally. It verifies the presence of all eight records
in the published WAL. The production benchmark uses its regular workload.

The driver compares each host's trace with its commit count, replays
the values independently of the WAL and compares every final shared row
and slot version. A passing run has zero row differences, missing commits
and active slots. Each survivor must commit after recovery. In `mid_unlock`, the driver
delays fencing by 500 ms to allow a newer write. Recovery timing starts at
the fence announcement.

The overhead case uses the production binaries and alternates run order over
four pairs per workload. It runs by default for YCSB and SmallBank. Request
`--workload=tpcc --cases fault_free_overhead` explicitly to include the
combined cost of the placement change and recovery in mixed TPC-C. The
driver reports the percentage drop in mean throughput after warmup.
Inspect `summary.json` under `--output` for the
audits and overhead, and each run's directory for commands, logs, exit codes
and results. The driver exits with a failure status if an audit fails or
any requested overhead comparison reaches 1%.
