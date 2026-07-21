# Motor Reference Results

Motor requires its native multi-machine RDMA environment and cannot run in the
VM-based CXL setup used by this artifact. This directory provides the Motor
results measured on our RDMA cluster and reported in Figures 8 and 9 of the
XTRA paper.

## Motor Testbed

The Motor measurements used its native RDMA deployment:

- four physical servers: one compute node and three memory nodes;
- Mellanox ConnectX-5 RDMA NICs connected through a 100 Gbps InfiniBand
  switch;
- 24 transaction threads on the compute node, using serializable isolation.

See the [Motor artifact](https://github.com/minghust/motor) for its build and
deployment workflow.

To match the other evaluated systems, we modified Motor to retry aborted
transactions. Under this policy, the Figure 9(b) runs at Zipfian theta 0.9 and
0.99 did not complete due to livelock, as discussed in the XTRA paper.

Figure 9(c) uses a single Motor reference across the sweep because Motor's
single-compute-node deployment does not distinguish local and cross-warehouse
compute-node accesses.

## Data Format

`throughput_txn_per_sec` is expressed in transactions per second, while latency
columns are in microseconds. The paper tables report throughput in thousands of
transactions per second, so those values are multiplied by 1,000 here.
