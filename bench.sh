#!/usr/bin/env bash
# Real multi-process benchmarks over TCP on localhost. Each replica is its own JVM; kills are SIGKILL.
set -euo pipefail
cd "$(dirname "$0")"
./build.sh
B="java -cp out raft.bench.Bench"
L="-Dbench.serverOpts=-Draft.leaseReads=true"
$B fsync
$B throughput 3 1000000 100 8 64 1000000 0      # 1M writes, 3 replicas
$B throughput 5 1000000 100 8 64 1000000 0      # 1M writes, 5 replicas
$B throughput 3 1000000 100 8 64 1000000 90     # 90% reads (ReadIndex)
java $L -cp out raft.bench.Bench throughput 3 1000000 100 8 64 1000000 90   # 90% reads (lease)
$B throughput 3 1000000 100 8 64 1000000 100    # 100% reads (ReadIndex)
java $L -cp out raft.bench.Bench throughput 3 1000000 100 8 64 1000000 100  # 100% reads (lease)
$B throughput 3 200000 100 1 8 200000 0         # low-load write latency
$B transfer 10 16                               # planned leader transfers under load
$B failover 5 16                                # leader SIGKILLs under load
$B recovery 1000000 1000000000000               # replay a 1M-entry WAL (snapshots off)
$B recovery 1000000 200000                      # snapshot + WAL tail
