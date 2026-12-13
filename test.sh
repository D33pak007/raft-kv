#!/usr/bin/env bash
# Scenario tests, then Jepsen-style chaos runs with the linearizability checker.
set -euo pipefail
cd "$(dirname "$0")"
./build.sh
java -cp out raft.RaftTests
for seed in 1 7 2024 99 123 42; do java -Xss8m -cp out raft.ChaosTest 60 $seed; done
for seed in 1 7 2024 99; do java -Xss8m -Dchaos.leaseReads=true -cp out raft.ChaosTest 60 $seed; done
java -cp out raft.FlapExperiment 10 1
