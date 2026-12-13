# raft-kv

A linearizable, crash-safe, replicated key-value store on **Raft**, written from scratch in **Java 21 with zero dependencies**: no Netty, no gRPC, no JUnit, no Raft library.

Every replica is its own process. Replicas talk over TCP and write a checksummed, segmented write-ahead log with group-commit `fsync`.

Beyond the core Raft paper, it implements several optimisations from the Raft thesis, each measured on and off:

- **Leader transfer** (`TimeoutNow`).
- **Lease reads.**
- **ReadIndex.**
- **PreVote and CheckQuorum.**
- **A leader that writes its own disk in parallel with replication.**

Correctness is checked by a Jepsen-style chaos test with a linearizability checker. The checker's nemesis injects partitions, crashes, packet loss and leader transfers.

Every number below was measured on real processes. The raw outputs are in [`results/`](results/).

![before/after](docs/before-after.png)

---

## Headline results (final code)

Hardware: **one 2-vCPU cloud VM** (Xeon @ 2.1 GHz, 7 GB RAM), OpenJDK 21.

All replicas *and* the load generator share those 2 cores and talk over localhost TCP. The disk is a write-cached virtual volume with `fsync` p50 = 86–147 µs, depending on when it was measured. That is much faster than a typical SSD's ~1 ms, and the [parallel-append experiment](#2-the-leader-should-not-wait-for-its-own-disk) shows what changes with a 1 ms disk. Values are 100 bytes, keys are random over a 1M keyspace, and every run had 0 errors and no leader change.

| Workload (3 replicas unless noted) | Throughput | p50 | p99 |
|---|---|---|---|
| 1M writes, 512 in flight (median of 3) | **95,636 ops/s** | 3.1 ms | 44 ms |
| 1M writes, **5 replicas** (2 runs) | 57,093 – 67,753 ops/s | 4.2–5.3 ms | 59–70 ms |
| 1M ops, 90% linearizable reads (ReadIndex / lease) | 178,046 / **209,746 ops/s** | 2.2 / 1.5 ms | 15 / 13 ms |
| 1M linearizable reads (ReadIndex / lease) | 375,153 / **458,558 ops/s** | 0.96 / 0.83 ms | 7.0 / 5.7 ms |
| Low load (8 in flight): writes | 13,322 ops/s | **460 µs** | 3.4 ms |
| Low load (8 in flight): reads, ReadIndex / lease | 46,772 / 107,418 ops/s | 118 / **38 µs** | 0.52 / 0.13 ms |

| Availability and durability | Result |
|---|---|
| **Planned leader transfer** under 16 writers, ×10 | write gap **median 11.4 ms** (max 33 ms) |
| **Leader `SIGKILL`** under 16 writers, ×5 | write gap median 340 ms (max 551 ms) |
| Acknowledged writes lost across those 15 leader changes | **0 of 1,108,228** (every key read back) |
| Crash recovery, 1M-entry WAL (168 MB) | **replayed in 405 ms**, caught up to the leader in 1.2 s |
| Crash recovery, snapshot + WAL tail | 595 ms, caught up in 0.93 s |
| Group commit under load | ~113 writes per `fsync` |

---

## Findings

### 1. Profiling beat guessing: +40% throughput on identical hardware

I profiled the 1M-write benchmark with JDK Flight Recorder on every replica and fixed the top items one at a time:

| Hot spot (share of CPU samples) | Root cause | Fix |
|---|---|---|
| `AbstractQueuedSynchronizer.signalNext`, ~20% on the leader | Every `LinkedBlockingQueue.add` takes a lock and signals, once per client response and per peer message | `Mailbox`: a lock-free MPSC queue that only unparks a consumer that announced it is sleeping |
| `ReentrantLock` acquire/release, ~24% (after the first fix) | Traced to `BufferedInputStream`/`BufferedOutputStream`, which since JDK 19 lock on **every** `read()`/`write()`, and the codecs make ~10 small reads per message (`ByteArrayOutputStream` is `synchronized` too) | Unsynchronized buffered streams (`UnsyncStreams`) |
| Snapshot `HashMap` copy + serialization, 17–21% on every node | Copying the whole map, then three stream layers with buffer growth | Flat capture + a single growable buffer, then O(1) capture (see 6) |
| Leader `fsync` in series with replication | AppendEntries were only sent after the leader's own `fsync` | Parallel leader append (see 2) |

**Measured with v1 and the final build interleaved (v1, final, v1, final, …) so VM drift can't fake a win:**

| Metric | v1 | Final | Change |
|---|---|---|---|
| 1M writes, median of 3 | 63,452 ops/s | 89,156 ops/s | **+40.5%** |
| p50 / p99 under load | 4.75 / 63.5 ms | 3.27 / 48.0 ms | **−31% / −24%** |
| Low-load p50 | 578 µs | 403 µs | **−30%** |
| 90% reads | 144,514 ops/s | 170,104 ops/s | +18% |

### 2. The leader should not wait for its own disk

Raft thesis §10.2.1 allows the leader to send AppendEntries *before* its own `fsync`, as long as it counts itself toward the commit quorum only after the `fsync`. Measured with `-Draft.parallelAppend=false/true`, 2 runs each:

| Disk | Load | Off → on |
|---|---|---|
| Real (~0.15 ms fsync) | 8 in flight | p50 572 → 428 µs (**−25%**), +24% throughput |
| **Emulated 1 ms fsync** (`-Draft.fsyncDelayUs=1000`, a typical SATA SSD) | 8 in flight | p50 3.95 → 2.67 ms (**−32%**), **+52% throughput** |
| Emulated 1 ms fsync | 512 in flight | +10% throughput, p50 −13% |

The gain matters most on slow disks at low load. There, commit latency drops from two `fsync`s in series (leader, then follower) to roughly one. At high load, group commit already hides most of the `fsync` cost: 156 writes per `fsync` with the 1 ms disk.

### 3. Lease reads mostly buy latency, not throughput

| Reads, 3 replicas | ReadIndex | Lease | Change |
|---|---|---|---|
| Low load, p50 | 118 µs | 38 µs | **−68%** |
| Low load, throughput | 46.8k/s | 107.4k/s | **+130%** |
| 1M reads, 512 in flight | 375k/s | 459k/s | +22% |

ReadIndex already batches every read that arrives during a heartbeat round into **one** quorum round trip, so under load its cost is amortized. A lease removes that round trip entirely, which is why it pays off most when requests are sparse.

The price is a clock assumption: the lease is 0.9 × the minimum election timeout, so it assumes bounded clock-rate drift. Two details keep it safe:

- **Freshly (re)started nodes refuse to vote for one election timeout.** Without this, a follower could ack a heartbeat, crash, reboot and vote within the old leader's lease.
- **The leader revokes its lease the moment it sends `TimeoutNow`**, because a transfer election bypasses the followers' stickiness check.

### 4. Planned leader transfer: ~30× shorter than crash failover

![failover vs transfer](docs/failover-vs-transfer.png)

`transferLeadership(target)` follows thesis §3.10:

1. Stop accepting writes.
2. Let the target catch up to the last log index.
3. Send `TimeoutNow`.
4. The target campaigns immediately, skipping PreVote, and voters accept despite stickiness.

Over 10 transfers under 16 writers, the median write gap was **11.4 ms**, against 340 ms for `SIGKILL` plus an election. No acknowledged write was lost in either case. This is what makes rolling restarts and deploys nearly invisible to clients.

### 5. Throughput saturates at ~95k/s; group commit tunes itself

![latency vs throughput](docs/latency-throughput.png)

Sweeping in-flight requests from 8 to 1,024 shows the knee at 512 in flight (94.8k writes/s). Beyond it, throughput is flat and latency doubles (Little's law). There is no batch-size knob: writes per `fsync` grow on their own from 2.3 at 8 in flight to 240 at 1,024, because each loop iteration commits whatever has queued since the last one.

### 6. Hunting the tail: what really stalls the Raft loop

Under the 1M-write load, p99.9 was ~110–200 ms. I instrumented the event loop to record each node's worst iteration, broken down by phase.

**Two real design problems, both fixed:**

| Phase | Worst seen | Cause | Fix | After |
|---|---|---|---|---|
| Snapshot capture | 224 ms | Copied all ~600k keys on the loop | **O(1) capture:** freeze the base map and send writes to a small delta map (deletes as tombstones), then merge the delta after the snapshot is durable | 4–56 ms (now includes the segment-roll `fsync`) |
| Snapshot install | 113 ms | Rewrote the WAL tail on the loop | **Segmented WAL:** roll to a new segment at capture time, then delete old segments once the snapshot is durable | 40–100 ms (file rename/unlink + directory `fsync`) |

**What did *not* help (rejected hypotheses, kept because they're instructive):**

- **"The tail is GC pauses → use ZGC."** Rejected. Generational ZGC made things *worse* on 2 cores: its concurrent GC threads compete with the Raft loops. It caused a spurious election even at the default 300–600 ms timeout. G1 with `MaxGCPauseMillis=20` was inconclusive.
- **"HashMap resizes cause the spikes → shard the map 64 ways."** Rejected. It cut throughput by 23% (85–88k → 61–69k) and doubled p99.9. The default stays at 1 shard (`-Draft.mapShards`).
- **"The snapshot write burst blocks WAL fsyncs → sync the snapshot in 4 MB chunks."** No measurable effect (`-Draft.snapshotChunkSync`).

**The actual dominant cause.** I measured CPU time against wall time for each worst iteration. Iterations taking 100–400 ms of wall time used only **0.1–132 ms of CPU**. The loop thread simply isn't running. Three replicas, three snapshotters, GC threads and the load generator share 2 vCPUs, and all three replicas reach the snapshot threshold at the same log index. On separate machines this mostly disappears. In production you would also stagger snapshot thresholds per replica.

### 7. Election timeout: faster failover until it isn't

| Election timeout (heartbeat) | Crash failover, median of 3 | Leader stable through 1M writes? |
|---|---|---|
| 50–100 ms (10 ms) | 79 ms | **No.** A spurious election in 5 of 5 runs (G1 and ZGC) |
| 100–200 ms (17 ms) | 307 ms | Yes |
| 150–300 ms (25 ms) | 212 ms | Yes |
| 300–600 ms (50 ms), the default | 340–851 ms | Yes |
| 1000–2000 ms (167 ms) | 1,760 ms | Yes |

Failover time tracks the timeout, but there is a floor. Below ~100 ms, a heavily loaded replica on an oversubscribed host misses heartbeats (finding 6) and deposes a healthy leader. On this hardware, 100–300 ms is the sweet spot. Each failover number is from only 3 kills, so treat the ordering between the middle rows as noisy.

### 8. PreVote is what prevents disruption, not CheckQuorum

![prevote ablation](docs/prevote-flap.png)

The setup has 5 replicas and 4 writers. One follower is cut off for 1 s and reconnected for 1 s, 10 times. Two seeds gave the same picture:

| PreVote | CheckQuorum | Leaders | Term growth | Write outage in 20 s | Writes |
|---|---|---|---|---|---|
| off | off | 11 | +62 | 3.3 s | 28,324 |
| off | **on** | 11 | +66 | 4.3 s | 26,524 |
| **on** | off | **1** | **0** | **0** | 34,507 |
| on | on | 1 | 0 | 0 | 34,480 |

CheckQuorum alone does **not** stop the disruption. While isolated, the follower keeps bumping its term. After it reconnects, the other voters do reject its RequestVote thanks to stickiness. But its *AppendEntries responses* carry the higher term, and that alone makes the leader step down. PreVote fixes the root cause, because an isolated node never raises its term in the first place.

---

## Correctness

| Check | Result |
|---|---|
| Scenario tests (`RaftTests`): election, failover, partitions, WAL recovery, torn writes, snapshots, exactly-once, stale reads, PreVote, log conflicts, **leader transfer, lease reads** | **13 / 13 pass** (3 consecutive runs) |
| Chaos + linearizability, ReadIndex. Nemesis: partitions, crashes, **leader transfers**, 3% loss, 0–15 ms delay. 6 seeds × 60 s, 5 replicas | **6 / 6 linearizable + converged**: 85,438 ops, 61 crashes, 162 partitions, 72 leader transfers |
| Same, **lease reads**, 4 seeds × 60 s | **4 / 4 linearizable + converged**: 73,283 ops, of which 10,797 reads were served from the lease |
| Same, CheckQuorum off (a deposed leader lingers), 3 seeds × 40 s | **3 / 3 linearizable + converged** (29,096 ops) |
| **Checker validation:** CheckQuorum off plus a planted stale-read bug, 9 seeds × 40 s | **violation detected in 2 of 9 runs**, with 0 false alarms in the 13 correct-code runs above |

The checker is a Wing–Gong/Lowe depth-first search with memoization over every key's history. Clients retry with the same `(clientId, seq)` until they get a definite answer, so every operation has a known outcome. The last row shows the test can fail. The planted bug only bites in a narrow timing window, which is why many seeds are run.

---

## Features

**Raft core** (`RaftNode.java`)

- **Elections:**
  - Leader election with randomized timeouts.
  - **PreVote.**
  - **CheckQuorum** and leader stickiness.
- **Replication:**
  - **Pipelined replication:** up to 8 AppendEntries in flight per follower, batched up to 2,048 entries or 1 MB.
  - **Fast log backtracking** via `conflictIndex`/`conflictTerm`.
  - **Parallel leader append** (thesis §10.2.1).
  - Commits only current-term entries (§5.4.2). A no-op is appended on election.
- **Reads:**
  - **ReadIndex**, batched per heartbeat round.
  - **Lease reads** (thesis §6.4.1), with boot-time vote suppression and revocation on transfer.
- **Leadership transfer** with `TimeoutNow` (thesis §3.10).
- **Exactly-once writes** via client sessions `(clientId, seq)` plus a cached result.
- **Snapshots with O(1) capture:** a frozen base map plus a delta map. Serialization and `fsync` run in the background. Followers far behind get **InstallSnapshot**.
- **Safety tripwire:** any attempt to overwrite a committed index throws, and every test fails on it.

**Storage** (`Wal.java`)

- A **segmented** WAL with records framed as `type | len | payload | CRC32`.
- Group commit: one `fsync` per loop iteration.
- Torn or corrupt tails are detected and truncated on restart.
- Snapshot install is an atomic rename plus a directory `fsync`, and then old segments are deleted.

**Networking and concurrency**

- A single-threaded Raft event loop, so Raft state needs no locks.
- `Mailbox`: lock-free queues with no signalling while the consumer is busy.
- Unsynchronized buffered streams.
- Per-peer TCP connections, each with a bounded queue and its own writer thread.
- A pipelined client protocol with leader hints and an admin `TRANSFER` op.

```
            clients (pipelined TCP, reqId-matched)
                 │
     ┌───────────▼───────────┐        AppendEntries / votes / snapshots / TimeoutNow
     │       KvServer        │◄──────────────────────────────────────────────► peers
     │  ┌─────────────────┐  │        (TcpTransport: per-peer Mailbox + writer thread)
     │  │    RaftNode     │  │  loop: drain Mailbox ─► handle ─► replicate (sent BEFORE local fsync)
     │  │ single-threaded │  │        ─► WAL append + ONE fsync ─► commit (majority, current term)
     │  │   event loop    │  │        ─► apply ─► answer clients / ReadIndex / lease reads
     │  └──┬─────┬─────┬──┘  │        ─► maybe snapshot: O(1) freeze + segment roll, rest in background
     │   RaftLog Wal  KvStateMachine (base map + delta while a snapshot is being written)
     └───────────────────────┘
```

---

## Run it

Only a JDK 21 is required.

```bash
./build.sh                                   # javac, no dependencies
java -cp out raft.RaftTests                  # 13 scenario tests
java -Xss8m -cp out raft.ChaosTest 60 42     # 60 s chaos run, seed 42
java -Xss8m -Dchaos.leaseReads=true -cp out raft.ChaosTest 60 42
java -cp out raft.FlapExperiment 10 1        # PreVote/CheckQuorum ablation
./test.sh                                    # tests + chaos seeds
./bench.sh                                   # TCP benchmarks

# server flags: -Draft.leaseReads -Draft.parallelAppend -Draft.preVote -Draft.checkQuorum
#               -Draft.electionMinMs/MaxMs -Draft.heartbeatMs -Draft.snapshotThreshold -Draft.fsyncDelayUs
java -cp out raft.bench.Bench transfer 10 16  # planned leader transfers under load
```

Charts are generated by `python3 docs/make_charts.py` from the numbers in `results/v2/`.

## Honest limitations

- **The benchmarks run on one oversubscribed 2-vCPU VM over localhost** with a fast virtual disk. Real networks add round-trip time, real SSDs add `fsync` latency (see finding 2), and separate machines remove the CPU contention behind finding 6.
- **No membership changes.** The cluster size is fixed. Joint consensus would be the next step.
- **The state machine lives in memory.** A production store would use RocksDB or an LSM, with checkpoint-based snapshots.
- **Lease reads assume bounded clock-rate drift.** This is opt-in; ReadIndex is the default.
- **A single Raft group.** Scaling out would mean Multi-Raft sharding.
- **No TLS or authentication.**
