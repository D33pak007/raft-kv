package raft;

import java.io.IOException;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;

/**
 * A Raft replica.
 *
 * Concurrency model: all state is owned by a single event-loop thread. Network messages, client proposals and
 * reads are queued to the loop. Each loop iteration drains a batch of events, then performs ONE fsync of the WAL
 * (group commit) before any message that depends on durability is sent. This gives high throughput without locks.
 *
 * Implemented: leader election with randomized timeouts, PreVote and CheckQuorum (leader stickiness),
 * log replication with pipelining, batching and fast conflict backtracking, commit via majority matchIndex
 * (only for current-term entries), linearizable reads via ReadIndex, client sessions for exactly-once writes,
 * snapshots + log compaction + InstallSnapshot, crash recovery from a CRC-checked WAL.
 */
public final class RaftNode implements AutoCloseable {
    public enum Role { FOLLOWER, PRE_CANDIDATE, CANDIDATE, LEADER }

    public static final class NotLeaderException extends RuntimeException {
        public final int leaderHint;
        NotLeaderException(int hint) { super("not leader; hint=" + hint, null, false, false); this.leaderHint = hint; }
    }

    private static final class Peer {
        final int id;
        long nextIndex, matchIndex, lastAckNs, lastContactNs, ackedReadSeq, snapshotSentNs;
        int inflight;
        Peer(int id) { this.id = id; }
    }

    private static final class PendingRead {
        final String key; final CompletableFuture<String> f; long index, seq;
        PendingRead(String key, CompletableFuture<String> f) { this.key = key; this.f = f; }
    }

    private record Proposal(long term, CompletableFuture<String> f) {}
    private record Out(int to, Msg m) {}

    private final int id;
    private final int[] peers;
    private final int quorum;
    private final RaftConfig cfg;
    private final Transport transport;
    private final Wal wal;
    private final KvStateMachine sm = new KvStateMachine();
    private final RaftLog log = new RaftLog();
    private final Random rnd;

    // Persistent state (written to WAL before it is relied on).
    private volatile long currentTerm;
    private int votedFor = -1;
    // Volatile state.
    private volatile long commitIndex, lastApplied;
    private volatile Role role = Role.FOLLOWER;
    private volatile int leaderId = -1;
    private long electionDeadline, lastLeaderContact = Long.MIN_VALUE / 2, lastHeartbeat, leaderSince;
    private final Set<Integer> votes = new HashSet<>();
    private final Map<Integer, Peer> peerState = new LinkedHashMap<>();
    private long readSeq;
    private final long[] seqSentNs = new long[1024]; // send time of the heartbeat that carried each readSeq
    private long leaseUntil;          // leader may serve lease reads until this nanoTime
    private boolean leaseRevoked;     // set once TimeoutNow is sent: never lease-read again in this term
    private long bootNs;
    private int transferTarget = -1;
    private long transferDeadline;
    private boolean timeoutNowSent;
    private CompletableFuture<Void> transferFuture;
    public volatile long statLeaseReads, statTransfers;
    public volatile long statMaxSyncUs, statMaxApplyUs, statMaxSnapCaptureUs, statMaxInstallUs;
    public volatile long statMaxLoopCpuUs;
    private static final java.lang.management.ThreadMXBean THREADS = java.lang.management.ManagementFactory.getThreadMXBean();
    public volatile long statMaxLoopUs, statMaxLoopEvents, statMaxLoopHandleUs, statSlowLoops;
    private final ArrayDeque<PendingRead> unassignedReads = new ArrayDeque<>();
    private final ArrayDeque<PendingRead> pendingReads = new ArrayDeque<>();
    private final ArrayList<PendingRead> waitingForNoop = new ArrayList<>();
    private final HashMap<Long, Proposal> proposals = new HashMap<>();
    private boolean needReplicate;
    private byte[] snapshotBytes;

    private final Mailbox<Runnable> inbox = new Mailbox<>();
    private final ArrayList<Out> outbox = new ArrayList<>();
    private Thread loop;
    private volatile boolean running;

    // Stats.
    public volatile long statElections, statSnapshots, statSnapshotsInstalled, statRecoveredEntries, statRecoveryMs,
            statTornBytes;

    public RaftNode(int id, int[] allIds, RaftConfig cfg, Transport transport, Path dataDir) throws IOException {
        this.id = id;
        this.peers = Arrays.stream(allIds).filter(x -> x != id).toArray();
        this.quorum = allIds.length / 2 + 1;
        this.cfg = cfg;
        this.transport = transport;
        this.wal = new Wal(dataDir, cfg.fsync);
        this.rnd = new Random(id * 7919L + System.nanoTime());
        for (int p : peers) peerState.put(p, new Peer(p));
    }

    // ------------------------------------------------------------------ lifecycle

    public void start() throws IOException {
        long t0 = System.nanoTime();
        Wal.Recovered r = wal.recover(log);
        currentTerm = r.term();
        votedFor = r.votedFor();
        if (r.snapshot() != null) { sm.restore(r.snapshot()); snapshotBytes = r.snapshot(); }
        commitIndex = lastApplied = r.snapIndex();
        statRecoveredEntries = r.entries();
        statTornBytes = r.tornBytes();
        statRecoveryMs = (System.nanoTime() - t0) / 1_000_000;
        bootNs = System.nanoTime();
        resetElectionTimer();
        running = true;
        loop = new Thread(this::run, "raft-" + id);
        loop.setDaemon(true);
        loop.start();
    }

    /** Graceful stop: flush and close. */
    @Override public void close() {
        stopLoop();
        try { wal.close(); } catch (IOException ignored) {}
    }

    /** Simulated crash: stop without flushing anything that was not already fsynced. */
    public void crash() {
        stopLoop();
        try { wal.closeWithoutFlush(); } catch (IOException ignored) {}
    }

    private void stopLoop() {
        running = false;
        if (loop != null) {
            loop.interrupt();
            try { loop.join(5000); } catch (InterruptedException ignored) {}
        }
    }

    // ------------------------------------------------------------------ public API (thread-safe)

    public void receive(Msg m) { if (running) inbox.offer(() -> handle(m)); }

    public CompletableFuture<String> submit(Command c) {
        CompletableFuture<String> f = new CompletableFuture<>();
        if (!running) { f.completeExceptionally(new NotLeaderException(-1)); return f; }
        inbox.offer(() -> propose(c, f));
        return f;
    }

    /** Linearizable read (ReadIndex): served only after a quorum confirms this node is still leader. */
    public CompletableFuture<String> read(String key) {
        CompletableFuture<String> f = new CompletableFuture<>();
        if (!running) { f.completeExceptionally(new NotLeaderException(-1)); return f; }
        inbox.offer(() -> startRead(key, f));
        return f;
    }

    /**
     * Hands leadership to `target` (Raft thesis 3.10). Completes when this node has stepped down, or fails if the
     * target could not take over within an election timeout (this node then resumes normal operation).
     */
    public CompletableFuture<Void> transferLeadership(int target) {
        CompletableFuture<Void> f = new CompletableFuture<>();
        if (!running) { f.completeExceptionally(new NotLeaderException(-1)); return f; }
        inbox.offer(() -> startTransfer(target, f));
        return f;
    }

    /** Runs a function on the loop thread (for tests / introspection). */
    public <T> CompletableFuture<T> onLoop(java.util.function.Supplier<T> s) {
        CompletableFuture<T> f = new CompletableFuture<>();
        inbox.offer(() -> f.complete(s.get()));
        return f;
    }

    public int id() { return id; }
    public Role role() { return role; }
    public int leaderId() { return leaderId; }
    public long term() { return currentTerm; }
    public long commitIndex() { return commitIndex; }
    public long lastApplied() { return lastApplied; }
    public boolean isRunning() { return running; }
    public long walSyncs() { return wal.syncs(); }
    public Map<String, String> stateCopy() { return onLoop(() -> new HashMap<>(sm.view())).join(); }
    public long logSize() { return onLoop(() -> (long) log.size()).join(); }

    // ------------------------------------------------------------------ event loop

    private void run() {
        ArrayList<Runnable> batch = new ArrayList<>(1024);
        long pollMs = Math.max(1, cfg.heartbeatMs / 5);
        while (running) {
            try {
                inbox.drainTo(batch, 16384, TimeUnit.MILLISECONDS.toNanos(pollMs));
                long t0 = System.nanoTime();
                long c0 = THREADS.getCurrentThreadCpuTime();
                int n = batch.size();
                for (Runnable x : batch) x.run();
                batch.clear();
                long t1 = System.nanoTime();
                tick();
                flush();
                long t2 = System.nanoTime();
                long us = (t2 - t0) / 1000;
                if (us > statMaxLoopUs) {
                    statMaxLoopUs = us; statMaxLoopEvents = n; statMaxLoopHandleUs = (t1 - t0) / 1000;
                    statMaxLoopCpuUs = (THREADS.getCurrentThreadCpuTime() - c0) / 1000; // CPU actually used by the loop
                }
                if (us > 20_000) statSlowLoops++;
            } catch (SafetyViolation v) {
                System.err.println("[raft-" + id + "] SAFETY VIOLATION: " + v.getMessage());
                SafetyViolation.record(v);
                running = false;
            } catch (Throwable t) {
                if (!running) break;
                t.printStackTrace();
            }
        }
    }

    private void out(int to, Msg m) { outbox.add(new Out(to, m)); }

    private void flush() {
        if (role == Role.LEADER) {
            if (!unassignedReads.isEmpty()) startReadRound();
            if (needReplicate) { needReplicate = false; for (Peer p : peerState.values()) replicateIfRoom(p); }
            if (transferTarget != -1 && !timeoutNowSent && peerState.get(transferTarget).matchIndex == log.lastIndex()) {
                leaseRevoked = true; // the target's election bypasses stickiness, so our lease is void from now on
                timeoutNowSent = true;
                out(transferTarget, new Msg.TimeoutNow(currentTerm, id));
            }
            if (cfg.parallelLeaderAppend) sendLeaderReplicationEarly();
        }
        long a = System.nanoTime();
        wal.sync(); // group commit: one fsync for everything appended in this batch
        long b = System.nanoTime();
        if (role == Role.LEADER) advanceCommit();
        applyCommitted();
        long c = System.nanoTime();
        if (role == Role.LEADER) checkReads();
        for (Out o : outbox) transport.send(o.to, o.m);
        outbox.clear();
        maybeSnapshot();
        long d = System.nanoTime();
        statMaxSyncUs = Math.max(statMaxSyncUs, (b - a) / 1000);
        statMaxApplyUs = Math.max(statMaxApplyUs, (c - b) / 1000);
        statMaxSnapCaptureUs = Math.max(statMaxSnapCaptureUs, (d - c) / 1000);
    }

    /**
     * Raft thesis section 10.2.1: the leader may write to its own disk in parallel with replicating to followers.
     * AppendEntries / InstallSnapshot leave BEFORE the leader's fsync, so follower disk writes and the network
     * round trip overlap the leader's own fsync instead of queueing behind it. Safe because (a) the leader's term
     * and vote were made durable before it could become leader, and (b) the leader counts itself toward the
     * commit quorum only in advanceCommit(), which runs after its own fsync. Everything else (votes, responses)
     * still waits for the fsync.
     */
    private void sendLeaderReplicationEarly() {
        int w = 0;
        for (int r = 0; r < outbox.size(); r++) {
            Out o = outbox.get(r);
            if (o.m() instanceof Msg.AppendEntries || o.m() instanceof Msg.InstallSnapshot) transport.send(o.to(), o.m());
            else outbox.set(w++, o);
        }
        outbox.subList(w, outbox.size()).clear();
    }

    private void tick() {
        long now = System.nanoTime();
        if (role == Role.LEADER) {
            if (now - lastHeartbeat >= ms(cfg.heartbeatMs)) broadcastAppend();
            if (transferTarget != -1 && now > transferDeadline) { // target never took over: resume
                transferTarget = -1;
                if (transferFuture != null) transferFuture.completeExceptionally(new TimeoutException("transfer timed out"));
                transferFuture = null;
            }
            if (cfg.checkQuorum && now - leaderSince > ms(cfg.electionMaxMs)) {
                int alive = 1;
                for (Peer p : peerState.values()) if (now - p.lastContactNs < ms(cfg.electionMaxMs)) alive++;
                if (alive < quorum) becomeFollower(currentTerm, -1); // lost quorum: step down
            }
        } else if (now >= electionDeadline) {
            if (cfg.preVote) startPreVote(); else startElection();
        }
    }

    private static long ms(long m) { return m * 1_000_000L; }

    private void resetElectionTimer() {
        long span = cfg.electionMaxMs - cfg.electionMinMs;
        electionDeadline = System.nanoTime() + ms(cfg.electionMinMs) + (long) (rnd.nextDouble() * ms(span));
    }

    // ------------------------------------------------------------------ elections

    private void startPreVote() {
        role = Role.PRE_CANDIDATE;
        leaderId = -1;
        votes.clear(); votes.add(id);
        resetElectionTimer();
        if (votes.size() >= quorum) { startElection(); return; }
        for (int p : peers) out(p, new Msg.RequestVote(currentTerm + 1, id, log.lastIndex(), log.lastTerm(), true, false));
    }

    private void startElection() { startElection(false); }

    private void startElection(boolean transfer) {
        currentTerm++;
        votedFor = id;
        wal.writeMeta(currentTerm, votedFor);
        role = Role.CANDIDATE;
        leaderId = -1;
        statElections++;
        votes.clear(); votes.add(id);
        resetElectionTimer();
        if (votes.size() >= quorum) { becomeLeader(); return; }
        for (int p : peers) out(p, new Msg.RequestVote(currentTerm, id, log.lastIndex(), log.lastTerm(), false, transfer));
    }

    private boolean inLeaderLease(long now) {
        return role == Role.LEADER || (leaderId != -1 && now - lastLeaderContact < ms(cfg.electionMinMs))
                // with lease reads, a freshly (re)started node must not vote until any lease it might have
                // acknowledged before crashing has expired
                || (cfg.leaseReads && now - bootNs < ms(cfg.electionMinMs));
    }

    private void onRequestVote(Msg.RequestVote rv) {
        long now = System.nanoTime();
        boolean upToDate = rv.lastLogTerm() > log.lastTerm()
                || (rv.lastLogTerm() == log.lastTerm() && rv.lastLogIndex() >= log.lastIndex());
        if (rv.preVote()) {
            boolean grant = rv.term() > currentTerm && upToDate && !inLeaderLease(now);
            out(rv.from(), new Msg.VoteResp(currentTerm, id, grant, true));
            return;
        }
        if (rv.term() < currentTerm) { out(rv.from(), new Msg.VoteResp(currentTerm, id, false, false)); return; }
        if (rv.term() > currentTerm) {
            if ((cfg.checkQuorum || cfg.leaseReads) && !rv.transfer() && inLeaderLease(now)) { // leader stickiness
                out(rv.from(), new Msg.VoteResp(currentTerm, id, false, false));
                return;
            }
            becomeFollower(rv.term(), -1);
        }
        boolean grant = (votedFor == -1 || votedFor == rv.from()) && upToDate;
        if (grant) {
            votedFor = rv.from();
            wal.writeMeta(currentTerm, votedFor); // durable before the vote leaves this node (flush order)
            resetElectionTimer();
        }
        out(rv.from(), new Msg.VoteResp(currentTerm, id, grant, false));
    }

    private void onVoteResp(Msg.VoteResp vr) {
        if (vr.preVote()) {
            if (role != Role.PRE_CANDIDATE) return;
            if (!vr.granted() && vr.term() > currentTerm) { becomeFollower(vr.term(), -1); return; }
            if (vr.granted()) { votes.add(vr.from()); if (votes.size() >= quorum) startElection(); }
            return;
        }
        if (vr.term() > currentTerm) { becomeFollower(vr.term(), -1); return; }
        if (role != Role.CANDIDATE || vr.term() != currentTerm) return;
        if (vr.granted()) { votes.add(vr.from()); if (votes.size() >= quorum) becomeLeader(); }
    }

    private void becomeFollower(long term, int leader) {
        if (term > currentTerm) {
            currentTerm = term;
            votedFor = -1;
            wal.writeMeta(currentTerm, votedFor);
        }
        if (role == Role.LEADER) failPending();
        if (transferFuture != null) { transferFuture.complete(null); transferFuture = null; }
        transferTarget = -1;
        role = Role.FOLLOWER;
        leaderId = leader;
        resetElectionTimer();
    }

    private void becomeLeader() {
        role = Role.LEADER;
        leaderId = id;
        long now = System.nanoTime();
        leaderSince = now;
        leaseUntil = 0; leaseRevoked = false; transferTarget = -1; timeoutNowSent = false;
        for (Peer p : peerState.values()) {
            p.nextIndex = log.lastIndex() + 1; p.matchIndex = 0; p.inflight = 0;
            p.lastAckNs = now; p.lastContactNs = now; p.ackedReadSeq = 0; p.snapshotSentNs = 0;
        }
        // A no-op in the new term lets the leader commit entries from earlier terms (Raft paper, section 5.4.2)
        // and is required before serving ReadIndex reads.
        Msg.Entry noop = new Msg.Entry(currentTerm, log.lastIndex() + 1, Command.noop().encode());
        log.append(noop);
        wal.writeEntry(noop);
        broadcastAppend();
    }

    private void failPending() {
        NotLeaderException ex = new NotLeaderException(-1);
        for (Proposal p : proposals.values()) p.f().completeExceptionally(ex);
        proposals.clear();
        for (PendingRead r : unassignedReads) r.f.completeExceptionally(ex);
        for (PendingRead r : pendingReads) r.f.completeExceptionally(ex);
        for (PendingRead r : waitingForNoop) r.f.completeExceptionally(ex);
        unassignedReads.clear(); pendingReads.clear(); waitingForNoop.clear();
    }

    // ------------------------------------------------------------------ replication (leader)

    private void propose(Command c, CompletableFuture<String> f) {
        if (role != Role.LEADER) { f.completeExceptionally(new NotLeaderException(leaderId)); return; }
        if (transferTarget != -1) { f.completeExceptionally(new NotLeaderException(transferTarget)); return; }
        Msg.Entry e = new Msg.Entry(currentTerm, log.lastIndex() + 1, c.encode());
        log.append(e);
        wal.writeEntry(e);
        proposals.put(e.index(), new Proposal(currentTerm, f));
        needReplicate = true; // batched: replication happens once per loop iteration
    }

    private void broadcastAppend() {
        long now = System.nanoTime();
        lastHeartbeat = now;
        readSeq++;                                   // every heartbeat round is a potential lease/ReadIndex round
        seqSentNs[(int) (readSeq & 1023)] = now;
        for (Peer p : peerState.values()) {
            if (p.inflight > 0 && now - p.lastAckNs > ms(cfg.heartbeatMs) * 3) {
                p.inflight = 0;                       // assume lost; resend from last acknowledged point
                p.nextIndex = p.matchIndex + 1;
            }
            sendAppend(p, true);
        }
    }

    private void replicateIfRoom(Peer p) {
        if (p.nextIndex <= log.snapIndex()) { sendSnapshot(p); return; }
        while (p.inflight < cfg.maxInflight && p.nextIndex <= log.lastIndex()) sendAppend(p, false);
    }

    private void sendAppend(Peer p, boolean force) {
        if (p.nextIndex <= log.snapIndex()) { sendSnapshot(p); return; }
        long prev = p.nextIndex - 1;
        List<Msg.Entry> es = log.slice(p.nextIndex, cfg.maxBatchEntries, cfg.maxBatchBytes);
        if (es.isEmpty() && !force) return;
        out(p.id, new Msg.AppendEntries(currentTerm, id, prev, log.termAt(prev), es, commitIndex, readSeq));
        if (!es.isEmpty()) { p.nextIndex = es.get(es.size() - 1).index() + 1; p.inflight++; }
    }

    private void sendSnapshot(Peer p) {
        long now = System.nanoTime();
        if (now - p.snapshotSentNs < ms(1000)) return;
        if (snapshotBytes == null) snapshotBytes = wal.readSnapshotData();
        if (snapshotBytes == null) return;
        p.snapshotSentNs = now;
        out(p.id, new Msg.InstallSnapshot(currentTerm, id, log.snapIndex(), log.snapTerm(), snapshotBytes));
    }

    private void onAppendResp(Msg.AppendResp r) {
        if (role != Role.LEADER || r.term() != currentTerm) return;
        Peer p = peerState.get(r.from());
        long now = System.nanoTime();
        p.lastContactNs = now; p.lastAckNs = now;
        p.ackedReadSeq = Math.max(p.ackedReadSeq, r.readSeq());
        if (cfg.leaseReads) updateLease();
        if (r.success()) {
            if (r.matchIndex() > p.matchIndex) p.matchIndex = r.matchIndex();
            if (p.nextIndex <= p.matchIndex) p.nextIndex = p.matchIndex + 1;
            if (p.inflight > 0) p.inflight--;
        } else {
            p.inflight = 0;
            long next = r.conflictIndex();
            if (r.conflictTerm() >= 0) {
                long last = log.lastIndexOfTerm(r.conflictTerm());
                if (last >= 0) next = last + 1;
            }
            p.nextIndex = Math.max(p.matchIndex + 1, Math.min(next, log.lastIndex() + 1));
        }
        replicateIfRoom(p);
    }

    /**
     * Lease = send time of the newest heartbeat round acknowledged by a majority, plus leaseFactor * electionMin.
     * Every follower that acked it refuses votes until electionMin after it RECEIVED it (later than we sent it),
     * so no other leader can exist before the lease ends, given bounded clock-rate drift.
     */
    private void updateLease() {
        if (leaseRevoked) return;
        long[] acked = new long[peerState.size()];
        int i = 0;
        for (Peer q : peerState.values()) acked[i++] = q.ackedReadSeq;
        Arrays.sort(acked);
        long seqQ = acked[acked.length - (quorum - 1)]; // (quorum-1) peers + this leader = majority
        if (seqQ <= 0 || readSeq - seqQ >= seqSentNs.length) return;
        long until = seqSentNs[(int) (seqQ & 1023)] + (long) (ms(cfg.electionMinMs) * cfg.leaseFactor);
        if (until > leaseUntil) leaseUntil = until;
    }

    private void startTransfer(int target, CompletableFuture<Void> f) {
        if (role != Role.LEADER) { f.completeExceptionally(new NotLeaderException(leaderId)); return; }
        if (target == id) { f.complete(null); return; }
        if (!peerState.containsKey(target)) { f.completeExceptionally(new IllegalArgumentException("unknown node " + target)); return; }
        if (transferTarget != -1) { f.completeExceptionally(new IllegalStateException("transfer already in progress")); return; }
        transferTarget = target;
        transferFuture = f;
        timeoutNowSent = false;
        transferDeadline = System.nanoTime() + ms(cfg.electionMaxMs);
        statTransfers++;
        needReplicate = true;
    }

    private void onTimeoutNow(Msg.TimeoutNow t) {
        if (t.term() == currentTerm && role == Role.FOLLOWER) startElection(true); // skip PreVote and the timer
    }

    private void onSnapshotResp(Msg.SnapshotResp r) {
        if (role != Role.LEADER || r.term() != currentTerm) return;
        Peer p = peerState.get(r.from());
        long now = System.nanoTime();
        p.lastContactNs = now; p.lastAckNs = now; p.snapshotSentNs = 0;
        if (r.lastIndex() > p.matchIndex) p.matchIndex = r.lastIndex();
        p.nextIndex = Math.max(p.nextIndex, p.matchIndex + 1);
        p.inflight = 0;
        replicateIfRoom(p);
    }

    /** Commit = highest index replicated on a majority, but only if it is from the current term (Figure 8). */
    private void advanceCommit() {
        long[] m = new long[peers.length + 1];
        m[0] = log.lastIndex(); // leader's own log is durable after wal.sync()
        int i = 1;
        for (Peer p : peerState.values()) m[i++] = p.matchIndex;
        Arrays.sort(m);
        long n = m[m.length - quorum];
        if (n > commitIndex && log.termAt(n) == currentTerm) {
            commitIndex = n;
            if (!waitingForNoop.isEmpty()) {
                for (PendingRead r : waitingForNoop) { r.index = commitIndex; unassignedReads.add(r); }
                waitingForNoop.clear();
            }
        }
    }

    // ------------------------------------------------------------------ replication (follower)

    private void onAppendEntries(Msg.AppendEntries a) {
        if (a.term() < currentTerm) {
            out(a.from(), new Msg.AppendResp(currentTerm, id, false, 0, 0, -1, a.readSeq()));
            return;
        }
        if (role != Role.FOLLOWER) becomeFollower(currentTerm, a.from());
        leaderId = a.from();
        lastLeaderContact = System.nanoTime();
        resetElectionTimer();

        long prev = a.prevIndex(), prevTerm = a.prevTerm();
        List<Msg.Entry> es = a.entries();
        if (prev < log.snapIndex()) { // part of this batch is already covered by our snapshot
            int skip = (int) Math.min(es.size(), log.snapIndex() - prev);
            es = es.subList(skip, es.size());
            prev = log.snapIndex(); prevTerm = log.snapTerm();
        }
        if (prev > log.lastIndex()) {
            out(a.from(), new Msg.AppendResp(currentTerm, id, false, 0, log.lastIndex() + 1, -1, a.readSeq()));
            return;
        }
        long myTerm = log.termAt(prev);
        if (myTerm != prevTerm) {
            out(a.from(), new Msg.AppendResp(currentTerm, id, false, 0,
                    log.firstIndexOfTerm(myTerm, prev), myTerm, a.readSeq()));
            return;
        }
        for (Msg.Entry e : es) {
            if (e.index() <= log.lastIndex()) {
                if (log.termAt(e.index()) == e.term()) continue;
                if (e.index() <= commitIndex)
                    throw new SafetyViolation("node " + id + " asked to overwrite committed index " + e.index());
                log.truncateFrom(e.index());
                wal.writeTruncate(e.index());
            }
            log.append(e);
            wal.writeEntry(e);
        }
        long lastNew = prev + es.size();
        if (a.leaderCommit() > commitIndex) commitIndex = Math.max(commitIndex, Math.min(a.leaderCommit(), lastNew));
        out(a.from(), new Msg.AppendResp(currentTerm, id, true, lastNew, 0, -1, a.readSeq()));
    }

    private void onInstallSnapshot(Msg.InstallSnapshot s) {
        if (s.term() < currentTerm) { out(s.from(), new Msg.SnapshotResp(currentTerm, id, 0)); return; }
        if (role != Role.FOLLOWER) becomeFollower(currentTerm, s.from());
        leaderId = s.from();
        lastLeaderContact = System.nanoTime();
        resetElectionTimer();
        if (s.lastIndex() > commitIndex) {
            sm.restore(s.data());
            if (log.termAt(s.lastIndex()) == s.lastTerm()) log.compactTo(s.lastIndex(), s.lastTerm());
            else log.resetTo(s.lastIndex(), s.lastTerm());
            commitIndex = lastApplied = s.lastIndex();
            snapshotBytes = s.data();
            wal.saveSnapshot(s.lastIndex(), s.lastTerm(), s.data(), currentTerm, votedFor, log.entriesView());
            statSnapshotsInstalled++;
        }
        out(s.from(), new Msg.SnapshotResp(currentTerm, id, Math.max(s.lastIndex(), 0)));
    }

    // ------------------------------------------------------------------ dispatch

    private void handle(Msg m) {
        switch (m) {
            case Msg.RequestVote rv -> onRequestVote(rv);
            case Msg.VoteResp vr -> onVoteResp(vr);
            default -> {
                if (m.term() > currentTerm) {
                    int leader = (m instanceof Msg.AppendEntries || m instanceof Msg.InstallSnapshot) ? m.from() : -1;
                    becomeFollower(m.term(), leader);
                }
                switch (m) {
                    case Msg.AppendEntries a -> onAppendEntries(a);
                    case Msg.AppendResp r -> onAppendResp(r);
                    case Msg.InstallSnapshot s -> onInstallSnapshot(s);
                    case Msg.SnapshotResp r -> onSnapshotResp(r);
                    case Msg.TimeoutNow t -> onTimeoutNow(t);
                    default -> {}
                }
            }
        }
    }

    // ------------------------------------------------------------------ apply, reads, snapshots

    private void applyCommitted() {
        while (lastApplied < commitIndex) {
            long i = lastApplied + 1;
            Msg.Entry e = log.get(i);
            String res = sm.apply(Command.decode(e.data()));
            lastApplied = i;
            Proposal p = proposals.remove(i);
            if (p != null) {
                if (p.term() == e.term()) p.f().complete(res);
                else p.f().completeExceptionally(new NotLeaderException(leaderId));
            }
        }
    }

    private void startRead(String key, CompletableFuture<String> f) {
        if (role != Role.LEADER) { f.completeExceptionally(new NotLeaderException(leaderId)); return; }
        if (UNSAFE_LOCAL_READS) { f.complete(sm.get(key)); return; } // deliberately broken: checker validation only
        if (cfg.leaseReads && !leaseRevoked && transferTarget == -1 && System.nanoTime() < leaseUntil
                && log.termAt(commitIndex) == currentTerm && lastApplied >= commitIndex) {
            statLeaseReads++;
            f.complete(sm.get(key)); // no network round: a majority promised not to elect anyone else yet
            return;
        }
        PendingRead r = new PendingRead(key, f);
        if (log.termAt(commitIndex) != currentTerm) { waitingForNoop.add(r); return; }
        r.index = commitIndex;
        unassignedReads.add(r);
    }

    /** One heartbeat round confirms leadership for every read queued since the last round (batching). */
    private void startReadRound() {
        for (PendingRead r : unassignedReads) { r.seq = readSeq + 1; pendingReads.add(r); }
        unassignedReads.clear();
        broadcastAppend(); // increments readSeq to the value just assigned
    }

    private void checkReads() {
        while (!pendingReads.isEmpty()) {
            PendingRead r = pendingReads.peek();
            int acks = 1;
            for (Peer p : peerState.values()) if (p.ackedReadSeq >= r.seq) acks++;
            if (acks < quorum || lastApplied < r.index) break;
            pendingReads.poll();
            r.f.complete(sm.get(r.key));
        }
    }

    private boolean snapshotInFlight;
    public volatile long statSnapshotMsTotal;
    private static final java.util.concurrent.ExecutorService SNAPSHOTTER = Executors.newCachedThreadPool(r -> {
        Thread t = new Thread(r, "raft-snapshotter");
        t.setDaemon(true);
        return t;
    });

    /**
     * Log compaction without stalling the loop: freeze a shallow copy here, serialize + fsync it on a background
     * thread, then install it back on the loop. Heartbeats keep flowing while a large snapshot is written.
     */
    private void maybeSnapshot() {
        if (snapshotInFlight || lastApplied - log.snapIndex() < cfg.snapshotThreshold) return;
        long idx = lastApplied, t = log.termAt(idx);
        KvStateMachine.Capture cap = sm.beginSnapshot();          // O(1): freezes the base map
        if (cap == null) return;
        List<Msg.Entry> tail = new ArrayList<>((int) (log.lastIndex() - idx));
        for (long i = idx + 1; i <= log.lastIndex(); i++) tail.add(log.get(i));
        long keepFromSeq = wal.rotate(currentTerm, votedFor, tail); // O(|tail|): new WAL segment
        snapshotInFlight = true;
        SNAPSHOTTER.execute(() -> {
            try {
                long t0 = System.nanoTime();
                byte[] data = cap.serializer().get();
                Path tmp = wal.writeSnapshotTemp(idx, t, data);
                statSnapshotMsTotal += (System.nanoTime() - t0) / 1_000_000;
                inbox.offer(() -> finishSnapshot(idx, t, data, tmp, cap.gen(), keepFromSeq));
            } catch (Throwable e) {
                inbox.offer(() -> { snapshotInFlight = false; sm.endSnapshot(cap.gen()); });
            }
        });
    }

    private void finishSnapshot(long idx, long t, byte[] data, Path tmp, long gen, long keepFromSeq) {
        snapshotInFlight = false;
        sm.endSnapshot(gen); // merge writes made while the base was frozen: O(writes during the snapshot)
        if (idx <= log.snapIndex()) { // superseded, e.g. by an InstallSnapshot from the leader meanwhile
            try { java.nio.file.Files.deleteIfExists(tmp); } catch (IOException ignored) { }
            return;
        }
        long t0 = System.nanoTime();
        log.compactTo(idx, t);
        wal.installSnapshotFile(tmp, keepFromSeq); // rename + delete old segments
        statMaxInstallUs = Math.max(statMaxInstallUs, (System.nanoTime() - t0) / 1000);
        snapshotBytes = data;
        statSnapshots++;
    }

    /** Thrown when a Raft safety property is about to be broken. Chaos tests fail on any of these. */
    /** Fault injection used ONLY to prove the linearizability checker catches stale reads. Never set in production. */
    static final boolean UNSAFE_LOCAL_READS = Boolean.getBoolean("raft.inject.unsafeLocalReads");

    public static final class SafetyViolation extends RuntimeException {
        private static final List<String> seen = new CopyOnWriteArrayList<>();
        SafetyViolation(String m) { super(m); }
        static void record(SafetyViolation v) { seen.add(v.getMessage()); }
        public static List<String> all() { return seen; }
    }
}
