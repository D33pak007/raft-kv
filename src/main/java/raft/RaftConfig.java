package raft;

/** Tunables. Defaults follow common production values (heartbeat << election timeout << MTBF). */
public final class RaftConfig {
    public long electionMinMs = 300, electionMaxMs = 600;
    public long heartbeatMs = 50;
    public int maxBatchEntries = 2048;
    public int maxBatchBytes = 1 << 20;
    public int maxInflight = 8;          // pipelined AppendEntries per follower
    public long snapshotThreshold = 200_000; // entries since last snapshot before compacting
    public boolean preVote = true;
    public boolean checkQuorum = true;
    public boolean fsync = true;
    /** Send AppendEntries before the leader's own fsync (Raft thesis 10.2.1). */
    public boolean parallelLeaderAppend = true;
    /**
     * Lease reads (Raft thesis 6.4.1): serve reads locally while a majority has acknowledged a heartbeat sent
     * less than leaseFactor * electionMinMs ago. Faster than ReadIndex but relies on bounded clock-rate drift.
     */
    public boolean leaseReads = false;
    public double leaseFactor = 0.9;

    public static RaftConfig fastForTests() {
        RaftConfig c = new RaftConfig();
        c.electionMinMs = 150; c.electionMaxMs = 300; c.heartbeatMs = 30;
        c.snapshotThreshold = 500;
        return c;
    }
}
