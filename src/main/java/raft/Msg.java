package raft;

import java.util.List;

/** Raft peer-to-peer messages (Raft paper, Figure 2, plus PreVote and ReadIndex extensions). */
public sealed interface Msg {
    long term();
    int from();

    /** A single replicated log entry. */
    record Entry(long term, long index, byte[] data) {}

    /**
     * RequestVote. preVote=true is the PreVote phase (Raft thesis 9.6): it does not change anyone's term.
     * transfer=true marks an election started by TimeoutNow; voters may grant it despite leader stickiness.
     */
    record RequestVote(long term, int from, long lastLogIndex, long lastLogTerm, boolean preVote,
                       boolean transfer) implements Msg {}

    record VoteResp(long term, int from, boolean granted, boolean preVote) implements Msg {}

    /** AppendEntries. readSeq piggybacks ReadIndex confirmation rounds on heartbeats. */
    record AppendEntries(long term, int from, long prevIndex, long prevTerm, List<Entry> entries,
                         long leaderCommit, long readSeq) implements Msg {}

    /** conflictIndex/conflictTerm implement the fast log backtracking optimisation (Raft paper, section 5.3). */
    record AppendResp(long term, int from, boolean success, long matchIndex,
                      long conflictIndex, long conflictTerm, long readSeq) implements Msg {}

    record InstallSnapshot(long term, int from, long lastIndex, long lastTerm, byte[] data) implements Msg {}

    record SnapshotResp(long term, int from, long lastIndex) implements Msg {}

    /** Leadership transfer (Raft thesis 3.10): tells an up-to-date follower to start an election now. */
    record TimeoutNow(long term, int from) implements Msg {}
}
