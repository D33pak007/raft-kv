package raft;

import java.util.ArrayList;
import java.util.List;

/** In-memory Raft log with a compacted prefix (everything up to snapIndex lives in the snapshot). */
public final class RaftLog {
    private final ArrayList<Msg.Entry> entries = new ArrayList<>();
    private long snapIndex = 0, snapTerm = 0;

    public long snapIndex() { return snapIndex; }
    public long snapTerm() { return snapTerm; }
    public long firstIndex() { return snapIndex + 1; }
    public long lastIndex() { return snapIndex + entries.size(); }
    public long lastTerm() { return entries.isEmpty() ? snapTerm : entries.get(entries.size() - 1).term(); }
    public int size() { return entries.size(); }

    /** Term of entry i, or -1 if i is compacted away or beyond the end. */
    public long termAt(long i) {
        if (i == snapIndex) return snapTerm;
        if (i < snapIndex || i > lastIndex()) return -1;
        return entries.get((int) (i - snapIndex - 1)).term();
    }

    public Msg.Entry get(long i) { return entries.get((int) (i - snapIndex - 1)); }

    public void append(Msg.Entry e) {
        if (e.index() != lastIndex() + 1) throw new IllegalStateException("gap: " + e.index() + " after " + lastIndex());
        entries.add(e);
    }

    /** Removes entry i and everything after it. */
    public void truncateFrom(long i) {
        int from = (int) (i - snapIndex - 1);
        if (from < 0) throw new IllegalStateException("cannot truncate committed snapshot prefix");
        if (from < entries.size()) entries.subList(from, entries.size()).clear();
    }

    /** Entries [from, to] inclusive, capped by count and bytes. */
    public List<Msg.Entry> slice(long from, int maxCount, int maxBytes) {
        List<Msg.Entry> out = new ArrayList<>();
        int bytes = 0;
        for (long i = from; i <= lastIndex() && out.size() < maxCount; i++) {
            Msg.Entry e = get(i);
            bytes += e.data().length + 24;
            if (!out.isEmpty() && bytes > maxBytes) break;
            out.add(e);
        }
        return out;
    }

    /** Last index holding the given term, or -1. Used for fast conflict backtracking. */
    public long lastIndexOfTerm(long term) {
        for (int i = entries.size() - 1; i >= 0; i--) {
            long t = entries.get(i).term();
            if (t == term) return entries.get(i).index();
            if (t < term) break;
        }
        return -1;
    }

    /** First index holding the given term at or before i. */
    public long firstIndexOfTerm(long term, long i) {
        long idx = i;
        while (idx - 1 > snapIndex && termAt(idx - 1) == term) idx--;
        return idx;
    }

    /** Drops entries up to and including index (they are now in a snapshot). */
    public void compactTo(long index, long term) {
        int n = (int) Math.min(entries.size(), Math.max(0, index - snapIndex));
        entries.subList(0, n).clear();
        snapIndex = index;
        snapTerm = term;
    }

    /** Discards the whole log and restarts it after a snapshot. */
    public void resetTo(long index, long term) {
        entries.clear();
        snapIndex = index;
        snapTerm = term;
    }

    public List<Msg.Entry> entriesView() { return entries; }
}
