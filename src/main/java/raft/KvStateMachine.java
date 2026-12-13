package raft;

import java.io.*;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Deterministic key-value state machine. Every replica applies the same committed commands in the same order.
 * A per-client session table (last seq + cached result) makes retried writes exactly-once.
 */
public final class KvStateMachine {
    /** Marks a key deleted in the delta while the base is frozen. */
    private static final String TOMBSTONE = new String("\u0000<deleted>");

    /*
     * Snapshot capture in O(1): while a background snapshot serializes `base`, the base is frozen and every write
     * goes to the small `delta` map (deletes as TOMBSTONE). When the snapshot is done, the loop merges the delta
     * back in O(|delta|). Before this, capture copied every key on the Raft loop thread: up to 224 ms with ~630k
     * keys, long enough to delay heartbeats.
     */
    private ShardedMap base = new ShardedMap();
    private HashMap<String, String> delta;     // non-null only while a snapshot of `base` is in progress
    private long snapshotGen;                   // identifies the in-progress snapshot
    private final Map<Long, Long> lastSeq = new HashMap<>();
    private final Map<Long, String> lastResult = new HashMap<>();

    private void put(String k, String v) { if (delta != null) delta.put(k, v); else base.put(k, v); }

    private void remove(String k) { if (delta != null) delta.put(k, TOMBSTONE); else base.remove(k); }

    public String get(String k) {
        if (delta != null) {
            String d = delta.get(k);
            if (d != null) return d == TOMBSTONE ? null : d;
        }
        return base.get(k);
    }

    /** Result strings: "OK", "true"/"false" for CAS, the value (or null) for GET. */
    public String apply(Command c) {
        if (c.op() == Command.NOOP) return null;
        if (c.clientId() != 0) {
            Long seen = lastSeq.get(c.clientId());
            if (seen != null && c.seq() <= seen) return lastResult.get(c.clientId()); // duplicate retry
        }
        String result = switch (c.op()) {
            case Command.PUT -> { put(c.key(), c.value()); yield "OK"; }
            case Command.DELETE -> { remove(c.key()); yield "OK"; }
            case Command.GET -> get(c.key());
            case Command.CAS -> {
                String cur = get(c.key());
                if (Objects.equals(cur, c.expected())) { put(c.key(), c.value()); yield "true"; }
                yield "false";
            }
            default -> throw new IllegalStateException("bad op " + c.op());
        };
        if (c.clientId() != 0) {
            lastSeq.put(c.clientId(), c.seq());
            lastResult.put(c.clientId(), result);
        }
        return result;
    }

    /** Merged copy (tests / introspection only). */
    public Map<String, String> view() {
        HashMap<String, String> m = new HashMap<>();
        base.forEach(m::put);
        if (delta != null) delta.forEach((k, v) -> { if (v == TOMBSTONE) m.remove(k); else m.put(k, v); });
        return m;
    }

    public int size() { return view().size(); }

    /** Synchronous full snapshot of the current state. */
    public byte[] snapshot() {
        if (delta == null) return serialize(base, copySessions());
        ShardedMap m = new ShardedMap();
        view().forEach(m::put);
        return serialize(m, copySessions());
    }

    public record Capture(long gen, java.util.function.Supplier<byte[]> serializer) {}

    /**
     * Loop thread: freezes the current state in O(#client sessions) and returns a serializer that is safe to run on
     * another thread. Call {@link #endSnapshot(long)} on the loop when the snapshot is finished (or failed).
     * Returns null if a snapshot is already in progress.
     */
    public Capture beginSnapshot() {
        if (delta != null) return null;
        delta = new HashMap<>();
        ShardedMap frozen = base;
        Object[] sessions = copySessions();
        long gen = ++snapshotGen;
        return new Capture(gen, () -> serialize(frozen, sessions));
    }

    /** Loop thread: unfreezes the base by merging the delta (no-op if the state was replaced meanwhile). */
    public void endSnapshot(long gen) {
        if (gen != snapshotGen || delta == null) return;
        for (var e : delta.entrySet()) {
            if (e.getValue() == TOMBSTONE) base.remove(e.getKey()); else base.put(e.getKey(), e.getValue());
        }
        delta = null;
    }

    private Object[] copySessions() {
        int m = lastSeq.size();
        long[] ids = new long[m], seqs = new long[m];
        String[] res = new String[m];
        int j = 0;
        for (var e : lastSeq.entrySet()) { ids[j] = e.getKey(); seqs[j] = e.getValue(); res[j] = lastResult.get(e.getKey()); j++; }
        return new Object[]{ids, seqs, res};
    }

    private static byte[] serialize(ShardedMap data, Object[] sessions) {
        long[] ids = (long[]) sessions[0], seqs = (long[]) sessions[1];
        String[] res = (String[]) sessions[2];
        Sink out = new Sink(Math.max(1024, data.size() * 128));
        out.putInt(data.size());
        data.forEach((k, v) -> { out.putStr(k); out.putStr(v); });
        out.putInt(ids.length);
        for (int i = 0; i < ids.length; i++) { out.putLong(ids[i]); out.putLong(seqs[i]); out.putStr(res[i]); }
        return out.toArray();
    }

    /**
     * 64 independent HashMaps selected by key hash. A single HashMap doubles its table in one O(n) rehash: with
     * ~600k keys that took 130-195 ms on the Raft loop. Sharding makes each resize 1/64 as large, and the shards
     * cross their thresholds at slightly different times, so the work is spread over many loop iterations.
     */
    static final class ShardedMap {
        private static final int SHARDS = Integer.getInteger("raft.mapShards", 1); // power of two
        @SuppressWarnings("unchecked")
        private final HashMap<String, String>[] m = new HashMap[SHARDS];
        { for (int i = 0; i < SHARDS; i++) m[i] = new HashMap<>(); }
        private static int shard(String k) { int h = k.hashCode(); return (h ^ (h >>> 16)) & (SHARDS - 1); }
        String get(String k) { return m[shard(k)].get(k); }
        void put(String k, String v) { m[shard(k)].put(k, v); }
        void remove(String k) { m[shard(k)].remove(k); }
        int size() { int n = 0; for (var x : m) n += x.size(); return n; }
        void forEach(java.util.function.BiConsumer<String, String> f) { for (var x : m) x.forEach(f); }
    }

    private static final class Sink {
        byte[] b; int pos;
        Sink(int cap) { b = new byte[cap]; }
        void ensure(int n) { if (pos + n > b.length) b = java.util.Arrays.copyOf(b, Math.max(b.length * 2, pos + n)); }
        void putInt(int v) { ensure(4); b[pos++] = (byte) (v >>> 24); b[pos++] = (byte) (v >>> 16); b[pos++] = (byte) (v >>> 8); b[pos++] = (byte) v; }
        void putLong(long v) { putInt((int) (v >>> 32)); putInt((int) v); }
        void putStr(String s) {
            if (s == null) { putInt(-1); return; }
            byte[] u = s.getBytes(java.nio.charset.StandardCharsets.UTF_8);
            putInt(u.length); ensure(u.length); System.arraycopy(u, 0, b, pos, u.length); pos += u.length;
        }
        byte[] toArray() { return java.util.Arrays.copyOf(b, pos); }
    }

    public void restore(byte[] snap) {
        base = new ShardedMap(); delta = null; snapshotGen++; // never mutate a map a serializer may be reading
        lastSeq.clear(); lastResult.clear();
        if (snap == null || snap.length == 0) return;
        int[] p = {0};
        int n = getInt(snap, p);
        for (int i = 0; i < n; i++) base.put(getStr(snap, p), getStr(snap, p));
        int s = getInt(snap, p);
        for (int i = 0; i < s; i++) {
            long id = getLong(snap, p); lastSeq.put(id, getLong(snap, p)); lastResult.put(id, getStr(snap, p));
        }
    }

    private static int getInt(byte[] b, int[] p) {
        int i = p[0]; p[0] += 4;
        return ((b[i] & 0xff) << 24) | ((b[i + 1] & 0xff) << 16) | ((b[i + 2] & 0xff) << 8) | (b[i + 3] & 0xff);
    }

    private static long getLong(byte[] b, int[] p) { return ((long) getInt(b, p) << 32) | (getInt(b, p) & 0xffffffffL); }

    private static String getStr(byte[] b, int[] p) {
        int len = getInt(b, p);
        if (len < 0) return null;
        String s = new String(b, p[0], len, java.nio.charset.StandardCharsets.UTF_8);
        p[0] += len;
        return s;
    }

}
