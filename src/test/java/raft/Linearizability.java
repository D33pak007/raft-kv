package raft;

import java.util.*;

/**
 * Wing &amp; Gong / Lowe style linearizability checker for a single register (one key) supporting
 * write, read and compare-and-set. A history is linearizable if every operation can be placed at a single
 * point between its invocation and its response such that the sequence is a legal register history.
 */
final class Linearizability {
    enum Type { WRITE, READ, CAS }

    record Op(int client, Type type, String arg, String expected, String result, long invoke, long complete) {}

    /** Returns null if linearizable, otherwise a short description of the failure. */
    static String check(List<Op> history, String initial) {
        List<Op> ops = new ArrayList<>(history);
        ops.sort(Comparator.comparingLong(Op::invoke));
        int n = ops.size();
        if (n == 0) return null;
        final String[] answer = new String[1];
        final boolean[] ok = new boolean[1];
        Thread t = new Thread(null, () -> {
            Set<String> memo = new HashSet<>();
            ok[0] = dfs(ops, new BitSet(n), 0, initial, memo, new int[]{0});
            if (!ok[0]) answer[0] = "no valid linearization for " + n + " ops";
        }, "lin-check", 1L << 30);
        t.start();
        try { t.join(); } catch (InterruptedException e) { throw new RuntimeException(e); }
        return ok[0] ? null : answer[0];
    }

    private static boolean dfs(List<Op> ops, BitSet lin, int first, String value, Set<String> memo, int[] budget) {
        int n = ops.size();
        while (first < n && lin.get(first)) first++;
        if (first == n) return true;
        if (++budget[0] > 20_000_000) throw new IllegalStateException("search budget exceeded");
        // Earliest response among not-yet-linearized ops; only ops invoked before it may go next.
        long minComplete = Long.MAX_VALUE;
        for (int i = first; i < n && ops.get(i).invoke() <= minComplete; i++)
            if (!lin.get(i)) minComplete = Math.min(minComplete, ops.get(i).complete());
        for (int i = first; i < n && ops.get(i).invoke() <= minComplete; i++) {
            if (lin.get(i)) continue;
            Op o = ops.get(i);
            String next;
            switch (o.type()) {
                case WRITE -> next = o.arg();
                case READ -> { if (!Objects.equals(o.result(), value)) continue; next = value; }
                case CAS -> {
                    boolean matches = Objects.equals(value, o.expected());
                    if (matches != "true".equals(o.result())) continue;
                    next = matches ? o.arg() : value;
                }
                default -> throw new IllegalStateException();
            }
            lin.set(i);
            String key = lin.toString() + "|" + next;
            if (memo.add(key) && dfs(ops, lin, first, next, memo, budget)) return true;
            lin.clear(i);
        }
        return false;
    }

    /** Self-test: a stale read must be rejected, a valid concurrent history accepted. */
    static void selfTest() {
        List<Op> good = List.of(
                new Op(1, Type.WRITE, "a", null, "OK", 0, 10),
                new Op(2, Type.READ, null, null, "a", 5, 15),
                new Op(3, Type.WRITE, "b", null, "OK", 12, 20),
                new Op(2, Type.READ, null, null, "b", 21, 25));
        if (check(good, null) != null) throw new AssertionError("checker rejected a valid history");
        List<Op> stale = List.of(
                new Op(1, Type.WRITE, "a", null, "OK", 0, 10),
                new Op(1, Type.WRITE, "b", null, "OK", 11, 20),
                new Op(2, Type.READ, null, null, "a", 21, 25)); // read after b completed returns a: stale
        if (check(stale, null) == null) throw new AssertionError("checker accepted a stale read");
        List<Op> lostCas = List.of(
                new Op(1, Type.WRITE, "x", null, "OK", 0, 5),
                new Op(1, Type.CAS, "y", "x", "true", 6, 10),
                new Op(2, Type.CAS, "z", "x", "true", 11, 15)); // second CAS cannot also succeed
        if (check(lostCas, null) == null) throw new AssertionError("checker accepted double CAS");
    }
}
