package raft;

import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;

/** Scenario tests. A tiny built-in runner is used because the build is dependency-free (no JUnit). */
public final class RaftTests {
    interface Test { void run() throws Exception; }

    static void check(boolean cond, String msg) { if (!cond) throw new AssertionError(msg); }

    static Command put(String k, String v) { return new Command(Command.PUT, 0, 0, k, v, null); }

    public static void main(String[] args) throws Exception {
        LinkedHashMap<String, Test> tests = new LinkedHashMap<>();
        tests.put("elects exactly one leader (3 and 5 nodes)", RaftTests::electsLeader);
        tests.put("replicates 2,000 writes and all replicas converge", RaftTests::replicatesAndConverges);
        tests.put("leader crash: new leader keeps all committed data", RaftTests::leaderCrash);
        tests.put("isolated leader steps down; majority keeps committing", RaftTests::minorityPartition);
        tests.put("full-cluster crash + restart recovers state from WAL", RaftTests::fullRestart);
        tests.put("snapshots compact the log; lagging node catches up via InstallSnapshot", RaftTests::snapshots);
        tests.put("torn/corrupt WAL tail is detected and truncated on restart", RaftTests::tornWal);
        tests.put("client sessions make retried writes exactly-once", RaftTests::exactlyOnce);
        tests.put("stale leader in a minority cannot serve reads", RaftTests::noStaleReads);
        tests.put("PreVote: rejoining partitioned node does not disrupt the leader", RaftTests::preVote);
        tests.put("uncommitted entries of a deposed leader are overwritten", RaftTests::conflictTruncation);
        tests.put("leader transfer hands off under write load without losing writes", RaftTests::leaderTransfer);
        tests.put("lease reads are local; an isolated leader stops serving them", RaftTests::leaseReads);

        int pass = 0, fail = 0;
        for (var e : tests.entrySet()) {
            long t0 = System.currentTimeMillis();
            try {
                e.getValue().run();
                check(RaftNode.SafetyViolation.all().isEmpty(), "safety violation: " + RaftNode.SafetyViolation.all());
                pass++;
                System.out.printf("PASS  %-78s %5d ms%n", e.getKey(), System.currentTimeMillis() - t0);
            } catch (Throwable t) {
                fail++;
                System.out.printf("FAIL  %-78s %s%n", e.getKey(), t);
                t.printStackTrace(System.out);
            }
        }
        System.out.printf("%n%d passed, %d failed%n", pass, fail);
        System.exit(fail == 0 ? 0 : 1);
    }

    static void electsLeader() throws Exception {
        for (int size : new int[]{3, 5}) {
            try (Cluster c = new Cluster(size, RaftConfig.fastForTests())) {
                int l = c.awaitLeader(5000);
                Thread.sleep(500); // stability: leadership must not flap under no faults
                check(c.awaitLeader(1000) == l, "leader changed without faults");
            }
        }
    }

    static void replicatesAndConverges() throws Exception {
        try (Cluster c = new Cluster(5, RaftConfig.fastForTests())) {
            int l = c.awaitLeader(5000);
            List<CompletableFuture<String>> fs = new ArrayList<>();
            for (int i = 0; i < 2000; i++) fs.add(c.nodes[l].submit(put("k" + (i % 100), "v" + i)));
            for (var f : fs) check("OK".equals(f.get(10, TimeUnit.SECONDS)), "write failed");
            c.awaitConverged(5000);
            Map<String, String> ref = c.nodes[l].stateCopy();
            check(ref.size() == 100 && "v1999".equals(ref.get("k99")), "unexpected state " + ref.get("k99"));
            for (RaftNode n : c.nodes) check(ref.equals(n.stateCopy()), "replica " + n.id() + " diverged");
        }
    }

    static void leaderCrash() throws Exception {
        try (Cluster c = new Cluster(5, RaftConfig.fastForTests())) {
            for (int i = 0; i < 200; i++) c.submit(put("a" + i, "x" + i), 5000);
            int old = c.awaitLeader(1000);
            c.crash(old);
            long t0 = System.currentTimeMillis();
            int nl = c.awaitLeader(5000);
            check(nl != old, "crashed node still leader");
            System.out.printf("      (new leader elected %d ms after crash)%n", System.currentTimeMillis() - t0);
            for (int i = 0; i < 200; i++) check(("x" + i).equals(c.read("a" + i, 5000)), "lost committed write a" + i);
            c.restart(old);
            c.submit(put("after", "1"), 5000);
            c.awaitConverged(5000);
            check(c.nodes[old].stateCopy().equals(c.nodes[nl].stateCopy()), "restarted node did not catch up");
        }
    }

    static void minorityPartition() throws Exception {
        try (Cluster c = new Cluster(5, RaftConfig.fastForTests())) {
            int old = c.awaitLeader(5000);
            c.submit(put("k", "before"), 5000);
            int[] g = new int[5];
            Arrays.fill(g, 1);
            g[old] = 0;                 // isolate the leader alone
            c.net.partition(g);
            CompletableFuture<String> doomed = c.nodes[old].submit(put("k", "minority"));
            long end = System.currentTimeMillis() + 3000;
            while (c.nodes[old].role() == RaftNode.Role.LEADER && System.currentTimeMillis() < end) Thread.sleep(10);
            check(c.nodes[old].role() != RaftNode.Role.LEADER, "isolated leader did not step down (CheckQuorum)");
            check(doomed.isCompletedExceptionally() || !doomed.isDone(), "minority write was acknowledged");
            int nl = -1;
            end = System.currentTimeMillis() + 5000;
            while (nl < 0 && System.currentTimeMillis() < end) {
                for (RaftNode n : c.nodes) if (n.id() != old && n.role() == RaftNode.Role.LEADER) nl = n.id();
                Thread.sleep(10);
            }
            check(nl >= 0, "majority elected no leader");
            check("OK".equals(c.nodes[nl].submit(put("k", "majority")).get(5, TimeUnit.SECONDS)), "majority write failed");
            c.net.heal();
            c.awaitConverged(5000);
            check("majority".equals(c.read("k", 5000)), "minority write leaked");
            for (RaftNode n : c.nodes) check("majority".equals(n.stateCopy().get("k")), "replica diverged");
        }
    }

    static void fullRestart() throws Exception {
        try (Cluster c = new Cluster(3, RaftConfig.fastForTests())) {
            for (int i = 0; i < 300; i++) c.submit(put("p" + i, "v" + i), 5000);
            Map<String, String> before = c.nodes[c.awaitLeader(1000)].stateCopy();
            for (int i = 0; i < 3; i++) c.crash(i);
            for (int i = 0; i < 3; i++) c.restart(i);
            c.awaitLeader(5000);
            c.submit(put("x", "y"), 5000); // commits a new-term entry, which commits the recovered log too
            c.awaitConverged(5000);
            for (int i = 0; i < 300; i++) check(("v" + i).equals(c.read("p" + i, 5000)), "lost p" + i);
            check(c.nodes[0].stateCopy().entrySet().containsAll(before.entrySet()), "state lost after restart");
        }
    }

    static void snapshots() throws Exception {
        RaftConfig cfg = RaftConfig.fastForTests();
        cfg.snapshotThreshold = 300;
        try (Cluster c = new Cluster(3, cfg)) {
            int l = c.awaitLeader(5000);
            int lag = (l + 1) % 3;
            c.crash(lag);
            List<CompletableFuture<String>> fs = new ArrayList<>();
            for (int i = 0; i < 3000; i++) fs.add(c.nodes[l].submit(put("s" + (i % 50), "v" + i)));
            for (var f : fs) f.get(10, TimeUnit.SECONDS);
            long end = System.currentTimeMillis() + 3000; // snapshots are written in the background
            while (c.nodes[l].logSize() >= 1000 && System.currentTimeMillis() < end) Thread.sleep(10);
            check(c.nodes[l].statSnapshots > 0, "leader never snapshotted");
            check(c.nodes[l].logSize() < 1000, "log not compacted: " + c.nodes[l].logSize());
            c.restart(lag);
            c.awaitConverged(8000);
            check(c.nodes[lag].statSnapshotsInstalled > 0, "lagging node did not use InstallSnapshot");
            check(c.nodes[lag].stateCopy().equals(c.nodes[l].stateCopy()), "snapshot catch-up diverged");
        }
    }

    static void tornWal() throws Exception {
        try (Cluster c = new Cluster(3, RaftConfig.fastForTests())) {
            for (int i = 0; i < 100; i++) c.submit(put("t" + i, "v" + i), 5000);
            int l = c.awaitLeader(1000);
            int f = (l + 1) % 3;
            c.awaitConverged(5000);
            c.crash(f);
            Path wal;
            try (var segs = Files.list(c.root.resolve("n" + f))) {
                wal = segs.filter(p -> p.getFileName().toString().startsWith("wal-")).sorted().reduce((x, y) -> y).orElseThrow();
            }
            Files.write(wal, new byte[]{2, 0, 0, 0, 50, 1, 2, 3}, StandardOpenOption.APPEND); // half-written record
            c.restart(f);
            check(c.nodes[f].statTornBytes == 8, "torn tail not detected: " + c.nodes[f].statTornBytes);
            c.submit(put("z", "z"), 5000);
            c.awaitConverged(5000);
            check(c.nodes[f].stateCopy().equals(c.nodes[l].stateCopy()), "node with torn WAL diverged");
        }
    }

    static void exactlyOnce() throws Exception {
        try (Cluster c = new Cluster(3, RaftConfig.fastForTests())) {
            c.submit(new Command(Command.PUT, 7, 1, "ctr", "0", null), 5000);
            Command cas = new Command(Command.CAS, 7, 2, "ctr", "1", "0");
            check("true".equals(c.submit(cas, 5000)), "first CAS failed");
            check("true".equals(c.submit(cas, 5000)), "retry must return the cached result");
            check("1".equals(c.read("ctr", 5000)), "value wrong");
            // A different client doing the same CAS now correctly fails.
            check("false".equals(c.submit(new Command(Command.CAS, 8, 1, "ctr", "1", "0"), 5000)), "CAS semantics");
        }
    }

    static void noStaleReads() throws Exception {
        RaftConfig cfg = RaftConfig.fastForTests();
        cfg.checkQuorum = false; // make the old leader keep believing it leads, the worst case for reads
        try (Cluster c = new Cluster(5, cfg)) {
            int old = c.awaitLeader(5000);
            c.submit(put("r", "1"), 5000);
            int[] g = new int[5]; Arrays.fill(g, 1); g[old] = 0;
            c.net.partition(g);
            int nl = -1;
            long end = System.currentTimeMillis() + 5000;
            while (nl < 0 && System.currentTimeMillis() < end) {
                for (RaftNode n : c.nodes) if (n.id() != old && n.role() == RaftNode.Role.LEADER) nl = n.id();
                Thread.sleep(10);
            }
            check(nl >= 0, "no new leader");
            c.nodes[nl].submit(put("r", "2")).get(5, TimeUnit.SECONDS);
            check(c.nodes[old].role() == RaftNode.Role.LEADER, "precondition: old leader still thinks it leads");
            CompletableFuture<String> stale = c.nodes[old].read("r");
            try {
                String v = stale.get(1500, TimeUnit.MILLISECONDS);
                throw new AssertionError("stale leader served a read: " + v);
            } catch (TimeoutException expected) { /* ReadIndex could not reach a quorum: correct */ }
            check("2".equals(c.nodes[nl].read("r").get(5, TimeUnit.SECONDS)), "new leader read wrong");
        }
    }

    static void preVote() throws Exception {
        try (Cluster c = new Cluster(5, RaftConfig.fastForTests())) {
            int l = c.awaitLeader(5000);
            int f = (l + 1) % 5;
            long termBefore = c.nodes[l].term();
            int[] g = new int[5]; g[f] = 1;
            c.net.partition(g);
            Thread.sleep(2000); // isolated node keeps timing out; with PreVote its term must not climb
            check(c.nodes[f].term() == termBefore, "isolated node bumped its term to " + c.nodes[f].term());
            c.net.heal();
            Thread.sleep(500);
            check(c.awaitLeader(1000) == l && c.nodes[l].term() == termBefore, "rejoining node disrupted the leader");
        }
    }

    static void leaderTransfer() throws Exception {
        try (Cluster c = new Cluster(3, RaftConfig.fastForTests())) {
            int old = c.awaitLeader(5000);
            long term = c.nodes[old].term();
            int target = (old + 1) % 3;
            for (int i = 0; i < 300; i++) c.submit(put("t" + i, "v" + i), 5000);
            long t0 = System.nanoTime();
            c.nodes[old].transferLeadership(target).get(3, TimeUnit.SECONDS);
            long end = System.currentTimeMillis() + 3000;
            while (c.nodes[target].role() != RaftNode.Role.LEADER && System.currentTimeMillis() < end) Thread.sleep(1);
            System.out.printf("      (leadership moved %d -> %d in %.1f ms)%n", old, target, (System.nanoTime() - t0) / 1e6);
            check(c.nodes[target].role() == RaftNode.Role.LEADER, "target did not become leader");
            check(c.nodes[target].term() == term + 1, "transfer should take exactly one election");
            for (int i = 0; i < 300; i++) check(("v" + i).equals(c.read("t" + i, 5000)), "lost t" + i);
            check(c.nodes[target].statElections == 1, "target should have run one election");
        }
    }

    static void leaseReads() throws Exception {
        RaftConfig cfg = RaftConfig.fastForTests();
        cfg.leaseReads = true;
        cfg.checkQuorum = false; // worst case: the isolated leader keeps believing it leads
        try (Cluster c = new Cluster(5, cfg)) {
            int old = c.awaitLeader(5000);
            c.submit(put("r", "1"), 5000);
            Thread.sleep(100);
            for (int i = 0; i < 50; i++) check("1".equals(c.nodes[old].read("r").get(2, TimeUnit.SECONDS)), "lease read");
            check(c.nodes[old].statLeaseReads >= 40, "reads were not served from the lease: " + c.nodes[old].statLeaseReads);
            int[] g = new int[5]; Arrays.fill(g, 1); g[old] = 0;
            c.net.partition(g);
            int nl = -1;
            long end = System.currentTimeMillis() + 5000;
            while (nl < 0 && System.currentTimeMillis() < end) {
                for (RaftNode n : c.nodes) if (n.id() != old && n.role() == RaftNode.Role.LEADER) nl = n.id();
                Thread.sleep(5);
            }
            check(nl >= 0, "no new leader");
            c.nodes[nl].submit(put("r", "2")).get(5, TimeUnit.SECONDS);
            check(c.nodes[old].role() == RaftNode.Role.LEADER, "precondition: old leader still thinks it leads");
            try {
                String v = c.nodes[old].read("r").get(1000, TimeUnit.MILLISECONDS);
                throw new AssertionError("isolated leader served a read after its lease expired: " + v);
            } catch (TimeoutException expected) { /* lease expired -> fell back to ReadIndex, which cannot reach a quorum */ }
        }
    }

    static void conflictTruncation() throws Exception {
        try (Cluster c = new Cluster(5, RaftConfig.fastForTests())) {
            int old = c.awaitLeader(5000);
            c.submit(put("c", "committed"), 5000);
            int[] g = new int[5]; Arrays.fill(g, 1); g[old] = 0;
            c.net.partition(g);
            for (int i = 0; i < 50; i++) c.nodes[old].submit(put("c", "lost" + i)); // appended, never committed
            Thread.sleep(200);
            c.submit(put("c", "winner"), 8000);
            c.net.heal();
            c.awaitConverged(8000);
            for (RaftNode n : c.nodes) check("winner".equals(n.stateCopy().get("c")), "node " + n.id() + " kept lost entries");
        }
    }
}
