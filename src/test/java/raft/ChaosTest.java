package raft;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;

/**
 * Jepsen-style randomized test: concurrent clients do writes, reads and CAS on a few hot keys while a nemesis
 * injects network partitions, node crashes/restarts (WAL recovery), message loss and delay. Afterwards every key's
 * history is checked for linearizability and all replicas must hold identical state.
 *
 * Usage: ChaosTest [seconds] [seed]
 */
public final class ChaosTest {
    public static void main(String[] args) throws Exception {
        int seconds = args.length > 0 ? Integer.parseInt(args[0]) : 30;
        long seed = args.length > 1 ? Long.parseLong(args[1]) : System.nanoTime();
        Linearizability.selfTest();
        System.out.println("checker self-test passed; seed=" + seed + " duration=" + seconds + "s");
        Result r = run(seconds, seed);
        System.out.println(r);
        System.exit(r.ok ? 0 : 1);
    }

    record Result(boolean ok, int ops, int writes, int reads, int cas, int nemesisEvents, int crashes,
                  int partitions, long elections, long snapshots, long installs, long msgsSent, long msgsDropped,
                  String failure) {
        @Override public String toString() {
            return String.format("%s | ops=%d (writes=%d reads=%d cas=%d) nemesis=%d (crashes=%d partitions=%d) "
                            + "elections=%d snapshots=%d installSnapshot=%d msgs=%d dropped=%d%s",
                    ok ? "LINEARIZABLE + CONVERGED" : "FAILED", ops, writes, reads, cas, nemesisEvents, crashes,
                    partitions, elections, snapshots, installs, msgsSent, msgsDropped,
                    failure == null ? "" : " :: " + failure);
        }
    }

    static Result run(int seconds, long seed) throws Exception {
        RaftConfig cfg = RaftConfig.fastForTests();
        cfg.snapshotThreshold = 400;
        cfg.checkQuorum = Boolean.parseBoolean(System.getProperty("chaos.checkQuorum", "true"));
        cfg.leaseReads = Boolean.parseBoolean(System.getProperty("chaos.leaseReads", "false"));
        int keys = 4, clients = 6;
        Random rnd = new Random(seed);
        try (Cluster c = new Cluster(5, cfg)) {
            c.net.setDropRate(0.03);
            c.net.setDelay(0, 15);
            c.awaitLeader(5000);
            List<List<Linearizability.Op>> hist = new ArrayList<>();
            for (int k = 0; k < keys; k++) hist.add(Collections.synchronizedList(new ArrayList<>()));
            AtomicBoolean stop = new AtomicBoolean();
            AtomicLong elections = new AtomicLong();
            List<Thread> threads = new ArrayList<>();

            for (int ci = 0; ci < clients; ci++) {
                final int cid = ci + 1;
                final Random r = new Random(seed * 31 + cid);
                Thread t = new Thread(() -> {
                    long seq = 0; int target = 0; String lastSeen = null;
                    while (!stop.get()) {
                        int k = r.nextInt(keys);
                        String key = "key" + k;
                        int roll = r.nextInt(10);
                        Linearizability.Type type = roll < 4 ? Linearizability.Type.WRITE
                                : roll < 8 ? Linearizability.Type.READ : Linearizability.Type.CAS;
                        String val = cid + "-" + seq;
                        String expected = lastSeen;
                        Command cmd = switch (type) {
                            case WRITE -> new Command(Command.PUT, cid, ++seq, key, val, null);
                            case CAS -> new Command(Command.CAS, cid, ++seq, key, val, expected);
                            case READ -> null;
                        };
                        long invoke = System.nanoTime();
                        String result;
                        while (true) { // retry until a definite answer (same seq => exactly-once)
                            RaftNode n = c.nodes[target];
                            try {
                                CompletableFuture<String> f = cmd == null ? n.read(key) : n.submit(cmd);
                                result = f.get(400, TimeUnit.MILLISECONDS);
                                break;
                            } catch (ExecutionException e) {
                                if (e.getCause() instanceof RaftNode.NotLeaderException nl && nl.leaderHint >= 0)
                                    target = nl.leaderHint;
                                else target = r.nextInt(c.size);
                            } catch (Exception e) {
                                target = r.nextInt(c.size);
                            }
                            try { Thread.sleep(5); } catch (InterruptedException ie) { return; }
                        }
                        long complete = System.nanoTime();
                        if (type == Linearizability.Type.READ) lastSeen = result;
                        hist.get(k).add(new Linearizability.Op(cid, type, cmd == null ? null : val, expected,
                                result, invoke, complete));
                        try { Thread.sleep(r.nextInt(8)); } catch (InterruptedException ie) { return; }
                    }
                }, "client-" + cid);
                threads.add(t);
                t.start();
            }

            int events = 0, crashes = 0, partitions = 0, transfers = 0;
            Set<Integer> down = new HashSet<>();
            long end = System.currentTimeMillis() + seconds * 1000L;
            while (System.currentTimeMillis() < end) {
                Thread.sleep(400 + rnd.nextInt(600));
                events++;
                int action = rnd.nextInt(6);
                if (action == 0) { // random split, majority side may or may not hold the leader
                    int[] g = new int[5];
                    for (int i = 0; i < 5; i++) g[i] = rnd.nextBoolean() ? 1 : 0;
                    c.net.partition(g); partitions++;
                } else if (action == 1) { // isolate the current leader
                    int l = -1;
                    for (RaftNode n : c.nodes) if (n.isRunning() && n.role() == RaftNode.Role.LEADER) l = n.id();
                    if (l >= 0) { int[] g = new int[5]; g[l] = 1; c.net.partition(g); partitions++; }
                } else if (action == 2 && down.size() < 2) { // crash a node (keep a quorum possible)
                    int v = rnd.nextInt(5);
                    if (!down.contains(v)) { c.crash(v); down.add(v); crashes++; }
                } else if (action == 3 && !down.isEmpty()) { // restart: recovers from WAL
                    int v = down.iterator().next();
                    c.restart(v); down.remove(v);
                } else if (action == 5) { // planned leadership transfer to a random other node
                    for (RaftNode n : c.nodes) if (n.isRunning() && n.role() == RaftNode.Role.LEADER) {
                        n.transferLeadership((n.id() + 1 + rnd.nextInt(4)) % 5); transfers++; break;
                    }
                } else {
                    c.net.heal();
                }
            }
            // Heal everything and let in-flight operations finish with definite results.
            c.net.heal();
            for (int v : down) c.restart(v);
            c.net.setDropRate(0);
            Thread.sleep(1500);
            stop.set(true);
            for (Thread t : threads) t.join(20000);
            c.submit(new Command(Command.NOOP, 0, 0, "", null, null), 5000);
            c.awaitConverged(10000);

            String failure = null;
            if (!RaftNode.SafetyViolation.all().isEmpty()) failure = "safety: " + RaftNode.SafetyViolation.all();
            int total = 0, w = 0, rd = 0, cs = 0;
            for (int k = 0; k < keys && failure == null; k++) {
                List<Linearizability.Op> h = new ArrayList<>(hist.get(k));
                for (var o : h) {
                    total++;
                    switch (o.type()) { case WRITE -> w++; case READ -> rd++; case CAS -> cs++; }
                }
                String err = Linearizability.check(h, null);
                if (err != null) failure = "key" + k + ": " + err;
            }
            Map<String, String> ref = c.nodes[0].stateCopy();
            for (RaftNode n : c.nodes) if (failure == null && !ref.equals(n.stateCopy())) failure = "replica " + n.id() + " diverged";
            long el = 0, sn = 0, is = 0, lr = 0;
            for (RaftNode n : c.nodes) { el += n.statElections; sn += n.statSnapshots; is += n.statSnapshotsInstalled; lr += n.statLeaseReads; }
            System.out.printf("transfers=%d leaseReads=%d%n", transfers, lr);
            return new Result(failure == null, total, w, rd, cs, events, crashes, partitions, el, sn, is,
                    c.net.sent.get(), c.net.dropped.get(), failure);
        }
    }
}
