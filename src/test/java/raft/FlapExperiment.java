package raft;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;

/**
 * Ablation: what do PreVote and CheckQuorum each buy you when one follower's network keeps flapping?
 *
 * 5 replicas (in-process network, no message loss) and 4 writer threads keep writing. One follower is
 * isolated for 1 s and reconnected for 1 s, `flaps` times. For each of the 4 combinations we measure leader
 * disruptions, term inflation and write unavailability.
 *
 * Usage: FlapExperiment [flaps] [seed]
 */
public final class FlapExperiment {
    public static void main(String[] args) throws Exception {
        int flaps = args.length > 0 ? Integer.parseInt(args[0]) : 10;
        long seed = args.length > 1 ? Long.parseLong(args[1]) : 1;
        System.out.printf("%-9s %-12s | %8s %9s %10s %12s %14s%n", "PreVote", "CheckQuorum", "leaders", "termGain",
                "writes", "maxGap(ms)", "gaps>100ms(ms)");
        for (boolean pv : new boolean[]{false, true})
            for (boolean cq : new boolean[]{false, true}) run(pv, cq, flaps, seed);
        System.exit(0);
    }

    static void run(boolean preVote, boolean checkQuorum, int flaps, long seed) throws Exception {
        RaftConfig cfg = RaftConfig.fastForTests();
        cfg.preVote = preVote;
        cfg.checkQuorum = checkQuorum;
        cfg.snapshotThreshold = 1_000_000;
        try (Cluster c = new Cluster(5, cfg)) {
            int leader0 = c.awaitLeader(5000);
            Thread.sleep(300);
            long term0 = c.nodes[leader0].term();
            AtomicBoolean stop = new AtomicBoolean();
            ConcurrentLinkedQueue<Long> acks = new ConcurrentLinkedQueue<>();
            Set<String> leaders = ConcurrentHashMap.newKeySet(); // distinct (term, leader) pairs observed
            List<Thread> ws = new ArrayList<>();
            for (int w = 0; w < 4; w++) {
                final long cid = 100 + w;
                Thread t = new Thread(() -> {
                    long seq = 0; int target = leader0;
                    Random r = new Random(seed + cid);
                    while (!stop.get()) {
                        seq++;
                        Command cmd = new Command(Command.PUT, cid, seq, "k" + (seq % 100), "v" + seq, null);
                        while (!stop.get()) {
                            try {
                                c.nodes[target].submit(cmd).get(300, TimeUnit.MILLISECONDS);
                                acks.add(System.nanoTime());
                                break;
                            } catch (ExecutionException e) {
                                if (e.getCause() instanceof RaftNode.NotLeaderException nl && nl.leaderHint >= 0) target = nl.leaderHint;
                                else target = r.nextInt(5);
                            } catch (Exception e) { target = r.nextInt(5); }
                        }
                    }
                });
                ws.add(t); t.start();
            }
            Thread watcher = new Thread(() -> {
                while (!stop.get()) {
                    for (RaftNode n : c.nodes) if (n.role() == RaftNode.Role.LEADER) leaders.add(n.term() + ":" + n.id());
                    try { Thread.sleep(2); } catch (InterruptedException e) { return; }
                }
            });
            watcher.start();
            int victim = (leader0 + 1) % 5;
            long t0 = System.nanoTime();
            for (int f = 0; f < flaps; f++) {
                int[] g = new int[5]; g[victim] = 1;
                c.net.partition(g);
                Thread.sleep(1000);
                c.net.heal();
                Thread.sleep(1000);
            }
            stop.set(true);
            for (Thread t : ws) t.join(2000);
            watcher.join(1000);
            long t1 = System.nanoTime();
            List<Long> a = new ArrayList<>(acks);
            Collections.sort(a);
            long prev = t0, maxGap = 0, bigGaps = 0;
            for (long x : a) {
                if (x < t0) continue;
                long gap = x - prev;
                maxGap = Math.max(maxGap, gap);
                if (gap > 100_000_000L) bigGaps += gap;
                prev = x;
            }
            long maxTerm = 0;
            for (RaftNode n : c.nodes) maxTerm = Math.max(maxTerm, n.term());
            System.out.printf("%-9s %-12s | %8d %9d %10d %12d %14d%n", preVote ? "on" : "off", checkQuorum ? "on" : "off",
                    leaders.size(), maxTerm - term0, a.size(), maxGap / 1_000_000, bigGaps / 1_000_000);
            if (t1 - t0 < 0) throw new IllegalStateException();
        }
    }
}
