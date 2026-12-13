package raft.bench;

import raft.net.KvClient;
import raft.net.KvServer;
import raft.net.Proto;

import java.io.*;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;

/**
 * End-to-end benchmarks against real replica processes talking TCP on localhost. A "kill" is SIGKILL
 * (Process.destroyForcibly), so nothing gets a chance to flush or shut down cleanly.
 *
 *   Bench fsync
 *   Bench throughput &lt;nodes&gt; &lt;ops&gt; &lt;valueBytes&gt; &lt;clients&gt; &lt;window&gt; &lt;keyspace&gt; &lt;readPercent&gt;
 *   Bench failover &lt;kills&gt; &lt;writers&gt;
 *   Bench recovery &lt;entries&gt; &lt;snapshotThreshold&gt;
 */
public final class Bench {
    static final int BASE_PORT = 17100;

    public static void main(String[] args) throws Exception {
        switch (args[0]) {
            case "fsync" -> fsyncProbe();
            case "throughput" -> throughput(i(args[1]), i(args[2]), i(args[3]), i(args[4]), i(args[5]), i(args[6]), i(args[7]));
            case "failover" -> failover(i(args[1]), i(args[2]), false);
            case "transfer" -> failover(i(args[1]), i(args[2]), true);
            case "recovery" -> recovery(i(args[1]), Long.parseLong(args[2]));
            default -> throw new IllegalArgumentException(args[0]);
        }
        System.exit(0);
    }

    static int i(String s) { return Integer.parseInt(s.replace("_", "")); }

    // ------------------------------------------------------------------------------------------ cluster control

    static final class Procs implements AutoCloseable {
        final int n;
        final Path root;
        final String addrs;
        final InetSocketAddress[] sock;
        final Process[] procs;
        final String[] ready;
        final List<String> props;
        final String xmx;
        final KvClient[] conns;

        Procs(int n, List<String> props, String xmx) throws Exception {
            this.n = n; this.props = props; this.xmx = xmx;
            root = Files.createTempDirectory("raft-bench");
            StringBuilder sb = new StringBuilder();
            for (int i = 0; i < n; i++) sb.append(i == 0 ? "" : ",").append("127.0.0.1:").append(BASE_PORT + i);
            addrs = sb.toString();
            sock = KvServer.parse(addrs);
            procs = new Process[n];
            ready = new String[n];
            conns = new KvClient[n];
            for (int i = 0; i < n; i++) start(i);
        }

        void start(int i) throws Exception {
            List<String> cmd = new ArrayList<>(List.of("java", "-Xmx" + xmx));
            cmd.addAll(List.of(System.getProperty("bench.gc", "-XX:+UseG1GC").split("\\s+")));
            String extra = System.getProperty("bench.serverOpts", "").trim();
            if (!extra.isEmpty()) cmd.addAll(List.of(extra.split("\\s+")));
            cmd.addAll(props);
            cmd.addAll(List.of("-cp", System.getProperty("java.class.path"), "raft.net.KvServer",
                    String.valueOf(i), addrs, root.resolve("n" + i).toString()));
            ProcessBuilder pb = new ProcessBuilder(cmd);
            pb.redirectError(root.resolve("n" + i + ".err").toFile());
            Process p = pb.start();
            BufferedReader r = new BufferedReader(new InputStreamReader(p.getInputStream()));
            String line;
            while ((line = r.readLine()) != null && !line.startsWith("READY")) { }
            if (line == null) throw new IllegalStateException("node " + i + " died: " + Files.readString(root.resolve("n" + i + ".err")));
            ready[i] = line;
            procs[i] = p;
            conns[i] = null;
        }

        void kill(int i) throws InterruptedException {
            procs[i].destroyForcibly(); // SIGKILL
            procs[i].waitFor();
            KvClient c = conns[i];
            if (c != null) c.close();
            conns[i] = null;
        }

        synchronized KvClient conn(int i) throws IOException {
            KvClient c = conns[i];
            if (c == null || c.isDead()) { c = new KvClient(i, sock[i]); conns[i] = c; }
            return c;
        }

        String[] status(int i) {
            try { return conn(i).status(300); } catch (Exception e) { return null; }
        }

        int awaitLeader(long timeoutMs) throws InterruptedException {
            long end = System.currentTimeMillis() + timeoutMs;
            while (System.currentTimeMillis() < end) {
                int best = -1; long bestTerm = -1;
                for (int i = 0; i < n; i++) {
                    if (procs[i] == null || !procs[i].isAlive()) continue;
                    String[] s = status(i);
                    if (s != null && s[0].equals("LEADER") && Long.parseLong(s[1]) > bestTerm) { best = i; bestTerm = Long.parseLong(s[1]); }
                }
                if (best >= 0) return best;
                Thread.sleep(10);
            }
            throw new IllegalStateException("no leader");
        }

        long dirBytes(int i) throws IOException {
            try (var s = Files.walk(root.resolve("n" + i))) {
                return s.filter(Files::isRegularFile).mapToLong(p -> p.toFile().length()).sum();
            }
        }

        @Override public void close() throws Exception {
            for (int i = 0; i < n; i++) if (procs[i] != null) procs[i].destroy(); // SIGTERM: lets profilers dump
            for (int i = 0; i < n; i++) if (procs[i] != null && !procs[i].waitFor(10, TimeUnit.SECONDS)) {
                procs[i].destroyForcibly(); procs[i].waitFor();
            }
            try (var s = Files.walk(root)) { s.sorted(Comparator.reverseOrder()).forEach(p -> p.toFile().delete()); }
        }
    }

    // ------------------------------------------------------------------------------------------ fsync probe

    static void fsyncProbe() throws IOException {
        Path f = Files.createTempFile("fsync", ".bin");
        long[] lat = new long[2000];
        try (FileChannel ch = FileChannel.open(f, StandardOpenOption.WRITE)) {
            ByteBuffer b = ByteBuffer.allocate(4096);
            for (int i = 0; i < lat.length; i++) {
                b.clear();
                ch.write(b);
                long t0 = System.nanoTime();
                ch.force(false);
                lat[i] = (System.nanoTime() - t0) / 1000;
            }
        }
        Files.delete(f);
        Arrays.sort(lat);
        System.out.printf("fsync (4 KiB append + force): p50=%dus p99=%dus max=%dus%n", lat[lat.length / 2],
                lat[lat.length * 99 / 100], lat[lat.length - 1]);
    }

    // ------------------------------------------------------------------------------------------ throughput

    static void throughput(int nodes, int ops, int valueBytes, int clients, int window, int keyspace, int readPct)
            throws Exception {
        String xmx = nodes <= 3 ? "1200m" : "850m";
        try (Procs c = new Procs(nodes, List.of(), xmx)) {
            int leader = c.awaitLeader(10_000);
            Thread.sleep(500);
            System.out.printf("cluster=%d nodes, leader=%d, ops=%,d, value=%dB, clients=%d x window %d, keyspace=%,d, reads=%d%%%n",
                    nodes, leader, ops, valueBytes, clients, window, keyspace, readPct);
            if (readPct > 0) { // preload so reads hit existing keys
                Result pre = load(c, leader, keyspace, valueBytes, clients, window, keyspace, 0, true);
                System.out.println("  preload  " + pre);
            }
            String[] st0 = c.status(leader);
            long syncs0 = Long.parseLong(st0[5]), term0 = Long.parseLong(st0[1]);
            Result r = load(c, leader, ops, valueBytes, clients, window, keyspace, readPct, false);
            String[] st1 = c.status(leader);
            long syncs1 = Long.parseLong(st1[5]);
            System.out.println("  RESULT   " + r);
            System.out.printf("  leader stable: %s (term %d -> %s, role now %s)%n",
                    st1[0].equals("LEADER") && Long.parseLong(st1[1]) == term0, term0, st1[1], st1[0]);
            if (r.writes > 0)
                System.out.printf("  leader fsyncs=%,d -> %.1f writes per fsync (group commit)%n", syncs1 - syncs0,
                        (double) r.writes / Math.max(1, syncs1 - syncs0));
            for (int i = 0; i < nodes; i++) {
                String[] s = c.status(i);
                System.out.printf("  node %d: role=%s commit=%s applied=%s snapshots=%s (%s ms in background) log=%s disk=%,d bytes%n",
                        i, s[0], s[3], s[4], s[8], s.length > 11 ? s[11] : "?", s[9], c.dirBytes(i));
                if (s.length > 18)
                    System.out.printf("          leaseReads=%s elections=%s | worst loop iteration %,d us (%s events, %,d us handling) | iterations >20ms: %s%n",
                            s[12], s[18], Long.parseLong(s[14]), s[15], Long.parseLong(s[16]), s[17]);
                if (s.length > 22)
                    System.out.printf("          worst phases: fsync %,d us | apply %,d us | snapshot capture %,d us | snapshot install %,d us | worst iteration used %s us of CPU%n",
                            Long.parseLong(s[19]), Long.parseLong(s[20]), Long.parseLong(s[21]), Long.parseLong(s[22]), s.length > 23 ? s[23] : "?");
            }
        }
    }

    record Result(long ops, long writes, long errors, double seconds, long p50, long p90, long p99, long p999, long max) {
        @Override public String toString() {
            return String.format("ops=%,d in %.2fs = %,.0f ops/s | latency us p50=%,d p90=%,d p99=%,d p99.9=%,d max=%,d | errors=%d",
                    ops, seconds, ops / seconds, p50, p90, p99, p999, max, errors);
        }
    }

    static final AtomicLong CLIENT_IDS = new AtomicLong(ThreadLocalRandom.current().nextInt(1 << 20) << 20);

    /** Closed-loop load: each client connection keeps `window` requests in flight against the leader. */
    static Result load(Procs c, int leader, int ops, int valueBytes, int clients, int window, int keyspace,
                       int readPct, boolean sequentialKeys) throws Exception {
        long[][] lat = new long[clients][];
        AtomicLong errors = new AtomicLong(), writes = new AtomicLong();
        Thread[] th = new Thread[clients];
        CountDownLatch go = new CountDownLatch(1);
        int per = ops / clients;
        char[] fill = new char[valueBytes];
        for (int k = 0; k < valueBytes; k++) fill[k] = (char) ('a' + k % 26);
        String base = new String(fill);
        for (int ci = 0; ci < clients; ci++) {
            final int cidx = ci;
            final long clientId = CLIENT_IDS.incrementAndGet();
            final KvClient conn = new KvClient(leader, c.sock[leader]);
            lat[ci] = new long[per];
            th[ci] = new Thread(() -> {
                Semaphore sem = new Semaphore(window);
                SplittableRandom rnd = new SplittableRandom(clientId);
                long[] l = lat[cidx];
                try {
                    go.await();
                    for (int k = 0; k < per; k++) {
                        sem.acquire();
                        final int slot = k;
                        long t0 = System.nanoTime();
                        int keyNo = sequentialKeys ? cidx * per + k : rnd.nextInt(keyspace);
                        String key = "user" + keyNo;
                        CompletableFuture<Proto.Response> f;
                        if (rnd.nextInt(100) < readPct) {
                            f = conn.call(Proto.OP_GET, 0, 0, key, null, null);
                        } else {
                            writes.incrementAndGet();
                            String v = Long.toString(k) + base.substring(Long.toString(k).length());
                            f = conn.call(Proto.OP_PUT, clientId, k + 1, key, v, null);
                        }
                        f.whenComplete((r, ex) -> {
                            l[slot] = (System.nanoTime() - t0) / 1000;
                            if (ex != null || r.status() != Proto.ST_OK) errors.incrementAndGet();
                            sem.release();
                        });
                    }
                    sem.acquire(window);
                } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                conn.close();
            });
            th[ci].start();
        }
        long t0 = System.nanoTime();
        go.countDown();
        for (Thread t : th) t.join();
        double secs = (System.nanoTime() - t0) / 1e9;
        long[] all = new long[per * clients];
        for (int ci = 0; ci < clients; ci++) System.arraycopy(lat[ci], 0, all, ci * per, per);
        Arrays.sort(all);
        int n = all.length;
        return new Result(n, writes.get(), errors.get(), secs, all[n / 2], all[(int) (n * 0.90)], all[(int) (n * 0.99)],
                all[(int) (n * 0.999)], all[n - 1]);
    }

    // ------------------------------------------------------------------------------------------ failover

    /**
     * Writers continuously PUT unique keys with retries (same clientId/seq, so a retry can never apply twice).
     * The leader is SIGKILLed `kills` times. For each kill we measure the time until the first write is
     * acknowledged by a DIFFERENT node. At the end every acknowledged key is read back: none may be missing.
     */
    static void failover(int kills, int writers, boolean planned) throws Exception {
        try (Procs c = new Procs(3, List.of(), "1000m")) {
            c.awaitLeader(10_000);
            AtomicInteger leaderHint = new AtomicInteger(c.awaitLeader(1000));
            AtomicBoolean stop = new AtomicBoolean();
            ConcurrentLinkedQueue<long[]> acks = new ConcurrentLinkedQueue<>(); // {nanoTime, nodeId}
            ConcurrentHashMap<String, String> acked = new ConcurrentHashMap<>();
            AtomicLong retries = new AtomicLong();
            Thread[] th = new Thread[writers];
            for (int w = 0; w < writers; w++) {
                final long clientId = CLIENT_IDS.incrementAndGet();
                th[w] = new Thread(() -> {
                    long seq = 0;
                    while (!stop.get()) {
                        seq++;
                        String key = "fo-" + clientId + "-" + seq, val = "v" + seq;
                        while (true) {
                            int target = leaderHint.get();
                            try {
                                Proto.Response r = c.conn(target).call(Proto.OP_PUT, clientId, seq, key, val, null)
                                        .get(1000, TimeUnit.MILLISECONDS);
                                if (r.status() == Proto.ST_OK) {
                                    acks.add(new long[]{System.nanoTime(), target});
                                    acked.put(key, val);
                                    break;
                                }
                                if (r.status() == Proto.ST_NOT_LEADER && r.leaderHint() >= 0) leaderHint.set(r.leaderHint());
                                else leaderHint.compareAndSet(target, (target + 1) % c.n);
                            } catch (Exception e) {
                                leaderHint.compareAndSet(target, (target + 1) % c.n);
                            }
                            retries.incrementAndGet();
                            try { Thread.sleep(5); } catch (InterruptedException ie) { return; }
                        }
                    }
                });
                th[w].start();
            }
            Thread.sleep(2000);
            List<long[]> killsAt = new ArrayList<>();
            for (int k = 0; k < kills; k++) {
                int victim = c.awaitLeader(5000);
                long tk = System.nanoTime();
                if (planned) {
                    int target = (victim + 1) % c.n;
                    Proto.Response r = c.conn(victim).call(Proto.OP_TRANSFER, 0, 0, String.valueOf(target), null, null)
                            .get(5, TimeUnit.SECONDS);
                    killsAt.add(new long[]{tk, victim});
                    System.out.printf("  transfer %d: leader %d -> %d, admin call returned %s after %.1f ms%n", k + 1, victim,
                            target, r.status() == Proto.ST_OK ? "OK" : "status " + r.status(), (System.nanoTime() - tk) / 1e6);
                    Thread.sleep(3000);
                    continue;
                }
                c.kill(victim);
                killsAt.add(new long[]{tk, victim});
                Thread.sleep(2500);
                long tr = System.nanoTime();
                c.start(victim); // restart from its WAL while traffic continues
                System.out.printf("  kill %d: SIGKILL leader node %d, restarted in %.0f ms (%s)%n", k + 1, victim,
                        (System.nanoTime() - tr) / 1e6, c.ready[victim]);
                Thread.sleep(2500);
            }
            stop.set(true);
            for (Thread t : th) t.join(5000);
            List<long[]> ackList = new ArrayList<>(acks);
            ackList.sort(Comparator.comparingLong(a -> a[0]));
            long[] gaps = new long[killsAt.size()], gapsUs = new long[killsAt.size()];
            for (int k = 0; k < killsAt.size(); k++) {
                long tk = killsAt.get(k)[0], victim = killsAt.get(k)[1];
                for (long[] a : ackList) if (a[0] > tk && a[1] != victim) { gaps[k] = (a[0] - tk) / 1_000_000; gapsUs[k] = (a[0] - tk) / 1000; break; }
            }
            // Verify: every acknowledged write must be readable (linearizable GET through the leader).
            int leader = c.awaitLeader(5000);
            KvClient conn = c.conn(leader);
            List<CompletableFuture<Proto.Response>> fs = new ArrayList<>();
            List<String> keys = new ArrayList<>(acked.keySet());
            long missing = 0, wrong = 0;
            for (int i = 0; i < keys.size(); i++) {
                fs.add(conn.call(Proto.OP_GET, 0, 0, keys.get(i), null, null));
                if (fs.size() == 2000 || i == keys.size() - 1) {
                    for (int j = 0; j < fs.size(); j++) {
                        String want = acked.get(keys.get(i - fs.size() + 1 + j));
                        String got = fs.get(j).get(10, TimeUnit.SECONDS).result();
                        if (got == null) missing++; else if (!got.equals(want)) wrong++;
                    }
                    fs.clear();
                }
            }
            long[] sortedUs = gapsUs.clone(); Arrays.sort(sortedUs);
            System.out.printf("  RESULT   unavailability (us): %s | median=%,d us%n", Arrays.toString(gapsUs), sortedUs[sortedUs.length / 2]);
            long[] sorted = gaps.clone();
            Arrays.sort(sorted);
            System.out.printf("  RESULT   %d %s | write unavailability ms: %s | median=%d max=%d%n", kills,
                    planned ? "planned leader transfers" : "leader SIGKILLs",
                    Arrays.toString(gaps), sorted[sorted.length / 2], sorted[sorted.length - 1]);
            System.out.printf("  RESULT   acknowledged writes=%,d, verified by read-back: missing=%d wrong=%d, client retries=%,d%n",
                    acked.size(), missing, wrong, retries.get());
        }
    }

    // ------------------------------------------------------------------------------------------ recovery

    /** Load `entries` writes, SIGKILL a follower, restart it and report WAL/snapshot recovery time. */
    static void recovery(int entries, long snapshotThreshold) throws Exception {
        try (Procs c = new Procs(3, List.of("-Draft.snapshotThreshold=" + snapshotThreshold), "1200m")) {
            int leader = c.awaitLeader(10_000);
            Result r = load(c, leader, entries, 100, 8, 64, entries, 0, true);
            System.out.println("  load     " + r);
            int f = (leader + 1) % 3;
            long commit = Long.parseLong(c.status(leader)[3]);
            long disk = c.dirBytes(f);
            c.kill(f);
            long t0 = System.nanoTime();
            c.start(f);
            double startMs = (System.nanoTime() - t0) / 1e6;
            System.out.printf("  RESULT   snapshotThreshold=%,d: follower SIGKILLed with %,d bytes on disk; %s; process start->ready %.0f ms%n",
                    snapshotThreshold, disk, c.ready[f], startMs);
            long end = System.currentTimeMillis() + 30_000;
            while (System.currentTimeMillis() < end) {
                String[] s = c.status(f);
                if (s != null && Long.parseLong(s[4]) >= commit) break;
                Thread.sleep(20);
            }
            System.out.printf("  RESULT   restarted follower applied up to leader commit %,d after %.0f ms total%n",
                    commit, (System.nanoTime() - t0) / 1e6);
        }
    }
}
