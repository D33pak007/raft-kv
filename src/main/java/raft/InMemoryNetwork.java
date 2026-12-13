package raft;

import java.util.Arrays;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.*;

/**
 * Simulated network for tests: random delay, message loss, and network partitions.
 * Every message is round-tripped through the binary Codec, so tests also exercise serialization.
 */
public final class InMemoryNetwork {
    private final Map<Integer, RaftNode> nodes = new ConcurrentHashMap<>();
    private final ScheduledExecutorService sched = Executors.newScheduledThreadPool(2, r -> {
        Thread t = new Thread(r, "net"); t.setDaemon(true); return t;
    });
    private final Random rnd = new Random(42);
    private volatile double dropRate = 0;
    private volatile int minDelayMs = 0, maxDelayMs = 2;
    private volatile int[] group = new int[0]; // partition id per node; messages flow only within a group
    public final java.util.concurrent.atomic.AtomicLong sent = new java.util.concurrent.atomic.AtomicLong(),
            dropped = new java.util.concurrent.atomic.AtomicLong();

    public void register(RaftNode n) { nodes.put(n.id(), n); }

    public Transport transportFor(int from) {
        return (to, m) -> deliver(from, to, m);
    }

    private void deliver(int from, int to, Msg m) {
        sent.incrementAndGet();
        int[] g = group;
        if (g.length > Math.max(from, to) && g[from] != g[to]) { dropped.incrementAndGet(); return; }
        double r; int d;
        synchronized (rnd) { r = rnd.nextDouble(); d = minDelayMs + rnd.nextInt(Math.max(1, maxDelayMs - minDelayMs + 1)); }
        if (r < dropRate) { dropped.incrementAndGet(); return; }
        byte[] wire = Codec.encode(m);
        sched.schedule(() -> {
            RaftNode n = nodes.get(to);
            if (n != null && n.isRunning()) n.receive(Codec.decode(wire));
        }, d, TimeUnit.MILLISECONDS);
    }

    public void setDropRate(double r) { dropRate = r; }
    public void setDelay(int min, int max) { minDelayMs = min; maxDelayMs = max; }

    /** partition(new int[]{0,0,1,1,1}) splits nodes {0,1} from {2,3,4}. */
    public void partition(int[] groups) { group = groups.clone(); }
    public void heal() { int[] g = new int[group.length]; Arrays.fill(g, 0); group = g; }

    public void shutdown() { sched.shutdownNow(); }
}
