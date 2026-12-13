package raft;

import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;

/** An in-process cluster over the simulated network, with crash/restart support (restart replays the WAL). */
final class Cluster implements AutoCloseable {
    final int size;
    final int[] ids;
    final RaftConfig cfg;
    final InMemoryNetwork net = new InMemoryNetwork();
    final RaftNode[] nodes;
    final Path root;

    Cluster(int size, RaftConfig cfg) throws Exception {
        this.size = size;
        this.cfg = cfg;
        this.ids = new int[size];
        for (int i = 0; i < size; i++) ids[i] = i;
        this.nodes = new RaftNode[size];
        this.root = Files.createTempDirectory("raft-test");
        net.partition(new int[size]);
        for (int i = 0; i < size; i++) startNode(i);
    }

    void startNode(int i) throws Exception {
        RaftNode n = new RaftNode(i, ids, cfg, net.transportFor(i), root.resolve("n" + i));
        nodes[i] = n;
        net.register(n);
        n.start();
    }

    void crash(int i) { nodes[i].crash(); }

    void restart(int i) throws Exception { startNode(i); }

    /** Waits until exactly one running node believes it is leader of the highest term among running nodes. */
    int awaitLeader(long timeoutMs) throws InterruptedException {
        long end = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < end) {
            int leader = -1; long best = -1; int count = 0;
            for (RaftNode n : nodes) {
                if (!n.isRunning()) continue;
                if (n.role() == RaftNode.Role.LEADER) {
                    if (n.term() > best) { best = n.term(); leader = n.id(); count = 1; }
                    else if (n.term() == best) count++;
                }
            }
            if (leader >= 0 && count == 1) return leader;
            Thread.sleep(10);
        }
        throw new AssertionError("no leader within " + timeoutMs + " ms");
    }

    /** Submits through whichever node is leader, retrying until committed. */
    String submit(Command c, long timeoutMs) throws Exception {
        long end = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < end) {
            int l;
            try { l = awaitLeader(Math.max(1, end - System.currentTimeMillis())); }
            catch (AssertionError e) { break; }
            try { return nodes[l].submit(c).get(1000, TimeUnit.MILLISECONDS); }
            catch (ExecutionException | TimeoutException e) { Thread.sleep(20); }
        }
        throw new TimeoutException("submit timed out");
    }

    String read(String key, long timeoutMs) throws Exception {
        long end = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < end) {
            int l = awaitLeader(end - System.currentTimeMillis());
            try { return nodes[l].read(key).get(1000, TimeUnit.MILLISECONDS); }
            catch (ExecutionException | TimeoutException e) { Thread.sleep(20); }
        }
        throw new TimeoutException("read timed out");
    }

    /** Waits until all running nodes have applied up to the leader's commit index. */
    void awaitConverged(long timeoutMs) throws Exception {
        long end = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < end) {
            int l = awaitLeader(end - System.currentTimeMillis());
            long c = nodes[l].commitIndex();
            boolean ok = true;
            for (RaftNode n : nodes) if (n.isRunning() && n.lastApplied() < c) ok = false;
            if (ok) return;
            Thread.sleep(20);
        }
        throw new AssertionError("cluster did not converge");
    }

    @Override public void close() {
        for (RaftNode n : nodes) if (n != null && n.isRunning()) n.close();
        net.shutdown();
    }
}
