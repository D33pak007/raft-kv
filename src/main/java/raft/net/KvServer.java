package raft.net;

import raft.*;

import java.io.*;
import java.net.*;
import java.nio.file.Path;
import java.util.concurrent.*;

/**
 * One Raft replica as a standalone process. A single TCP port serves both peers (first byte 'P') and clients
 * (first byte 'C').
 *
 * Usage: KvServer &lt;id&gt; &lt;host:port,host:port,...&gt; &lt;dataDir&gt;
 * System properties: raft.fsync (default true), raft.snapshotThreshold, raft.electionMinMs/MaxMs, raft.heartbeatMs
 */
public final class KvServer implements AutoCloseable {
    private final RaftNode node;
    private final TcpTransport transport;
    private final ServerSocket server;
    private volatile boolean closed;

    public KvServer(int id, InetSocketAddress[] addrs, Path dataDir, RaftConfig cfg) throws IOException {
        int[] ids = new int[addrs.length];
        for (int i = 0; i < ids.length; i++) ids[i] = i;
        transport = new TcpTransport(id, addrs);
        node = new RaftNode(id, ids, cfg, transport, dataDir);
        server = new ServerSocket();
        server.setReuseAddress(true);
        server.bind(new InetSocketAddress(addrs[id].getPort()), 512);
        node.start();
        Thread t = new Thread(this::acceptLoop, "accept-" + id);
        t.setDaemon(true);
        t.start();
    }

    private void acceptLoop() {
        while (!closed) {
            try {
                Socket s = server.accept();
                s.setTcpNoDelay(true);
                Thread t = new Thread(() -> handle(s), "conn");
                t.setDaemon(true);
                t.start();
            } catch (IOException e) {
                if (closed) return;
            }
        }
    }

    private void handle(Socket s) {
        try (s) {
            DataInputStream in = new DataInputStream(new UnsyncStreams.In(s.getInputStream(), 1 << 16));
            byte hello = in.readByte();
            if (hello == TcpTransport.PEER_HELLO) {
                in.readInt(); // peer id (messages carry their own 'from')
                while (!closed) node.receive(Codec.read(in));
            } else if (hello == Proto.CLIENT_HELLO) {
                serveClient(s, in);
            }
        } catch (IOException ignored) {
            // connection closed
        }
    }

    private void serveClient(Socket s, DataInputStream in) throws IOException {
        Mailbox<Proto.Response> outQ = new Mailbox<>();
        DataOutputStream out = new DataOutputStream(new UnsyncStreams.Out(s.getOutputStream(), 1 << 16));
        Thread writer = new Thread(() -> {
            try {
                java.util.ArrayList<Proto.Response> batch = new java.util.ArrayList<>(4096);
                while (!Thread.currentThread().isInterrupted() && !s.isClosed()) {
                    if (outQ.drainTo(batch, 4096, 100_000_000L) == 0) continue;
                    for (Proto.Response r : batch) Proto.write(out, r);
                    batch.clear();
                    out.flush();
                }
            } catch (IOException ignored) {
                try { s.close(); } catch (IOException e) { /* ignore */ }
            }
        }, "client-writer");
        writer.setDaemon(true);
        writer.start();
        try {
            while (!closed) {
                Proto.Request r = Proto.readRequest(in);
                CompletableFuture<String> f = switch (r.op()) {
                    case Proto.OP_GET -> node.read(r.key());
                    case Proto.OP_PUT -> node.submit(new Command(Command.PUT, r.clientId(), r.seq(), r.key(), r.value(), null));
                    case Proto.OP_CAS -> node.submit(new Command(Command.CAS, r.clientId(), r.seq(), r.key(), r.value(), r.expected()));
                    case Proto.OP_DELETE -> node.submit(new Command(Command.DELETE, r.clientId(), r.seq(), r.key(), null, null));
                    case Proto.OP_STATUS -> CompletableFuture.completedFuture(status());
                    case Proto.OP_TRANSFER -> node.transferLeadership(Integer.parseInt(r.key())).thenApply(v -> "OK");
                    default -> CompletableFuture.failedFuture(new IllegalArgumentException("bad op " + r.op()));
                };
                f.whenComplete((v, ex) -> {
                    Throwable c = ex instanceof CompletionException ce ? ce.getCause() : ex;
                    if (c == null) outQ.offer(new Proto.Response(r.reqId(), Proto.ST_OK, node.leaderId(), v));
                    else if (c instanceof RaftNode.NotLeaderException nl)
                        outQ.offer(new Proto.Response(r.reqId(), Proto.ST_NOT_LEADER, nl.leaderHint, null));
                    else outQ.offer(new Proto.Response(r.reqId(), Proto.ST_ERROR, node.leaderId(), String.valueOf(c)));
                });
            }
        } finally {
            writer.interrupt();
        }
    }

    /** role,term,leader,commitIndex,lastApplied,walSyncs,recoveredEntries,recoveryMs,snapshots,logSize,tornBytes */
    private String status() {
        return node.role() + "," + node.term() + "," + node.leaderId() + "," + node.commitIndex() + ","
                + node.lastApplied() + "," + node.walSyncs() + "," + node.statRecoveredEntries + ","
                + node.statRecoveryMs + "," + node.statSnapshots + "," + node.logSize() + "," + node.statTornBytes + "," + node.statSnapshotMsTotal + "," + node.statLeaseReads + "," + node.statTransfers
                + "," + node.statMaxLoopUs + "," + node.statMaxLoopEvents + "," + node.statMaxLoopHandleUs + "," + node.statSlowLoops
                + "," + node.statElections + "," + node.statMaxSyncUs + "," + node.statMaxApplyUs + ","
                + node.statMaxSnapCaptureUs + "," + node.statMaxInstallUs + "," + node.statMaxLoopCpuUs;
    }

    @Override public void close() throws IOException {
        closed = true;
        server.close();
        node.close();
        transport.close();
    }

    public static InetSocketAddress[] parse(String list) {
        String[] parts = list.split(",");
        InetSocketAddress[] a = new InetSocketAddress[parts.length];
        for (int i = 0; i < parts.length; i++) {
            String[] hp = parts[i].split(":");
            a[i] = new InetSocketAddress(hp[0], Integer.parseInt(hp[1]));
        }
        return a;
    }

    public static void main(String[] args) throws Exception {
        int id = Integer.parseInt(args[0]);
        RaftConfig cfg = new RaftConfig();
        cfg.fsync = Boolean.parseBoolean(System.getProperty("raft.fsync", "true"));
        cfg.snapshotThreshold = Long.getLong("raft.snapshotThreshold", cfg.snapshotThreshold);
        cfg.electionMinMs = Long.getLong("raft.electionMinMs", cfg.electionMinMs);
        cfg.electionMaxMs = Long.getLong("raft.electionMaxMs", cfg.electionMaxMs);
        cfg.heartbeatMs = Long.getLong("raft.heartbeatMs", cfg.heartbeatMs);
        cfg.parallelLeaderAppend = Boolean.parseBoolean(System.getProperty("raft.parallelAppend", "true"));
        cfg.leaseReads = Boolean.parseBoolean(System.getProperty("raft.leaseReads", "false"));
        cfg.preVote = Boolean.parseBoolean(System.getProperty("raft.preVote", "true"));
        cfg.checkQuorum = Boolean.parseBoolean(System.getProperty("raft.checkQuorum", "true"));
        KvServer s = new KvServer(id, parse(args[1]), Path.of(args[2]), cfg);
        System.out.println("READY node=" + id + " recoveredEntries=" + s.node.statRecoveredEntries
                + " recoveryMs=" + s.node.statRecoveryMs);
        System.out.flush();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> { try { s.close(); } catch (IOException ignored) {} }));
        new CountDownLatch(1).await();
    }
}
