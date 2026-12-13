package raft.net;

import raft.Codec;
import raft.Mailbox;
import raft.UnsyncStreams;
import raft.Msg;
import raft.Transport;

import java.io.*;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Peer transport over TCP. One outbound connection per peer, each with its own bounded queue and writer thread,
 * so a slow or dead peer never blocks the Raft loop. Messages to an unreachable peer are dropped (Raft retries).
 * Writes are batched: the writer drains everything queued, then flushes once.
 */
public final class TcpTransport implements Transport {
    public static final byte PEER_HELLO = 'P';

    private final int selfId;
    private final Peer[] peers;
    public final AtomicLong dropped = new AtomicLong();
    private volatile boolean closed;

    public TcpTransport(int selfId, InetSocketAddress[] addrs) {
        this.selfId = selfId;
        this.peers = new Peer[addrs.length];
        for (int i = 0; i < addrs.length; i++) if (i != selfId) peers[i] = new Peer(i, addrs[i]);
    }

    @Override public void send(int to, Msg m) {
        Peer p = peers[to];
        if (p != null && !p.queue.offer(m)) dropped.incrementAndGet();
    }

    @Override public void close() {
        closed = true;
        for (Peer p : peers) if (p != null) p.shutdown();
    }

    private final class Peer implements Runnable {
        final int id;
        final InetSocketAddress addr;
        final Mailbox<Msg> queue = new Mailbox<>(65_536);
        final Thread thread;
        volatile Socket socket;

        Peer(int id, InetSocketAddress addr) {
            this.id = id;
            this.addr = addr;
            this.thread = new Thread(this, "peer-out-" + selfId + "->" + id);
            thread.setDaemon(true);
            thread.start();
        }

        public void run() {
            List<Msg> batch = new ArrayList<>(1024);
            while (!closed) {
                try (Socket s = new Socket()) {
                    s.connect(addr, 500);
                    s.setTcpNoDelay(true);
                    socket = s;
                    DataOutputStream out = new DataOutputStream(new UnsyncStreams.Out(s.getOutputStream(), 1 << 16));
                    out.writeByte(PEER_HELLO);
                    out.writeInt(selfId);
                    out.flush();
                    queue.clear(); // anything queued while disconnected is stale; Raft will resend
                    while (!closed) {
                        if (queue.drainTo(batch, 1024, 100_000_000L) == 0) {
                            if (Thread.currentThread().isInterrupted()) return;
                            continue;
                        }
                        for (Msg m : batch) Codec.write(out, m);
                        batch.clear();
                        out.flush();
                    }
                } catch (IOException e) {
                    batch.clear();
                    dropped.addAndGet(queue.size());
                    queue.clear();
                    sleep(50);
                }
            }
        }

        void shutdown() {
            thread.interrupt();
            try { Socket s = socket; if (s != null) s.close(); } catch (IOException ignored) {}
        }
    }

    static void sleep(long ms) { try { Thread.sleep(ms); } catch (InterruptedException ignored) { Thread.currentThread().interrupt(); } }
}
