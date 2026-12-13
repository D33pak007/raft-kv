package raft.net;

import java.io.*;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.ArrayList;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Asynchronous, pipelined client connection to one replica. Thread-safe: many threads may issue requests;
 * responses are matched by reqId, so the server may complete them in any order.
 */
public final class KvClient implements AutoCloseable {
    private final Socket socket;
    private final DataOutputStream out;
    private final ConcurrentHashMap<Long, CompletableFuture<Proto.Response>> pending = new ConcurrentHashMap<>();
    private final LinkedBlockingQueue<Proto.Request> sendQ = new LinkedBlockingQueue<>();
    private final AtomicLong nextReq = new AtomicLong();
    private volatile boolean dead;
    public final int nodeId;

    public KvClient(int nodeId, InetSocketAddress addr) throws IOException {
        this.nodeId = nodeId;
        socket = new Socket();
        socket.connect(addr, 1000);
        socket.setTcpNoDelay(true);
        out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream(), 1 << 16));
        out.writeByte(Proto.CLIENT_HELLO);
        out.flush();
        DataInputStream in = new DataInputStream(new BufferedInputStream(socket.getInputStream(), 1 << 16));
        Thread reader = new Thread(() -> {
            try {
                while (true) {
                    Proto.Response r = Proto.readResponse(in);
                    CompletableFuture<Proto.Response> f = pending.remove(r.reqId());
                    if (f != null) f.complete(r);
                }
            } catch (IOException e) {
                fail(e);
            }
        }, "kv-client-reader");
        reader.setDaemon(true);
        reader.start();
        Thread writer = new Thread(() -> {
            ArrayList<Proto.Request> batch = new ArrayList<>(1024);
            try {
                while (true) {
                    batch.add(sendQ.take());
                    sendQ.drainTo(batch, 4095);
                    for (Proto.Request r : batch) Proto.write(out, r);
                    batch.clear();
                    out.flush();
                }
            } catch (IOException e) {
                fail(e);
            } catch (InterruptedException ignored) { }
        }, "kv-client-writer");
        writer.setDaemon(true);
        writer.start();
    }

    private void fail(Exception e) {
        dead = true;
        try { socket.close(); } catch (IOException ignored) { }
        for (var k : pending.keySet()) {
            CompletableFuture<Proto.Response> f = pending.remove(k);
            if (f != null) f.completeExceptionally(e);
        }
    }

    public boolean isDead() { return dead; }

    public CompletableFuture<Proto.Response> call(byte op, long clientId, long seq, String key, String value, String expected) {
        CompletableFuture<Proto.Response> f = new CompletableFuture<>();
        if (dead) { f.completeExceptionally(new IOException("connection closed")); return f; }
        long id = nextReq.incrementAndGet();
        pending.put(id, f);
        sendQ.add(new Proto.Request(id, op, clientId, seq, key, value, expected));
        if (dead) { pending.remove(id); f.completeExceptionally(new IOException("connection closed")); }
        return f;
    }

    public String[] status(long timeoutMs) throws Exception {
        Proto.Response r = call(Proto.OP_STATUS, 0, 0, null, null, null).get(timeoutMs, TimeUnit.MILLISECONDS);
        return r.result().split(",");
    }

    @Override public void close() { fail(new IOException("closed")); }
}
