package raft;

import java.util.Collection;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;

/**
 * Multi-producer / single-consumer queue that only wakes the consumer when it is actually parked.
 *
 * Profiling the leader under 1M writes showed ~20% of its CPU in AbstractQueuedSynchronizer.signalNext:
 * every LinkedBlockingQueue.add takes a lock and signals, once per client response and per peer message.
 * Here a producer does a lock-free CAS append and calls unpark only if the consumer announced it is going
 * to sleep, so a busy consumer is never signalled at all.
 */
public final class Mailbox<T> {
    private final ConcurrentLinkedQueue<T> q = new ConcurrentLinkedQueue<>();
    private final AtomicInteger size = new AtomicInteger();
    private final int capacity;
    private volatile Thread consumer;
    private volatile boolean parked;

    public Mailbox() { this(Integer.MAX_VALUE); }

    public Mailbox(int capacity) { this.capacity = capacity; }

    /** Returns false (drops) if full. Safe from any thread. */
    public boolean offer(T t) {
        if (size.incrementAndGet() > capacity) { size.decrementAndGet(); return false; }
        q.add(t);
        if (parked) { Thread c = consumer; if (c != null) LockSupport.unpark(c); }
        return true;
    }

    /**
     * Consumer only: moves up to max items into dst, waiting at most timeoutNanos for the first one.
     * Returns the number moved (0 on timeout).
     */
    public int drainTo(Collection<? super T> dst, int max, long timeoutNanos) {
        if (consumer == null) consumer = Thread.currentThread();
        int n = drain(dst, max);
        if (n > 0 || timeoutNanos <= 0) return n;
        long deadline = System.nanoTime() + timeoutNanos;
        while (true) {
            parked = true;
            if (!q.isEmpty()) { parked = false; break; }        // re-check after announcing: no lost wake-up
            long left = deadline - System.nanoTime();
            if (left <= 0) { parked = false; return 0; }
            LockSupport.parkNanos(this, left);
            parked = false;
            if (!q.isEmpty() || Thread.currentThread().isInterrupted()) break;
        }
        return drain(dst, max);
    }

    private int drain(Collection<? super T> dst, int max) {
        int n = 0;
        T t;
        while (n < max && (t = q.poll()) != null) { dst.add(t); n++; }
        if (n > 0) size.addAndGet(-n);
        return n;
    }

    public void clear() { int n = 0; while (q.poll() != null) n++; size.addAndGet(-n); }

    public int size() { return size.get(); }
}
