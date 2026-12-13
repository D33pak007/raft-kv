package raft;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.util.List;
import java.util.zip.CRC32;

/**
 * Durable storage: a segmented append-only write-ahead log plus a snapshot file.
 *
 * Segments are files wal-NNNNNNNNNN.log replayed in order. Taking a snapshot rolls to a new segment that starts
 * with META + the few entries not yet covered by the snapshot; once the snapshot file is durable the older
 * segments are simply deleted. This replaced rewriting the whole WAL tail on the Raft loop (up to 113 ms).
 *
 * WAL records: [type:1][len:4][payload][crc32:4]. Types: META (term, votedFor), ENTRY, TRUNCATE.
 * Writes are buffered and made durable by one fsync per event-loop batch (group commit).
 * On recovery a torn or corrupt tail (bad CRC / short read) is detected and cut off.
 */
public final class Wal implements Closeable {
    private static final byte META = 1, ENTRY = 2, TRUNCATE = 3;

    private final Path dir, snapPath;
    private long curSeq;
    private final boolean fsync;
    private FileChannel ch;
    private final UnsyncStreams.Out buf = UnsyncStreams.Out.memory(1 << 16);
    private final DataOutputStream out = new DataOutputStream(buf);
    private long syncs = 0, bytesWritten = 0;

    public record Recovered(long term, int votedFor, long snapIndex, long snapTerm, byte[] snapshot,
                            long entries, long bytes, long tornBytes) {}

    public Wal(Path dir, boolean fsync) throws IOException {
        this.dir = dir;
        this.fsync = fsync;
        Files.createDirectories(dir);
        snapPath = dir.resolve("snapshot.bin");
    }

    /** Rebuilds the log, term and vote from disk into the given log. */
    public Recovered recover(RaftLog log) throws IOException {
        long term = 0; int votedFor = -1; byte[] snap = null; long sIdx = 0, sTerm = 0;
        try (var stale = Files.newDirectoryStream(dir, "snapshot-*.tmp")) { for (Path p : stale) Files.deleteIfExists(p); }
        if (Files.exists(snapPath)) {
            try (DataInputStream in = new DataInputStream(new BufferedInputStream(Files.newInputStream(snapPath)))) {
                sIdx = in.readLong(); sTerm = in.readLong();
                snap = Codec.readBytes(in);
                long crc = in.readLong();
                CRC32 c = new CRC32(); c.update(snap);
                if (c.getValue() != crc) throw new IOException("snapshot checksum mismatch");
            }
            log.resetTo(sIdx, sTerm);
        }
        Path legacy = dir.resolve("raft.wal");
        if (Files.exists(legacy)) Files.move(legacy, segment(0), StandardCopyOption.REPLACE_EXISTING);
        List<Long> segs = segments();
        long entries = 0, good = 0, total = 0, torn = 0;
        long[] tv = {term, votedFor};
        for (int si = 0; si < segs.size(); si++) {
            Path sp = segment(segs.get(si));
            long size = Files.size(sp);
            total += size;
            long ok = replay(sp, log, tv, new long[1]);
            entries += lastReplayEntries;
            good += ok;
            curSeq = segs.get(si);
            if (ok < size) { // torn/corrupt: keep the good prefix, drop anything after it (it was never acknowledged)
                torn = size - ok;
                try (FileChannel f = FileChannel.open(sp, StandardOpenOption.WRITE)) { f.truncate(ok); }
                for (int sj = si + 1; sj < segs.size(); sj++) { torn += Files.size(segment(segs.get(sj))); Files.delete(segment(segs.get(sj))); }
                break;
            }
        }
        term = tv[0]; votedFor = (int) tv[1];
        ch = FileChannel.open(segment(curSeq), StandardOpenOption.CREATE, StandardOpenOption.WRITE);
        ch.position(ch.size());
        return new Recovered(term, votedFor, sIdx, sTerm, snap, entries, good, torn);
    }

    private long lastReplayEntries;

    /** Replays one segment into the log; returns the byte length of its valid prefix. */
    private long replay(Path sp, RaftLog log, long[] tv, long[] unused) throws IOException {
        long good = 0, entries = 0;
        try (DataInputStream in = new DataInputStream(new UnsyncStreams.In(Files.newInputStream(sp), 1 << 20))) {
            while (true) {
                int type;
                try { type = in.read(); } catch (EOFException e) { break; }
                if (type < 0) break;
                byte[] payload; long crc;
                try {
                    int len = in.readInt();
                    if (len < 0 || len > (64 << 20)) break;
                    payload = new byte[len];
                    in.readFully(payload);
                    crc = in.readInt() & 0xffffffffL;
                } catch (EOFException e) { break; }
                CRC32 c = new CRC32(); c.update(type); c.update(payload);
                if (c.getValue() != crc) break; // torn / corrupt tail
                ByteBuffer p = ByteBuffer.wrap(payload);
                if (type == META) { tv[0] = p.getLong(); tv[1] = p.getInt(); }
                else if (type == TRUNCATE) {
                    long from = p.getLong();
                    if (from <= log.lastIndex() && from > log.snapIndex()) log.truncateFrom(from);
                } else if (type == ENTRY) {
                    long t = p.getLong(), idx = p.getLong();
                    byte[] d = new byte[p.getInt()];
                    p.get(d);
                    if (idx > log.snapIndex()) {
                        if (idx <= log.lastIndex()) log.truncateFrom(idx); // also replays the tail copied on rotation
                        if (idx != log.lastIndex() + 1) break; // gap: stop, never invent entries
                        log.append(new Msg.Entry(t, idx, d));
                        entries++;
                    }
                } else break;
                good += 1 + 4 + payload.length + 4;
            }
        }
        lastReplayEntries = entries;
        return good;
    }

    private Path segment(long seq) { return dir.resolve(String.format("wal-%010d.log", seq)); }

    private List<Long> segments() throws IOException {
        List<Long> out = new java.util.ArrayList<>();
        try (var ds = Files.newDirectoryStream(dir, "wal-*.log")) {
            for (Path p : ds) {
                String n = p.getFileName().toString();
                out.add(Long.parseLong(n.substring(4, n.length() - 4)));
            }
        }
        java.util.Collections.sort(out);
        return out;

    }

    /**
     * Experiments only: adds a fixed delay after every WAL fsync to emulate a slower disk (e.g. 1000 us for a
     * typical SATA SSD). The benchmark VM's virtual disk syncs in ~150 us, which hides disk-bound behaviour.
     */
    static final boolean CHUNK_SYNC = Boolean.getBoolean("raft.snapshotChunkSync");
    static final long FSYNC_DELAY_NS = Long.getLong("raft.fsyncDelayUs", 0) * 1000;

    private int recStart;

    private void begin(byte type) throws IOException { recStart = buf.size(); out.writeByte(type); out.writeInt(0); }

    /** Patches the length and appends CRC32(type + payload), computed in place over the buffer. */
    private void end() throws IOException {
        byte[] a = buf.array();
        int len = buf.size() - recStart - 5;
        a[recStart + 1] = (byte) (len >>> 24); a[recStart + 2] = (byte) (len >>> 16);
        a[recStart + 3] = (byte) (len >>> 8); a[recStart + 4] = (byte) len;
        CRC32 c = new CRC32(); c.update(a[recStart]); c.update(a, recStart + 5, len);
        out.writeInt((int) c.getValue());
    }

    private void record(byte type, byte[] payload) {
        try { begin(type); out.write(payload); end(); } catch (IOException e) { throw new UncheckedIOException(e); }
    }

    public void writeMeta(long term, int votedFor) {
        try { begin(META); out.writeLong(term); out.writeInt(votedFor); end(); }
        catch (IOException e) { throw new UncheckedIOException(e); }
    }

    public void writeEntry(Msg.Entry e) {
        try {
            begin(ENTRY);
            out.writeLong(e.term()); out.writeLong(e.index()); out.writeInt(e.data().length); out.write(e.data());
            end();
        } catch (IOException ex) { throw new UncheckedIOException(ex); }
    }

    public void writeTruncate(long fromIndex) { record(TRUNCATE, ByteBuffer.allocate(8).putLong(fromIndex).array()); }

    public boolean dirty() { return buf.size() > 0; }

    /** Flushes buffered records and fsyncs once (group commit). */
    public void sync() {
        if (buf.size() == 0) return;
        try {
            ByteBuffer bb = ByteBuffer.wrap(buf.array(), 0, buf.size());
            while (bb.hasRemaining()) ch.write(bb);
            bytesWritten += buf.size();
            buf.reset();
            if (fsync) ch.force(false);
            if (FSYNC_DELAY_NS > 0) java.util.concurrent.locks.LockSupport.parkNanos(FSYNC_DELAY_NS);
            syncs++;
        } catch (IOException e) { throw new UncheckedIOException(e); }
    }

    /** Persists a snapshot atomically (follower InstallSnapshot), then restarts the WAL as a fresh segment. */
    public void saveSnapshot(long index, long term, byte[] data, long curTerm, int votedFor,
                             List<Msg.Entry> remaining) {
        try {
            Path tmp = writeSnapshotTemp(index, term, data);
            long keepFrom = rotate(curTerm, votedFor, remaining);
            installSnapshotFile(tmp, keepFrom);
        } catch (IOException e) { throw new UncheckedIOException(e); }
    }

    /**
     * Thread-safe (touches no WAL state): writes and fsyncs a snapshot to its own temp file. Used by the
     * background snapshot thread so serialization and disk I/O never block the Raft loop.
     */
    public Path writeSnapshotTemp(long index, long term, byte[] data) throws IOException {
        Path tmp = dir.resolve("snapshot-" + index + ".tmp");
        try (FileChannel f = FileChannel.open(tmp, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                StandardOpenOption.TRUNCATE_EXISTING)) {
            ByteBuffer hdr = ByteBuffer.allocate(20).putLong(index).putLong(term).putInt(data.length);
            hdr.flip();
            while (hdr.hasRemaining()) f.write(hdr);
            // Write in 4 MiB chunks and sync each one: a single 60 MB burst queued ahead of the WAL's own fsyncs
            // on the shared disk and stalled the Raft loop for up to 364 ms.
            int chunk = 4 << 20;
            for (int off = 0; off < data.length; off += chunk) {
                ByteBuffer body = ByteBuffer.wrap(data, off, Math.min(chunk, data.length - off));
                while (body.hasRemaining()) f.write(body);
                if (fsync && CHUNK_SYNC) f.force(false);
            }
            CRC32 c = new CRC32(); c.update(data);
            ByteBuffer tail = ByteBuffer.allocate(8).putLong(c.getValue());
            tail.flip();
            while (tail.hasRemaining()) f.write(tail);
            if (fsync) f.force(true);
        }
        return tmp;
    }

    /**
     * Loop thread: closes the current segment and starts a new one holding META + `tail` (the entries a pending
     * snapshot will not cover). Cost is O(|tail|), normally a handful of in-flight entries. Returns the new
     * segment's sequence number: once a snapshot taken at this point is durable, every older segment is garbage.
     */
    public long rotate(long curTerm, int votedFor, List<Msg.Entry> tail) {
        try {
            sync();
            ch.close();
            curSeq++;
            ch = FileChannel.open(segment(curSeq), StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                    StandardOpenOption.TRUNCATE_EXISTING);
            writeMeta(curTerm, votedFor);
            for (Msg.Entry e : tail) writeEntry(e);
            sync();
            fsyncDir();
            return curSeq;
        } catch (IOException e) { throw new UncheckedIOException(e); }
    }

    /**
     * Loop thread: atomically makes a temp snapshot the current one (rename + directory fsync), then deletes the
     * segments it made redundant. O(1) in the size of the log. A crash at any point is safe: before the rename,
     * old snapshot + all segments; after it, new snapshot + segments (entries it covers are skipped on replay).
     */
    public void installSnapshotFile(Path tmp, long keepFromSeq) {
        try {
            Files.move(tmp, snapPath, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            fsyncDir();
            for (long seq : segments()) if (seq < keepFromSeq) Files.deleteIfExists(segment(seq));
            fsyncDir();
        } catch (IOException e) { throw new UncheckedIOException(e); }
    }

    private void fsyncDir() {
        if (!fsync) return;
        try (FileChannel d = FileChannel.open(dir, StandardOpenOption.READ)) { d.force(true); }
        catch (IOException ignored) { /* not supported on every platform */ }
    }

    public byte[] readSnapshotData() {
        if (!Files.exists(snapPath)) return null;
        try (DataInputStream in = new DataInputStream(new BufferedInputStream(Files.newInputStream(snapPath)))) {
            in.readLong(); in.readLong();
            return Codec.readBytes(in);
        } catch (IOException e) { throw new UncheckedIOException(e); }
    }

    public long syncs() { return syncs; }
    public long bytesWritten() { return bytesWritten; }

    @Override public void close() throws IOException { sync(); if (ch != null) ch.close(); }

    /** Simulated power loss: anything buffered but not yet fsynced is lost. */
    public void closeWithoutFlush() throws IOException { buf.reset(); if (ch != null) ch.close(); }
}
