package raft;

import java.io.*;

/**
 * Unsynchronized buffered streams. Since JDK 19, BufferedInputStream/BufferedOutputStream acquire a
 * ReentrantLock on every read()/write() call, and ByteArrayOutputStream is synchronized. Our codecs make
 * ~10 small field reads/writes per message, all from a single thread per stream, so those locks were pure
 * overhead (~24% of leader CPU samples under the 1M-write benchmark).
 */
public final class UnsyncStreams {
    private UnsyncStreams() {}

    public static final class Out extends OutputStream {
        private final OutputStream sink; // may be null: then this is a growable in-memory buffer
        private byte[] buf;
        private int pos;

        public Out(OutputStream sink, int size) { this.sink = sink; this.buf = new byte[size]; }

        public static Out memory(int initial) { return new Out(null, initial); }

        @Override public void write(int b) throws IOException {
            if (pos == buf.length) makeRoom(1);
            buf[pos++] = (byte) b;
        }

        @Override public void write(byte[] b, int off, int len) throws IOException {
            if (len > buf.length - pos) {
                if (sink != null && len >= buf.length) { flushBuffer(); sink.write(b, off, len); return; }
                makeRoom(len);
            }
            System.arraycopy(b, off, buf, pos, len);
            pos += len;
        }

        private void makeRoom(int n) throws IOException {
            if (sink != null) { flushBuffer(); if (n <= buf.length) return; }
            buf = java.util.Arrays.copyOf(buf, Math.max(buf.length * 2, pos + n));
        }

        private void flushBuffer() throws IOException {
            if (pos > 0) { sink.write(buf, 0, pos); pos = 0; }
        }

        @Override public void flush() throws IOException {
            if (sink != null) { flushBuffer(); sink.flush(); }
        }

        /** In-memory mode only. */
        public int size() { return pos; }
        public byte[] array() { return buf; }
        public byte[] toByteArray() { return java.util.Arrays.copyOf(buf, pos); }
        public void reset() { pos = 0; }
    }

    public static final class In extends InputStream {
        private final InputStream src;
        private final byte[] buf;
        private int pos, lim;

        public In(InputStream src, int size) { this.src = src; this.buf = new byte[size]; }

        private boolean fill() throws IOException {
            pos = 0;
            lim = src.read(buf, 0, buf.length);
            if (lim < 0) { lim = 0; return false; }
            return true;
        }

        @Override public int read() throws IOException {
            if (pos >= lim && !fill()) return -1;
            return buf[pos++] & 0xff;
        }

        @Override public int read(byte[] b, int off, int len) throws IOException {
            if (len == 0) return 0;
            int avail = lim - pos;
            if (avail <= 0) {
                if (len >= buf.length) return src.read(b, off, len);
                if (!fill()) return -1;
                avail = lim - pos;
            }
            int n = Math.min(avail, len);
            System.arraycopy(buf, pos, b, off, n);
            pos += n;
            return n;
        }

        @Override public int available() throws IOException { return (lim - pos) + src.available(); }
    }
}
