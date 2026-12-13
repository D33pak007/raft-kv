package raft;

/** A client command stored in the Raft log. clientId+seq give exactly-once semantics under retries. */
public record Command(byte op, long clientId, long seq, String key, String value, String expected) {
    public static final byte NOOP = 0, PUT = 1, GET = 2, CAS = 3, DELETE = 4;

    public static Command noop() { return new Command(NOOP, 0, 0, "", null, null); }

    public byte[] encode() {
        byte[] k = utf8(key), v = utf8(value), x = utf8(expected);
        java.nio.ByteBuffer bb = java.nio.ByteBuffer.allocate(1 + 8 + 8 + 12 + len(k) + len(v) + len(x));
        bb.put(op).putLong(clientId).putLong(seq);
        put(bb, k); put(bb, v); put(bb, x);
        return bb.array();
    }

    public static Command decode(byte[] b) {
        java.nio.ByteBuffer bb = java.nio.ByteBuffer.wrap(b);
        return new Command(bb.get(), bb.getLong(), bb.getLong(), get(bb), get(bb), get(bb));
    }

    private static byte[] utf8(String s) { return s == null ? null : s.getBytes(java.nio.charset.StandardCharsets.UTF_8); }
    private static int len(byte[] b) { return b == null ? 0 : b.length; }
    private static void put(java.nio.ByteBuffer bb, byte[] b) { if (b == null) bb.putInt(-1); else bb.putInt(b.length).put(b); }
    private static String get(java.nio.ByteBuffer bb) {
        int n = bb.getInt();
        if (n < 0) return null;
        String s = new String(bb.array(), bb.position(), n, java.nio.charset.StandardCharsets.UTF_8);
        bb.position(bb.position() + n);
        return s;
    }
}
