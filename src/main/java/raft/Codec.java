package raft;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/** Compact binary encoding for peer messages (no Java serialization). */
public final class Codec {
    private Codec() {}

    static void writeStr(DataOutputStream out, String s) throws IOException {
        if (s == null) { out.writeInt(-1); return; }
        byte[] b = s.getBytes(StandardCharsets.UTF_8);
        out.writeInt(b.length);
        out.write(b);
    }

    static String readStr(DataInputStream in) throws IOException {
        int n = in.readInt();
        if (n < 0) return null;
        byte[] b = new byte[n];
        in.readFully(b);
        return new String(b, StandardCharsets.UTF_8);
    }

    static void writeBytes(DataOutputStream out, byte[] b) throws IOException {
        out.writeInt(b.length);
        out.write(b);
    }

    static byte[] readBytes(DataInputStream in) throws IOException {
        byte[] b = new byte[in.readInt()];
        in.readFully(b);
        return b;
    }

    public static void write(DataOutputStream out, Msg m) throws IOException {
        switch (m) {
            case Msg.RequestVote r -> {
                out.writeByte(1); out.writeLong(r.term()); out.writeInt(r.from());
                out.writeLong(r.lastLogIndex()); out.writeLong(r.lastLogTerm()); out.writeBoolean(r.preVote());
                out.writeBoolean(r.transfer());
            }
            case Msg.VoteResp r -> {
                out.writeByte(2); out.writeLong(r.term()); out.writeInt(r.from());
                out.writeBoolean(r.granted()); out.writeBoolean(r.preVote());
            }
            case Msg.AppendEntries a -> {
                out.writeByte(3); out.writeLong(a.term()); out.writeInt(a.from());
                out.writeLong(a.prevIndex()); out.writeLong(a.prevTerm());
                out.writeLong(a.leaderCommit()); out.writeLong(a.readSeq());
                out.writeInt(a.entries().size());
                for (Msg.Entry e : a.entries()) {
                    out.writeLong(e.term()); out.writeLong(e.index()); writeBytes(out, e.data());
                }
            }
            case Msg.AppendResp r -> {
                out.writeByte(4); out.writeLong(r.term()); out.writeInt(r.from()); out.writeBoolean(r.success());
                out.writeLong(r.matchIndex()); out.writeLong(r.conflictIndex()); out.writeLong(r.conflictTerm());
                out.writeLong(r.readSeq());
            }
            case Msg.InstallSnapshot s -> {
                out.writeByte(5); out.writeLong(s.term()); out.writeInt(s.from());
                out.writeLong(s.lastIndex()); out.writeLong(s.lastTerm()); writeBytes(out, s.data());
            }
            case Msg.SnapshotResp s -> {
                out.writeByte(6); out.writeLong(s.term()); out.writeInt(s.from()); out.writeLong(s.lastIndex());
            }
            case Msg.TimeoutNow t -> { out.writeByte(7); out.writeLong(t.term()); out.writeInt(t.from()); }
        }
    }

    public static Msg read(DataInputStream in) throws IOException {
        byte type = in.readByte();
        return switch (type) {
            case 1 -> new Msg.RequestVote(in.readLong(), in.readInt(), in.readLong(), in.readLong(), in.readBoolean(),
                    in.readBoolean());
            case 2 -> new Msg.VoteResp(in.readLong(), in.readInt(), in.readBoolean(), in.readBoolean());
            case 3 -> {
                long term = in.readLong(); int from = in.readInt();
                long prevIndex = in.readLong(), prevTerm = in.readLong(), commit = in.readLong(), rs = in.readLong();
                int n = in.readInt();
                List<Msg.Entry> es = new ArrayList<>(n);
                for (int i = 0; i < n; i++) es.add(new Msg.Entry(in.readLong(), in.readLong(), readBytes(in)));
                yield new Msg.AppendEntries(term, from, prevIndex, prevTerm, es, commit, rs);
            }
            case 4 -> new Msg.AppendResp(in.readLong(), in.readInt(), in.readBoolean(), in.readLong(),
                    in.readLong(), in.readLong(), in.readLong());
            case 5 -> new Msg.InstallSnapshot(in.readLong(), in.readInt(), in.readLong(), in.readLong(), readBytes(in));
            case 6 -> new Msg.SnapshotResp(in.readLong(), in.readInt(), in.readLong());
            case 7 -> new Msg.TimeoutNow(in.readLong(), in.readInt());
            default -> throw new IOException("bad message type " + type);
        };
    }

    public static byte[] encode(Msg m) {
        try {
            ByteArrayOutputStream bo = new ByteArrayOutputStream(64);
            write(new DataOutputStream(bo), m);
            return bo.toByteArray();
        } catch (IOException e) { throw new UncheckedIOException(e); }
    }

    public static Msg decode(byte[] b) {
        try { return read(new DataInputStream(new ByteArrayInputStream(b))); }
        catch (IOException e) { throw new UncheckedIOException(e); }
    }
}
