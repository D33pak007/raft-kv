package raft.net;

import java.io.*;
import java.nio.charset.StandardCharsets;

/**
 * Client wire protocol. Every frame is self-delimiting; requests carry a reqId so a client can pipeline many
 * requests on one connection and match responses that complete out of order.
 *
 * Request : reqId:i64 op:u8 clientId:i64 seq:i64 key:str value:str expected:str
 * Response: reqId:i64 status:u8 leaderHint:i32 result:str
 */
public final class Proto {
    private Proto() {}

    public static final byte CLIENT_HELLO = 'C';
    public static final byte OP_PUT = 1, OP_GET = 2, OP_CAS = 3, OP_DELETE = 4, OP_STATUS = 100, OP_TRANSFER = 101;
    public static final byte ST_OK = 0, ST_NOT_LEADER = 1, ST_ERROR = 2;

    public record Request(long reqId, byte op, long clientId, long seq, String key, String value, String expected) {}

    public record Response(long reqId, byte status, int leaderHint, String result) {}

    public static void write(DataOutputStream o, Request r) throws IOException {
        o.writeLong(r.reqId); o.writeByte(r.op); o.writeLong(r.clientId); o.writeLong(r.seq);
        str(o, r.key); str(o, r.value); str(o, r.expected);
    }

    public static Request readRequest(DataInputStream in) throws IOException {
        return new Request(in.readLong(), in.readByte(), in.readLong(), in.readLong(), str(in), str(in), str(in));
    }

    public static void write(DataOutputStream o, Response r) throws IOException {
        o.writeLong(r.reqId); o.writeByte(r.status); o.writeInt(r.leaderHint); str(o, r.result);
    }

    public static Response readResponse(DataInputStream in) throws IOException {
        return new Response(in.readLong(), in.readByte(), in.readInt(), str(in));
    }

    static void str(DataOutputStream o, String s) throws IOException {
        if (s == null) { o.writeInt(-1); return; }
        byte[] b = s.getBytes(StandardCharsets.UTF_8);
        o.writeInt(b.length); o.write(b);
    }

    static String str(DataInputStream in) throws IOException {
        int n = in.readInt();
        if (n < 0) return null;
        byte[] b = new byte[n];
        in.readFully(b);
        return new String(b, StandardCharsets.UTF_8);
    }
}
