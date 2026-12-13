package raft;

/** Delivers peer messages. Messages may be lost, delayed, duplicated or reordered; Raft tolerates all of it. */
public interface Transport {
    void send(int to, Msg m);

    default void close() {}
}
