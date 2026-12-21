package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.ReplicationCommand;

import java.util.concurrent.atomic.AtomicLong;

/**
 * The bytes of received, not yet handed-out commands a task holds in its memory phase (ADR-055).
 * One per task, shared by every channel of it: a hot shard channel may use the whole budget, where
 * the spool limit is split per channel because the disk is held in segments.
 * <p>
 * Accounted as what the commands keep on the heap ({@link #retainedBytes}), added when a command is
 * queued and released when the applier is handed it: the budget bounds what waits for the applier,
 * not a batch in flight or an open transaction, each of which has a limit of its own. Soft at the
 * edges: the reader checks it before a read, outside transactions only, so the pool may run over by
 * one command, or by one open transaction ({@code transaction-max-bytes} at most).
 */
final class MemoryInboxPool {
    // The layout of a command on a HotSpot heap with compressed references: 12-byte headers, 4-byte
    // references, 8-byte alignment.
    /** The record itself: header, two references, two longs. */
    private static final long COMMAND_BYTES = 40;
    /** {@link java.lang.String} itself, besides its byte array. */
    private static final long STRING_BYTES = 24;
    /** The immutable list besides its array. */
    private static final long LIST_BYTES = 16;
    private static final long ARRAY_HEADER_BYTES = 16;
    private static final long REFERENCE_BYTES = 4;
    /** Four bytes of alignment per argument array, on average. */
    private static final long ALIGNMENT_BYTES = 4;

    private final long budgetBytes;
    private final AtomicLong usedBytes = new AtomicLong();

    MemoryInboxPool(long budgetBytes) {
        this.budgetBytes = budgetBytes;
    }

    long budgetBytes() {
        return budgetBytes;
    }

    long usedBytes() {
        return usedBytes.get();
    }

    /** The reader stops reading here (ADR-055): the queued commands fill the budget. */
    boolean full() {
        return usedBytes.get() >= budgetBytes;
    }

    /** Half the budget or less: where a link the reader dropped is made again. */
    boolean hasRoomToResume() {
        return usedBytes.get() <= budgetBytes / 2;
    }

    void add(long bytes) {
        usedBytes.addAndGet(bytes);
    }

    void release(long bytes) {
        usedBytes.addAndGet(-bytes);
    }

    /**
     * What {@code command} keeps on the heap once the reader made it: the record, its name, the
     * argument list with its array, and each argument's array. About twice the encoded size of a
     * small command, the value itself for a large one; the name is counted although it may be shared.
     */
    static long retainedBytes(ReplicationCommand command) {
        long arguments = command.argumentCount();
        return COMMAND_BYTES + STRING_BYTES + align(ARRAY_HEADER_BYTES + command.name().length())
                + LIST_BYTES + align(ARRAY_HEADER_BYTES + REFERENCE_BYTES * arguments)
                + arguments * (ARRAY_HEADER_BYTES + ALIGNMENT_BYTES) + command.argumentBytes();
    }

    private static long align(long bytes) {
        return (bytes + 7) & ~7L;
    }
}
