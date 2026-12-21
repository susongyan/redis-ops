package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.ReplicationCommand;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The budget of a MEMORY task's memory phase (ADR-055): what it counts, and where the reader stops and resumes. */
class MemoryInboxPoolTest {
    private static final long MIB = 1024L * 1024;

    @Test
    void countsWhatACommandKeepsOnTheHeap() {
        // SET k v: the record (40), its name (24 and a 24-byte array), the list (16 and a 32-byte
        // array), three argument arrays of 20 each, and the five argument bytes.
        ReplicationCommand small = command(ascii("v"));
        assertEquals(40 + 24 + 24 + 16 + 32 + 3 * 20 + 5, MemoryInboxPool.retainedBytes(small));
        // A large value is its bytes, and little else: about twice the encoded size for a small
        // command, the value itself for a large one.
        byte[] value = new byte[(int) MIB];
        ReplicationCommand large = command(value);
        assertTrue(MemoryInboxPool.retainedBytes(large) > MIB);
        assertTrue(MemoryInboxPool.retainedBytes(large) < MIB + 256);
    }

    @Test
    void isFullAtTheBudgetAndHasRoomToResumeAtHalf() {
        long each = MemoryInboxPool.retainedBytes(command(ascii("v")));
        MemoryInboxPool pool = new MemoryInboxPool(each * 4);
        assertEquals(each * 4, pool.budgetBytes());
        assertFalse(pool.full());
        assertTrue(pool.hasRoomToResume());

        pool.add(each);
        pool.add(each);
        assertFalse(pool.full(), "half the budget is not full");
        assertTrue(pool.hasRoomToResume(), "half the budget is where a dropped link is made again");

        pool.add(each);
        pool.add(each);
        assertTrue(pool.full(), "at the budget the reader stops");
        assertFalse(pool.hasRoomToResume());

        // Over it, by one command: the reader checks before a read, outside a transaction only.
        pool.add(each);
        assertTrue(pool.full());

        pool.release(each);
        pool.release(each);
        assertFalse(pool.full());
        assertFalse(pool.hasRoomToResume(), "a third of four is over half");

        pool.release(each);
        assertTrue(pool.hasRoomToResume(), "half the budget is where a dropped link is made again");

        pool.release(each);
        pool.release(each);
        assertEquals(0, pool.usedBytes());
        assertFalse(pool.full());
    }

    private static ReplicationCommand command(byte[] value) {
        return new ReplicationCommand("SET", List.of(ascii("SET"), ascii("k"), value), 0, 1);
    }

    private static byte[] ascii(String text) {
        return text.getBytes(StandardCharsets.US_ASCII);
    }
}
