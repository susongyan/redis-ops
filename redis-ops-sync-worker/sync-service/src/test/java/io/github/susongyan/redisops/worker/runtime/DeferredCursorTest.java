package io.github.susongyan.redisops.worker.runtime;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import org.junit.jupiter.api.Test;

/** ADR-040 §3: the cursor of a fully skipped batch is written by the next carrying batch or the idle flush. */
class DeferredCursorTest {
    private static final long SECOND = Duration.ofSeconds(1).toNanos();
    private final DeferredCursor cursor = new DeferredCursor();

    @Test
    void aSkippedBatchIsNotDueBeforeFiveIdleSeconds() {
        assertFalse(cursor.dirty());
        cursor.mark(100, 0);
        assertTrue(cursor.dirty());
        assertEquals(100, cursor.offset());
        assertFalse(cursor.due(5 * SECOND - 1));
        assertTrue(cursor.due(5 * SECOND));
    }

    @Test
    void aCarryingBatchClearsTheDeferredWrite() {
        cursor.mark(100, 0);
        cursor.written(100);
        assertFalse(cursor.dirty());
        assertThrows(IllegalStateException.class, cursor::offset);
    }

    @Test
    void aWriteShortOfTheDeferredOffsetKeepsItDirty() {
        cursor.mark(100, 0);
        cursor.written(99);
        assertTrue(cursor.dirty());
        assertEquals(100, cursor.offset());
    }

    @Test
    void repeatedSkippedBatchesAdvanceTheOffsetButKeepTheFirstClock() {
        cursor.mark(100, 0);
        cursor.mark(200, 3 * SECOND);
        assertEquals(200, cursor.offset());
        // Still measured from the first skipped batch: the cursor never lags more than 5 seconds.
        assertTrue(cursor.due(5 * SECOND));
    }

    @Test
    void theNextQuietPeriodStartsANewClock() {
        cursor.mark(100, 0);
        cursor.written(100);
        cursor.mark(300, 10 * SECOND);
        assertFalse(cursor.due(14 * SECOND));
        assertTrue(cursor.due(15 * SECOND));
    }
}
