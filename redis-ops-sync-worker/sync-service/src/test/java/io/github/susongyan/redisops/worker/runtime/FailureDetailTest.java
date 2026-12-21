package io.github.susongyan.redisops.worker.runtime;

import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.net.ConnectException;
import java.net.SocketTimeoutException;
import io.github.susongyan.redisops.worker.protocol.RespProtocolException;
import org.junit.jupiter.api.Test;

/** The cause chain a failure leaves in a task event, {@code last_error} or the log (ADR-041 §2). */
class FailureDetailTest {
    @Test
    void theOuterMessageComesFirstAndEveryCauseFollowsIt() {
        IOException error = new IOException("full restore batch of 3 was not accepted",
                new IllegalStateException("RESTORE was refused", new ConnectException("Connection refused")));
        assertEquals("IOException: full restore batch of 3 was not accepted <- IllegalStateException: RESTORE "
                + "was refused <- ConnectException: Connection refused", FailureDetail.describe(error));
    }

    @Test
    void aMissingMessageFallsBackToTheClassName() {
        assertEquals("NullPointerException", FailureDetail.describe(new NullPointerException()));
        assertEquals("IOException: outer <- NullPointerException", FailureDetail.describe(
                new IOException("outer", new NullPointerException())));
        assertEquals("", FailureDetail.describe(null));
    }

    @Test
    void everySegmentIsOneLine() {
        assertEquals("IOException: line one line two <- IllegalStateException: tabbed note",
                FailureDetail.describe(new IOException("line one\r\nline two",
                        new IllegalStateException("tabbed\tnote"))));
    }

    @Test
    void aLongKeyIsCutBeforeTheReason() {
        String text = "cannot re-encode RDB type 17 (zset-listpack) for target Redis 5.0: bad score; key="
                + "k".repeat(2000);
        String cut = FailureDetail.cut(text, 1000);
        assertEquals(1000, cut.length());
        assertTrue(cut.startsWith("cannot re-encode RDB type 17 (zset-listpack) for target Redis 5.0: bad "
                + "score; key=kkkk"));
        assertTrue(cut.endsWith("..."));
    }

    @Test
    void aReasonTooLongForTheRecordIsCutAtTheLimit() {
        String cut = FailureDetail.cut("r".repeat(1500) + "; key=orders", 1000);
        assertEquals(1000, cut.length());
        assertFalse(cut.contains("; key="));
        assertEquals(40, FailureDetail.describe(new IOException("e".repeat(100)), 40).length());
        assertTrue(FailureDetail.cut("r".repeat(1500), 1000).endsWith("..."));
    }

    @Test
    void lastErrorAndEventNameThePhaseBeforeTheChainAndStayWithinTheRecord() {
        IOException error = new IOException("outer", new IllegalStateException("inner"));
        assertEquals("FULL_SYNCING: IOException: outer <- IllegalStateException: inner",
                FailureDetail.lastError("FULL_SYNCING", error));
        assertEquals("sync runner failed (FULL_SYNCING): IOException: outer <- IllegalStateException: inner",
                FailureDetail.event("sync runner failed (FULL_SYNCING): ", error));
        // The prefix is kept whole; the chain behind it gives way.
        String longError = FailureDetail.lastError("FULL_SYNCING", new IOException("e".repeat(2000)));
        assertEquals(1000, longError.length());
        assertTrue(longError.startsWith("FULL_SYNCING: IOException: eee"), longError);
        assertTrue(longError.endsWith("..."));
        assertEquals(1000, FailureDetail.event("sync runner failed (FULL_SYNCING): ",
                new IOException("r".repeat(2000))).length());
    }

    @Test
    void aCauseLoopStopsAtTheFirstRepeat() {
        IOException first = new IOException("first");
        IOException second = new IOException("second");
        first.initCause(second);
        second.initCause(first);
        assertEquals("IOException: first <- IOException: second", FailureDetail.describe(first));
    }

    @Test
    void anExceptionOfThisCodeBaseIsItsMessageAndAnyOtherLeadsWithItsClass() {
        // The JVM words its messages in the JVM's locale; the class is what tells the failure.
        assertEquals("source backlog cannot continue", FailureDetail.describe(
                new SyncBlockedException("BLOCKED_SOURCE_TRANSIENT", "source backlog cannot continue")));
        assertEquals("SocketTimeoutException: Read timed out",
                FailureDetail.describe(new SocketTimeoutException("Read timed out")));
        assertEquals("EXEC returned an unexpected response <- SocketTimeoutException: Read timed out",
                FailureDetail.describe(new RespProtocolException("EXEC returned an unexpected response",
                        new SocketTimeoutException("Read timed out"))));
    }

    @Test
    void aTargetReplyIsOneLineOfAtMostTwoHundredCharacters() {
        assertEquals("ERR Bad data format", FailureDetail.reply("ERR Bad data format\r\n"));
        assertEquals(200, FailureDetail.reply("ERR " + "x".repeat(500)).length());
        assertEquals("", FailureDetail.reply(null));
    }

    @Test
    void theCutNeverLeavesHalfASurrogatePair() {
        String text = "reason; key=" + "😀".repeat(200);
        for (int limit = 30; limit < 60; limit++) {
            String cut = FailureDetail.cut(text, limit);
            assertTrue(cut.length() <= limit, "limit " + limit);
            assertTrue(cut.endsWith("..."), "limit " + limit);
            assertFalse(Character.isHighSurrogate(cut.charAt(cut.length() - 4)), "limit " + limit);
        }
    }
}
