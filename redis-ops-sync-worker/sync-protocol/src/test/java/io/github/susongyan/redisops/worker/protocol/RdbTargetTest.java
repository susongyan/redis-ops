package io.github.susongyan.redisops.worker.protocol;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

/** The version → RDB version → loadable types table of {@link RdbTarget}. */
class RdbTargetTest {
    @Test
    void rdbVersionFollowsTheReleaseLine() {
        assertEquals(9, RdbTarget.of("5.0.7").rdbVersion());
        assertEquals(9, RdbTarget.of("6.0.20").rdbVersion());
        assertEquals(9, RdbTarget.of("6.2.24").rdbVersion());
        assertEquals(10, RdbTarget.of("7.0.10").rdbVersion());
        assertEquals(10, RdbTarget.of("7.1.0").rdbVersion());
        assertEquals(11, RdbTarget.of("7.2.17").rdbVersion());
        assertEquals(11, RdbTarget.of("7.3.0").rdbVersion());
        assertEquals(12, RdbTarget.of("7.4.12").rdbVersion());
        assertEquals(12, RdbTarget.of("8.0.3").rdbVersion());
        assertEquals(12, RdbTarget.of("8.2.12").rdbVersion());
        assertEquals(12, RdbTarget.of("8.4.1").rdbVersion());
    }

    @Test
    void loadsExactlyTheTypesItsVersionKnows() {
        RdbTarget five = RdbTarget.of("5.0.7"), seven = RdbTarget.of("7.0.10"),
                sevenTwo = RdbTarget.of("7.2.0"), sevenFour = RdbTarget.of("7.4.0"),
                eight = RdbTarget.of("8.4.0");
        assertTrue(five.loads(0));
        assertTrue(five.loads(15));
        assertFalse(five.loads(16), "hash listpack arrived in 7.0");
        assertFalse(five.loads(19));
        assertTrue(seven.loads(19));
        assertFalse(seven.loads(20), "set listpack arrived in 7.2");
        assertTrue(sevenTwo.loads(21));
        assertFalse(sevenTwo.loads(22), "hash field expiration arrived in 7.4");
        assertTrue(sevenFour.loads(25));
        assertFalse(sevenFour.loads(26));
        assertTrue(eight.loads(25));
        assertFalse(five.loads(-1));
        assertFalse(five.loads(Integer.MIN_VALUE));
    }

    @Test
    void aStreamIsSavedUnderTheTypeOfItsRelease() {
        assertEquals(15, RdbTarget.of("5.0.7").streamRdbType());
        assertEquals(15, RdbTarget.of("6.0.20").streamRdbType());
        assertEquals(15, RdbTarget.of("6.2.24").streamRdbType());
        assertEquals(19, RdbTarget.of("7.0.10").streamRdbType());
        assertEquals(19, RdbTarget.of("7.1.0").streamRdbType());
        assertEquals(21, RdbTarget.of("7.2.17").streamRdbType());
        assertEquals(21, RdbTarget.of("7.4.12").streamRdbType());
        assertEquals(21, RdbTarget.of("8.2.12").streamRdbType());
        // So 7.0 → 5.0 and 7.2 → 7.0 refuse a stream, while 7.4 → 7.2 loads it: both write 21.
        assertFalse(RdbTarget.of("5.0.7").loads(RdbTarget.of("7.0.10").streamRdbType()));
        assertFalse(RdbTarget.of("7.0.10").loads(RdbTarget.of("7.2.17").streamRdbType()));
        assertTrue(RdbTarget.of("7.2.17").loads(RdbTarget.of("7.4.12").streamRdbType()));
        assertTrue(RdbTarget.of("6.2.24").loads(RdbTarget.of("5.0.7").streamRdbType()));
    }

    @Test
    void versionsOutsideTheCertifiedRangeAreRefused() {
        for (String version : new String[]{"4.0.14", "3.2.100", "8.5.0", "9.0.0", "10.0.0"})
            assertThrows(IllegalArgumentException.class, () -> RdbTarget.of(version), version);
        var error = assertThrows(IllegalArgumentException.class, () -> RdbTarget.of("8.5.0"));
        assertEquals("Redis 8.5 is outside certified range 5.0-8.4", error.getMessage());
    }

    @Test
    void textThatIsNotAVersionIsRefused() {
        for (String version : new String[]{null, "", "  ", "seven", "5", "5.0.7.1", "v5.0.7", "5.0.7-rc1 beta"})
            assertThrows(IllegalArgumentException.class, () -> RdbTarget.of(version), String.valueOf(version));
        var error = assertThrows(IllegalArgumentException.class, () -> RdbTarget.of("seven"));
        assertEquals("not a Redis version: \"seven\"", error.getMessage());
    }

    @Test
    void theVersionIsKeptAsInfoReportsIt() {
        RdbTarget target = RdbTarget.of(" 5.0.7 ");
        assertEquals("5.0.7", target.version());
        assertEquals(5, target.major());
        assertEquals(0, target.minor());
        assertEquals("Redis 5.0", target.toString());
        assertEquals("7.0.15-rc2", RdbTarget.of("7.0.15-rc2").version(), "INFO's text is kept as reported");
    }

    @Test
    void aSourceUpToRdb9NeedsNoTarget() {
        assertFalse(RdbTarget.mayNeedTarget(9));
        assertFalse(RdbTarget.mayNeedTarget(8));
        assertTrue(RdbTarget.mayNeedTarget(10));
        assertTrue(RdbTarget.mayNeedTarget(12));
    }

    @Test
    void theOlderNodeOfAClusterSetsTheLimits() {
        RdbTarget five = RdbTarget.of("5.0.7"), sixOh = RdbTarget.of("6.0.20"), sixTwo = RdbTarget.of("6.2.24"),
                seven = RdbTarget.of("7.0.10");
        assertSame(five, RdbTarget.oldest(seven, five));
        assertSame(five, RdbTarget.oldest(five, seven));
        // 6.0 and 6.2 share RDB version 9, so oldest/newest must compare (major, minor), not RDB version.
        assertSame(sixOh, RdbTarget.oldest(sixTwo, sixOh));
        assertSame(sixOh, RdbTarget.oldest(sixOh, sixTwo));
        assertSame(sixTwo, RdbTarget.newest(sixTwo, sixOh));
        assertSame(sixTwo, RdbTarget.newest(sixOh, sixTwo));
        assertSame(seven, RdbTarget.newest(five, seven));
        assertSame(seven, RdbTarget.oldest(seven, sevenTwoPatch()));
        assertTrue(sixTwo.isNewerThan(sixOh));
        assertFalse(sixOh.isNewerThan(sixTwo));
        assertFalse(seven.isNewerThan(sevenTwoPatch()), "patch level does not make a release newer");
        assertTrue(sixOh.isBelow(6, 2));
        assertFalse(sixTwo.isBelow(6, 2));
        assertTrue(sixTwo.atLeast(6, 2));
        assertFalse(sixOh.atLeast(6, 2));
        assertEquals(seven, sevenTwoPatch(), "the patch level does not matter");
        assertEquals(seven.hashCode(), sevenTwoPatch().hashCode());
        assertNotEquals(seven, five);
    }

    private static RdbTarget sevenTwoPatch() {
        return RdbTarget.of("7.0.15");
    }
}
