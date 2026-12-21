package io.github.susongyan.redisops.sync.contract;

import static org.junit.jupiter.api.Assertions.*;

import java.util.Set;
import org.junit.jupiter.api.Test;

class SyncCommandPolicyTest {
    @Test
    void redis5TransactionsAreV3OnlyWithoutOpeningUntestedVersionLines() {
        for (String version : Set.of("v1", "v2", "v3")) {
            var policy = new SyncCommandPolicy(false, true, Set.of(), version);
            assertEquals(version.equals("v3"), policy.supportsMultiKeyRedisVersion(5, 0));
            assertEquals(!version.equals("v1"), policy.supportsMultiKeyRedisVersion(6, 2));
            assertEquals(!version.equals("v1"), policy.supportsMultiKeyRedisVersion(7, 4));
            assertFalse(policy.supportsMultiKeyRedisVersion(4, 0));
            assertFalse(policy.supportsMultiKeyRedisVersion(5, 1));
            assertFalse(policy.supportsMultiKeyRedisVersion(6, 0));
            assertFalse(policy.supportsMultiKeyRedisVersion(8, 0));
            assertTrue(SyncCommandCapabilities.classify("EVAL", false, policy).currentlyBlocked());
        }
    }
    @Test
    void normalizesAdditionalBlocksAndKeepsHardBlocksClosed() {
        var policy = new SyncCommandPolicy(false, true, Set.of("del", "eval"), "v1");

        assertTrue(policy.additionallyBlocks("DEL"));
        assertEquals("HARD_BLOCKED",
                SyncCommandCapabilities.classify("EVAL", false, policy).category());
        assertFalse(SyncCommandCapabilities.classify("EVAL", false, policy).configurable());
    }

    @Test
    void clusterDestructiveCommandsCannotBeEnabled() {
        var policy = new SyncCommandPolicy(true, true, Set.of(), "v1");

        var capability = SyncCommandCapabilities.classify("FLUSHALL", true, policy);
        assertTrue(capability.currentlyBlocked());
        assertFalse(capability.configurable());
    }

    @Test
    void destructiveCapabilitiesRemainBlockedRegardlessOfTopologyOrLegacyFlag() {
        for (boolean cluster : new boolean[]{false, true})
            for (boolean allowed : new boolean[]{false, true})
                for (String command : Set.of("FLUSHDB", "FLUSHALL")) {
                    var capability = SyncCommandCapabilities.classify(command, cluster,
                            new SyncCommandPolicy(allowed, true, Set.of(), "v1"));
                    assertEquals("HARD_BLOCKED", capability.category());
                    assertTrue(capability.currentlyBlocked());
                    assertFalse(capability.configurable());
                }
    }

    @Test
    void rejectsInvalidCommandNamesAndPolicyVersions() {
        assertThrows(IllegalArgumentException.class,
                () -> new SyncCommandPolicy(false, true, Set.of("DEL *"), "v1"));
        assertThrows(IllegalArgumentException.class,
                () -> new SyncCommandPolicy(false, true, Set.of(), "v999"));
    }

    @Test
    void multiKeyIsOptInAndMissingVersionsStayLegacy() {
        assertEquals("v1", new SyncCommandPolicy(false, true, Set.of(), null).policyVersion());
        assertFalse(SyncCommandPolicy.strict().supportsMultiKey());
        var newer = new SyncCommandPolicy(false, true, Set.of(), "v2");
        assertTrue(newer.supportsMultiKey());
        assertEquals("CONDITIONAL", SyncCommandCapabilities.classify("BITOP", true, newer).category());
        assertTrue(SyncCommandCapabilities.classify("BITOP", true, SyncCommandPolicy.strict()).currentlyBlocked());
    }

    @Test
    void transactionsRequireExplicitV3AndNeverEnableOriginalScripts() {
        for (String version : Set.of("v1", "v2")) {
            var legacy = new SyncCommandPolicy(false, true, Set.of(), version);
            assertFalse(legacy.supportsTransactions());
            assertTrue(SyncCommandCapabilities.classify("MULTI", false, legacy).currentlyBlocked());
        }
        var policy = new SyncCommandPolicy(false, true, Set.of(), "v3");
        assertTrue(policy.supportsTransactions());
        assertTrue(policy.supportsMultiKey());
        assertFalse(SyncCommandCapabilities.classify("MULTI", true, policy).currentlyBlocked());
        assertTrue(SyncCommandCapabilities.classify("EVAL", false, policy).currentlyBlocked());
    }

    @Test
    void adr044ScriptCacheMaintenanceIsIgnoredOnEveryTopologyAndPolicyVersion() {
        for (String version : Set.of("v1", "v2", "v3"))
            for (boolean cluster : new boolean[]{false, true})
                for (String command : Set.of("SCRIPT", "SCRIPT LOAD", "SCRIPT FLUSH", "SCRIPT FLUSH ASYNC")) {
                    // A policy cannot block it: like SELECT / PING / REPLCONF it never reaches the target.
                    var policy = new SyncCommandPolicy(true, true, Set.of("SCRIPT"), version);
                    var capability = SyncCommandCapabilities.classify(command, cluster, policy);
                    assertEquals("IGNORED", capability.category(), command);
                    assertFalse(capability.currentlyBlocked(), command);
                    assertFalse(capability.configurable(), command);
                }
        assertTrue(SyncCommandCapabilities.skipped("SCRIPT"));
        assertTrue(SyncCommandCapabilities.script("SCRIPT"));
        assertTrue(SyncCommandCapabilities.script("SCRIPT LOAD"));
        assertFalse(SyncCommandCapabilities.script("SCRIPTS"));
        assertFalse(SyncCommandCapabilities.script("EVAL"));
        assertTrue(SyncCommandCapabilities.all(true, SyncCommandPolicy.strict()).stream()
                .map(SyncCommandCapability::command)
                .collect(java.util.stream.Collectors.toSet())
                .contains("SCRIPT"));
    }

    @Test
    void unknownCommandsFailClosed() {
        var capability = SyncCommandCapabilities.classify("FUTURECMD", false, SyncCommandPolicy.strict());
        assertTrue(capability.currentlyBlocked());
        assertEquals("UNKNOWN_BLOCKED", capability.category());
    }

    @Test
    void exposesPlannerClassificationQueriesAsPartOfThePublishedContract() {
        assertTrue(SyncCommandCapabilities.singleKey("SET"));
        assertTrue(SyncCommandCapabilities.safeSplit("MSET"));
        assertTrue(SyncCommandCapabilities.hardBlocked("EVAL"));
        assertTrue(SyncCommandCapabilities.destructive("FLUSHDB"));
        assertTrue(SyncCommandCapabilities.destructive("SFLUSH"));
        assertTrue(SyncCommandCapabilities.keylessForward("PUBLISH"));
        assertTrue(SyncCommandCapabilities.keylessForward("FUNCTION LOAD"));
        assertTrue(SyncCommandCapabilities.skipped("REPLCONF"));
        assertFalse(SyncCommandCapabilities.singleKey("FUTURECMD"));
    }

    @Test
    void adr044SingleKeyAndConditionalMultiKeyAdditionsMatchPolicyVersions() {
        var v1 = SyncCommandPolicy.strict();
        var v3 = new SyncCommandPolicy(false, true, Set.of(), "v3");
        for (String command : Set.of("SETRANGE", "ZPOPMIN", "ZPOPMAX", "LPUSHX", "RPUSHX", "XCLAIM",
                "HPEXPIREAT", "HPERSIST", "HSETEX", "XDELEX", "XACKDEL")) {
            assertTrue(SyncCommandCapabilities.singleKey(command), command);
            var capability = SyncCommandCapabilities.classify(command, true, v1);
            assertEquals("SUPPORTED", capability.category(), command);
            assertFalse(capability.currentlyBlocked(), command);
        }
        for (String command : Set.of("ZRANGESTORE", "GEOSEARCHSTORE", "GEORADIUS", "GEORADIUSBYMEMBER")) {
            assertTrue(SyncCommandCapabilities.conditionalMultiKey(command), command);
            assertEquals("HARD_BLOCKED", SyncCommandCapabilities.classify(command, true, v1).category(), command);
            assertTrue(SyncCommandCapabilities.classify(command, true, v1).currentlyBlocked(), command);
            assertEquals("CONDITIONAL", SyncCommandCapabilities.classify(command, true, v3).category(), command);
            assertFalse(SyncCommandCapabilities.classify(command, true, v3).currentlyBlocked(), command);
        }
    }

    @Test
    void adr044KeylessForwardAndExplicitRejectionsAreClassifiedDeterministically() {
        var v3 = new SyncCommandPolicy(false, true, Set.of(), "v3");
        assertEquals("CONDITIONAL", SyncCommandCapabilities.classify("PUBLISH", false, v3).category());
        assertFalse(SyncCommandCapabilities.classify("PUBLISH", false, v3).currentlyBlocked());
        assertEquals("IGNORED", SyncCommandCapabilities.classify("PUBLISH", true, v3).category());
        assertFalse(SyncCommandCapabilities.classify("PUBLISH", true, v3).currentlyBlocked());
        var blockPublish = new SyncCommandPolicy(false, true, Set.of("PUBLISH"), "v3");
        assertEquals("POLICY_BLOCKED", SyncCommandCapabilities.classify("PUBLISH", false, blockPublish).category());
        assertTrue(SyncCommandCapabilities.classify("PUBLISH", true, blockPublish).currentlyBlocked());

        for (boolean cluster : new boolean[]{false, true}) {
            var load = SyncCommandCapabilities.classify("FUNCTION LOAD", cluster, v3);
            assertEquals("CONDITIONAL", load.category());
            assertFalse(load.currentlyBlocked());
        }
        var blockFunction = new SyncCommandPolicy(false, true, Set.of("FUNCTION"), "v3");
        assertEquals("POLICY_BLOCKED",
                SyncCommandCapabilities.classify("FUNCTION LOAD", false, blockFunction).category());
        assertTrue(SyncCommandCapabilities.classify("FUNCTION LOAD", true, blockFunction).currentlyBlocked());

        for (String command : Set.of("MOVE", "SWAPDB", "PFDEBUG", "RESTORE-ASKING", "MIGRATE", "MSETEX",
                "TRIMSLOTS", "FUNCTION DELETE", "FUNCTION FLUSH", "FUNCTION RESTORE", "SFLUSH")) {
            var capability = SyncCommandCapabilities.classify(command, false,
                    new SyncCommandPolicy(true, true, Set.of(), "v3"));
            assertEquals("HARD_BLOCKED", capability.category(), command);
            assertTrue(capability.currentlyBlocked(), command);
            assertFalse(capability.configurable(), command);
        }
        assertTrue(SyncCommandCapabilities.all(false, v3).stream()
                .map(SyncCommandCapability::command)
                .collect(java.util.stream.Collectors.toSet())
                .containsAll(Set.of("PUBLISH", "FUNCTION LOAD", "XCLAIM", "ZRANGESTORE", "SFLUSH", "MOVE")));
    }
}
