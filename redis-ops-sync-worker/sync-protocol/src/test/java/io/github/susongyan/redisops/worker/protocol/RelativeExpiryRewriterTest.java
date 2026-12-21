package io.github.susongyan.redisops.worker.protocol;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** Unit tests for ADR-053 {@link RelativeExpiryRewriter}: relative TTLs become absolute on the source clock. */
class RelativeExpiryRewriterTest {
    private static final long T = 1_700_000_000_000L;
    private static final RelativeExpiryRewriter OLD_TARGET = new RelativeExpiryRewriter(true, false);
    private static final RelativeExpiryRewriter NEW_TARGET = new RelativeExpiryRewriter(true, true);

    @Test
    void expireAndPexpireBecomePexpireAtOnTheSourceClock() {
        CommandPlan plan = apply(42, cmd("EXPIRE", "k", "30"));
        RelativeExpiryRewriter.Outcome outcome = OLD_TARGET.rewrite(plan, T);
        assertEquals(List.of(List.of("PEXPIREAT", "k", "1700000030000")), texts(outcome.plan()));
        assertEquals(42, outcome.plan().commands().get(0).slot());
        assertEquals(1, outcome.candidates());
        assertEquals(1, outcome.rewritten());

        // Lower-case verb, as Lua propagation emits it, and milliseconds pass through unscaled.
        assertEquals(List.of(List.of("PEXPIREAT", "k", "1700000001500")),
                texts(OLD_TARGET.rewrite(apply(7, cmd("pexpire", "k", "1500")), T).plan()));
        // Same result on a 6.2+ target: PEXPIREAT is understood everywhere.
        assertEquals(List.of(List.of("PEXPIREAT", "k", "1700000030000")),
                texts(NEW_TARGET.rewrite(apply(1, cmd("EXPIRE", "k", "30")), T).plan()));
    }

    @Test
    void setexAndPlainSetSplitOnOldTargetsAndUsePxatOnNewOnes() {
        for (CommandPlan.PlannedCommand form : List.of(cmd("SETEX", "k", "30", "v"), cmd("PSETEX", "k", "30000", "v"),
                cmd("SET", "k", "v", "EX", "30"), cmd("set", "k", "v", "px", "30000"))) {
            RelativeExpiryRewriter.Outcome split = OLD_TARGET.rewrite(apply(5, form), T);
            assertEquals(List.of(List.of("SET", "k", "v"), List.of("PEXPIREAT", "k", "1700000030000")),
                    texts(split.plan()));
            assertEquals(5, split.plan().commands().get(0).slot());
            assertEquals(5, split.plan().commands().get(1).slot());
            assertEquals(1, split.candidates());
            assertEquals(1, split.rewritten());

            assertEquals(List.of(List.of("SET", "k", "v", "PXAT", "1700000030000")),
                    texts(NEW_TARGET.rewrite(apply(5, form), T).plan()));
        }
    }

    @Test
    void conditionalSetIsRewrittenInPlaceOnlyWherePxatExists() {
        // NX must survive: splitting into SET + PEXPIREAT would re-date a stale key the SET skipped.
        CommandPlan lock = apply(3, cmd("SET", "lock", "v", "EX", "30", "NX"));
        assertEquals(List.of(List.of("SET", "lock", "v", "PXAT", "1700000030000", "NX")),
                texts(NEW_TARGET.rewrite(lock, T).plan()));
        assertEquals(3, NEW_TARGET.rewrite(lock, T).plan().commands().get(0).slot());
        CommandPlan get = apply(3, cmd("SET", "k", "v", "GET", "XX", "PX", "1500"));
        assertEquals(List.of(List.of("SET", "k", "v", "GET", "XX", "PXAT", "1700000001500")),
                texts(NEW_TARGET.rewrite(get, T).plan()));

        // Below 6.2 NX and GET stay relative and are not even candidates (documented residual).
        for (CommandPlan kept : List.of(lock, get, apply(1, cmd("SET", "k", "v", "EX", "30", "GET")),
                apply(1, cmd("SET", "k", "v", "EX", "30", "NX", "GET")))) {
            RelativeExpiryRewriter.Outcome outcome = OLD_TARGET.rewrite(kept, T);
            assertSame(kept, outcome.plan());
            assertEquals(0, outcome.candidates());
        }
    }

    @Test
    void conditionalXxSetSplitsBelow62BecauseTheTargetKeyExistsWheneverTheSourceSDoes() {
        for (var form : List.of(Map.entry(cmd("SET", "k", "v", "EX", "30", "XX"), "1700000030000"),
                Map.entry(cmd("set", "k", "v", "XX", "PX", "1500"), "1700000001500"))) {
            RelativeExpiryRewriter.Outcome outcome = OLD_TARGET.rewrite(apply(6, form.getKey()), T);
            assertEquals(List.of(List.of("SET", "k", "v", "XX"), List.of("PEXPIREAT", "k", form.getValue())),
                    texts(outcome.plan()));
            assertEquals(6, outcome.plan().commands().get(0).slot());
            assertEquals(6, outcome.plan().commands().get(1).slot());
            assertEquals(1, outcome.candidates());
            assertEquals(1, outcome.rewritten());
        }
        // Without a source time the XX form is a candidate left relative, not dropped.
        CommandPlan xx = apply(6, cmd("SET", "k", "v", "EX", "30", "XX"));
        RelativeExpiryRewriter.Outcome unknown = OLD_TARGET.rewrite(xx, -1L);
        assertSame(xx, unknown.plan());
        assertEquals(1, unknown.candidates());
        // On a 6.2+ target XX is rewritten in place, as before.
        assertEquals(List.of(List.of("SET", "k", "v", "PXAT", "1700000030000", "XX")),
                texts(NEW_TARGET.rewrite(xx, T).plan()));
    }

    @Test
    void absoluteMalformedAndUnrecognizedFormsStayUntouched() {
        for (CommandPlan plan : List.of(
                apply(1, cmd("EXPIREAT", "k", "1700000030")),
                apply(1, cmd("PEXPIREAT", "k", "1700000030000")),
                apply(1, cmd("SET", "k", "v", "PXAT", "1700000030000")),
                apply(1, cmd("SET", "k", "v", "EXAT", "1700000030")),
                apply(1, cmd("SET", "k", "v", "KEEPTTL")),
                apply(1, cmd("SET", "k", "v")),
                apply(1, cmd("SET", "k", "v", "NX")),
                apply(1, cmd("SET", "k", "v", "GET", "KEEPTTL")),
                apply(1, cmd("SET", "k", "v", "EX", "abc")),
                apply(1, cmd("SET", "k", "v", "EX")),
                apply(1, cmd("SET", "k", "v", "EX", "30", "EX", "40")),
                apply(1, cmd("SET", "k", "v", "EX", "30", "FUTURE")),
                apply(1, cmd("SET", "k", "v", "EX", "9223372036854775807")),
                apply(1, cmd("PEXPIRE", "k", "9223372036854775807")),
                apply(1, cmd("EXPIRE", "k", "abc")),
                apply(1, cmd("EXPIRE", "k", "30", "NX")),
                apply(1, cmd("EXPIRE", "k")),
                apply(1, cmd("GETEX", "k", "EX", "30")),
                apply(1, cmd("INCR", "k")),
                apply(1, cmd("RESTORE", "k", "0", "payload", "REPLACE")),
                apply(1, cmd("RESTORE", "k", "-5", "payload")),
                apply(1, cmd("RESTORE", "k", "abc", "payload")),
                apply(1, cmd("RESTORE", "k", "60000", "payload", "ABSTTL", "REPLACE")),
                apply(1, cmd("RESTORE", "k", "60000")))) {
            for (RelativeExpiryRewriter rewriter : List.of(OLD_TARGET, NEW_TARGET)) {
                RelativeExpiryRewriter.Outcome outcome = rewriter.rewrite(plan, T);
                assertSame(plan, outcome.plan());
                assertEquals(0, outcome.candidates());
                assertEquals(0, outcome.rewritten());
            }
        }
    }

    @Test
    void restoreRelativeTtlBecomesAbsoluteWithAbsttlAppended() {
        CommandPlan restored = OLD_TARGET
                .rewrite(apply(9, cmd("RESTORE", "k", "60000", "payload", "REPLACE", "IDLETIME", "5")), T)
                .plan();
        assertEquals(List.of(List.of("RESTORE", "k", "1700000060000", "payload", "REPLACE", "IDLETIME", "5",
                "ABSTTL")), texts(restored));
        assertEquals(9, restored.commands().get(0).slot());
    }

    @Test
    void unknownSourceTimeCountsCandidatesWithoutChangingThePlan() {
        CommandPlan plan = new CommandPlan(CommandPlan.Disposition.APPLY, List.of(
                cmd(1, "SET", "a", "1", "EX", "5"), cmd(1, "INCR", "b"), cmd(1, "EXPIRE", "c", "10")), null);
        RelativeExpiryRewriter.Outcome outcome = OLD_TARGET.rewrite(plan, -1);
        assertSame(plan, outcome.plan());
        assertEquals(2, outcome.candidates());
        assertEquals(0, outcome.rewritten());
    }

    @Test
    void disabledRewriterNeverScans() {
        CommandPlan plan = apply(1, cmd("SET", "a", "1", "EX", "5"));
        RelativeExpiryRewriter.Outcome outcome = RelativeExpiryRewriter.DISABLED.rewrite(plan, T);
        assertSame(plan, outcome.plan());
        assertEquals(0, outcome.candidates());
        assertFalse(RelativeExpiryRewriter.DISABLED.enabled());
        assertTrue(OLD_TARGET.enabled());
        // Nor does it ask for the source's clock.
        java.util.concurrent.atomic.AtomicInteger asked = new java.util.concurrent.atomic.AtomicInteger();
        assertSame(plan, RelativeExpiryRewriter.DISABLED.rewrite(plan, () -> {
            asked.incrementAndGet();
            return T;
        }).plan());
        assertEquals(0, asked.get());
    }

    @Test
    void theSourceClockIsAskedOncePerCandidateAndOnlyForCandidates() {
        java.util.concurrent.atomic.AtomicInteger asked = new java.util.concurrent.atomic.AtomicInteger();
        java.util.function.LongSupplier clock = () -> {
            asked.incrementAndGet();
            return T;
        };
        // Nothing that can be rewritten — an unknown form, a conditional SET a target without PXAT leaves
        // alone: the clock is not asked for.
        OLD_TARGET.rewrite(apply(1, cmd("INCR", "a"), cmd("SET", "k", "v", "EX", "30", "NX"),
                cmd("SET", "k", "v", "EX", "abc")), clock);
        assertEquals(0, asked.get());
        // Once per candidate, never more.
        RelativeExpiryRewriter.Outcome outcome = OLD_TARGET.rewrite(
                apply(1, cmd("SET", "a", "1", "EX", "5"), cmd("INCR", "b"), cmd("EXPIRE", "c", "10")), clock);
        assertEquals(2, asked.get());
        assertEquals(2, outcome.rewritten());
        // And once per candidate when the answer is that the clock is unknown.
        asked.set(0);
        outcome = OLD_TARGET.rewrite(apply(1, cmd("SET", "a", "1", "EX", "5"), cmd("EXPIRE", "b", "10")), () -> {
            asked.incrementAndGet();
            return -1;
        });
        assertEquals(2, asked.get());
        assertEquals(2, outcome.candidates());
        assertEquals(0, outcome.rewritten());
    }

    @Test
    void eachCandidateIsDatedAtItsOwnOffsetAndTheResultKeepsIt() {
        List<Long> asked = new ArrayList<>();
        java.util.function.LongUnaryOperator clock = offset -> {
            asked.add(offset);
            return T + offset;
        };
        CommandPlan plan = new CommandPlan(CommandPlan.Disposition.APPLY, List.of(
                at(100, 1, "SET", "a", "1", "EX", "5"), at(200, 1, "INCR", "b"),
                at(300, 1, "EXPIRE", "c", "10"), at(400, 1, "SETEX", "d", "20", "v")), null);
        RelativeExpiryRewriter.Outcome outcome = OLD_TARGET.rewrite(plan, clock);
        assertEquals(List.of(100L, 300L, 400L), asked);
        assertEquals(List.of(
                List.of("SET", "a", "1"),
                List.of("PEXPIREAT", "a", "1700000005100"),
                List.of("INCR", "b"),
                List.of("PEXPIREAT", "c", "1700000010300"),
                List.of("SET", "d", "v"),
                List.of("PEXPIREAT", "d", "1700000020400")), texts(outcome.plan()));
        assertEquals(List.of(100L, 100L, 200L, 300L, 400L, 400L),
                outcome.plan().commands().stream().map(CommandPlan.PlannedCommand::sourceEndOffset).toList());

        // A command without an offset (not planned from a replication command) is asked for at -1: the
        // caller decides what that means.
        asked.clear();
        OLD_TARGET.rewrite(apply(1, cmd("SET", "a", "1", "EX", "5")), clock);
        assertEquals(List.of(-1L), asked);
        assertEquals(-1, new CommandPlan.PlannedCommand(1, List.of()).sourceEndOffset());
    }

    @Test
    void carriesRelativeTtlNamesASupersetOfWhatIsRewritten() {
        for (CommandPlan.PlannedCommand form : List.of(
                cmd("EXPIRE", "k", "30"), cmd("PEXPIRE", "k", "1500"), cmd("expire", "k", "30"),
                cmd("SETEX", "k", "30", "v"), cmd("PSETEX", "k", "30000", "v"),
                cmd("SET", "k", "v", "EX", "30"), cmd("SET", "k", "v", "PX", "30000"), cmd("set", "k", "v", "EX", "30"),
                cmd("SET", "k", "v", "EX", "30", "NX"), cmd("SET", "k", "v", "EX", "30", "XX"),
                cmd("SET", "k", "v", "GET", "XX", "PX", "1500"),
                cmd("RESTORE", "k", "60000", "payload"), cmd("RESTORE", "k", "60000", "payload", "REPLACE"))) {
            List<byte[]> args = form.rawArguments();
            ReplicationCommand command = new ReplicationCommand(
                    new String(args.get(0), StandardCharsets.US_ASCII), args, 0, 1);
            assertTrue(RelativeExpiryRewriter.carriesRelativeTtl(command), form.commandName());
            // The sampled set covers the rewritten one on either target: a candidate is sampled, whatever
            // the target makes of it.
            for (RelativeExpiryRewriter rewriter : List.of(OLD_TARGET, NEW_TARGET))
                assertTrue(RelativeExpiryRewriter.carriesRelativeTtl(command)
                        || rewriter.rewrite(apply(1, form), T).candidates() == 0);
        }
        // And nothing else is: the forms the rewriter leaves alone are not sampled.
        for (CommandPlan.PlannedCommand form : List.of(
                cmd("EXPIREAT", "k", "1700000030"), cmd("PEXPIREAT", "k", "1700000030000"),
                cmd("EXPIRE", "k", "30", "NX"), cmd("EXPIRE", "k", "abc"), cmd("EXPIRE", "k"),
                cmd("EXPIRE", "k", "9223372036854775807"), cmd("SET", "k", "v"), cmd("SET", "k", "v", "EX"),
                cmd("SET", "k", "v", "EX", "9223372036854775807"), cmd("SET", "k", "v", "PXAT", "1700000030000"),
                cmd("SET", "k", "v", "KEEPTTL"), cmd("SET", "k", "v", "EX", "30", "FUTURE"),
                cmd("SET", "k", "v", "EX", "30", "EX", "40"), cmd("SET", "k", "v"), cmd("SET", "k"),
                cmd("GETEX", "k", "EX", "30"), cmd("INCR", "k"), cmd("GET", "k"),
                cmd("RESTORE", "k", "0", "payload"), cmd("RESTORE", "k", "-5", "payload"),
                cmd("RESTORE", "k", "abc", "payload"), cmd("RESTORE", "k", "60000", "p", "ABSTTL"),
                cmd("RESTORE", "k", "60000"))) {
            List<byte[]> args = form.rawArguments();
            assertFalse(RelativeExpiryRewriter.carriesRelativeTtl(new ReplicationCommand(
                    new String(args.get(0), StandardCharsets.US_ASCII), args, 0, 1)), form.commandName());
        }
    }

    @Test
    void multiCommandPlansKeepOrderAndSlotsAndUntouchedPlansKeepTheirIdentity() {
        CommandPlan tx = new CommandPlan(CommandPlan.Disposition.APPLY, List.of(
                cmd(7, "SET", "{t}:a", "1", "EX", "5"), cmd(7, "INCR", "{t}:b"), cmd(7, "EXPIRE", "{t}:c", "10")),
                null);
        RelativeExpiryRewriter.Outcome outcome = OLD_TARGET.rewrite(tx, T);
        assertEquals(List.of(
                List.of("SET", "{t}:a", "1"),
                List.of("PEXPIREAT", "{t}:a", "1700000005000"),
                List.of("INCR", "{t}:b"),
                List.of("PEXPIREAT", "{t}:c", "1700000010000")), texts(outcome.plan()));
        for (CommandPlan.PlannedCommand command : outcome.plan().commands())
            assertEquals(7, command.slot());
        assertEquals(2, outcome.candidates());
        assertEquals(2, outcome.rewritten());

        CommandPlan untouched = apply(1, cmd("SET", "a", "1"), cmd(1, "INCR", "b"));
        assertSame(untouched, OLD_TARGET.rewrite(untouched, T).plan());
        CommandPlan skip = CommandPlan.skip();
        CommandPlan block = CommandPlan.block("BLOCKED_UNSUPPORTED_COMMAND");
        assertSame(skip, OLD_TARGET.rewrite(skip, T).plan());
        assertSame(block, OLD_TARGET.rewrite(block, T).plan());
    }

    private static CommandPlan apply(int slot, CommandPlan.PlannedCommand... commands) {
        List<CommandPlan.PlannedCommand> slotted = new ArrayList<>(commands.length);
        for (CommandPlan.PlannedCommand command : commands)
            slotted.add(new CommandPlan.PlannedCommand(slot, command.arguments()));
        return new CommandPlan(CommandPlan.Disposition.APPLY, slotted, null);
    }

    /** A planned command that came from the replication command ending at {@code endOffset}. */
    private static CommandPlan.PlannedCommand at(long endOffset, int slot, String... args) {
        List<byte[]> raw = new ArrayList<>(args.length);
        for (String arg : args)
            raw.add(arg.getBytes(StandardCharsets.UTF_8));
        return new CommandPlan.PlannedCommand(slot, raw, endOffset);
    }

    private static CommandPlan.PlannedCommand cmd(String... args) {
        return cmd(-1, args);
    }

    private static CommandPlan.PlannedCommand cmd(int slot, String... args) {
        List<byte[]> raw = new ArrayList<>(args.length);
        for (String arg : args)
            raw.add(arg.getBytes(StandardCharsets.UTF_8));
        return new CommandPlan.PlannedCommand(slot, raw);
    }

    private static List<List<String>> texts(CommandPlan plan) {
        return plan.commands().stream()
                .map(c -> c.arguments().stream().map(b -> new String(b, StandardCharsets.UTF_8)).toList())
                .toList();
    }
}
