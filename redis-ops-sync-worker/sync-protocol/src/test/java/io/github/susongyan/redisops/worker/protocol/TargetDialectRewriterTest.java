package io.github.susongyan.redisops.worker.protocol;

import static io.github.susongyan.redisops.worker.protocol.RdbTestInput.listpack;
import static org.junit.jupiter.api.Assertions.*;

import io.github.susongyan.redisops.worker.protocol.RdbTestInput.Rdb;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Unit tests for ADR-045 Class A {@link TargetDialectRewriter} and {@link RdbLegacyEncoder#reencodeDumpPayload}. */
class TargetDialectRewriterTest {
    private static final RdbTarget V50 = RdbTarget.of("5.0.7");
    private static final RdbTarget V60 = RdbTarget.of("6.0.20");
    private static final RdbTarget V62 = RdbTarget.of("6.2.24");
    private static final RdbTarget V70 = RdbTarget.of("7.0.10");
    private static final RdbTarget V72 = RdbTarget.of("7.2.17");
    private static final RdbTarget V74 = RdbTarget.of("7.4.12");

    @Test
    void activationFollowsReleaseAndRdbThresholds() {
        assertFalse(TargetDialectRewriter.NOOP.active());
        // Same-version and upgrade migrations stay NOOP.
        assertSame(TargetDialectRewriter.NOOP, TargetDialectRewriter.forVersions(V50, V50));
        assertSame(TargetDialectRewriter.NOOP, TargetDialectRewriter.forVersions(V70, V70));
        assertSame(TargetDialectRewriter.NOOP, TargetDialectRewriter.forVersions(RdbTarget.of("7.0.15"), V70));
        assertSame(TargetDialectRewriter.NOOP, TargetDialectRewriter.forVersions(V50, V70));
        assertSame(TargetDialectRewriter.NOOP, TargetDialectRewriter.forVersions(V60, V62));
        // 6.0 -> 5.0 has no Class A syntax rewrite (KEEPTTL is Class B) and shares RDB v9.
        assertSame(TargetDialectRewriter.NOOP, TargetDialectRewriter.forVersions(V60, V50));
        // 8.0 -> 7.4 shares RDB v12 and is above 6.2.
        assertSame(TargetDialectRewriter.NOOP, TargetDialectRewriter.forVersions(RdbTarget.of("8.0.3"), V74));
        // Active pairs: 6.2 -> 5.0/6.0 (syntax only), 7.0 -> 6.2 (RESTORE only), 7.0 -> 5.0/6.0 (both), 7.4 -> 7.2
        // (RESTORE).
        assertTrue(TargetDialectRewriter.forVersions(V62, V50).active());
        assertTrue(TargetDialectRewriter.forVersions(V62, V60).active());
        assertTrue(TargetDialectRewriter.forVersions(V70, V62).active());
        assertTrue(TargetDialectRewriter.forVersions(V70, V50).active());
        assertTrue(TargetDialectRewriter.forVersions(V74, V72).active());
    }

    @Test
    void setPxatAndExatSplitIntoSetPlusAbsoluteExpirePreservingSlot() {
        TargetDialectRewriter rewriter = TargetDialectRewriter.forVersions(V70, V50);
        CommandPlan pxat = rewriter.rewrite(apply(42, cmd("SET", "k", "v", "PXAT", "1796627543135")));
        assertEquals(List.of(List.of("SET", "k", "v"), List.of("PEXPIREAT", "k", "1796627543135")), texts(pxat));
        assertEquals(42, pxat.commands().get(0).slot());
        assertEquals(42, pxat.commands().get(1).slot());

        // Lower-case command and flag (as Lua propagation can emit) and EXAT -> EXPIREAT without ms overflow.
        CommandPlan exat = rewriter.rewrite(apply(7, cmd("set", "k", "v", "exat", "9223372036854775807")));
        assertEquals(List.of(List.of("SET", "k", "v"), List.of("EXPIREAT", "k", "9223372036854775807")), texts(exat));
        assertEquals(7, exat.commands().get(0).slot());
        assertEquals(7, exat.commands().get(1).slot());

        // 6.2 -> 6.0 also rewrites PXAT/EXAT, while 7.0 -> 6.2 leaves them intact.
        CommandPlan sixTwoToSixOh = TargetDialectRewriter.forVersions(V62, V60)
                .rewrite(apply(1, cmd("SET", "k", "v", "PXAT", "1000")));
        assertEquals(List.of(List.of("SET", "k", "v"), List.of("PEXPIREAT", "k", "1000")), texts(sixTwoToSixOh));

        CommandPlan sevenToSixTwo = apply(1, cmd("SET", "k", "v", "PXAT", "1000"));
        assertSame(sevenToSixTwo, TargetDialectRewriter.forVersions(V70, V62).rewrite(sevenToSixTwo));
    }

    @Test
    void setOtherFormsAndInvalidTimestampsStayUntouched() {
        TargetDialectRewriter rewriter = TargetDialectRewriter.forVersions(V70, V50);
        for (CommandPlan plan : List.of(
                apply(1, cmd("SET", "k", "v")),
                apply(1, cmd("SET", "k", "v", "KEEPTTL")),
                apply(1, cmd("SET", "k", "v", "PX", "5000")),
                apply(1, cmd("SET", "k", "v", "EX", "5")),
                apply(1, cmd("SET", "k", "v", "NX", "PXAT", "1000")),
                apply(1, cmd("SET", "k", "v", "PXAT", "not-a-number")),
                apply(1, cmd("SET", "k", "v", "PXAT", "99999999999999999999999")))) {
            assertSame(plan, rewriter.rewrite(plan));
        }
    }

    @Test
    void xaddDropsOnlyNomkstreamBeforeIdAndNeverTouchesFieldsOrUnsupportedOptions() {
        TargetDialectRewriter rewriter = TargetDialectRewriter.forVersions(V70, V50);

        CommandPlan plain = rewriter.rewrite(apply(9, cmd("XADD", "s", "NOMKSTREAM", "1-0", "f", "v")));
        assertEquals(List.of(List.of("XADD", "s", "1-0", "f", "v")), texts(plain));
        assertEquals(9, plain.commands().get(0).slot());

        CommandPlan withMaxlenBefore = rewriter
                .rewrite(apply(9, cmd("XADD", "s", "MAXLEN", "=", "10", "nomkstream", "1-0", "f", "v")));
        assertEquals(List.of(List.of("XADD", "s", "MAXLEN", "=", "10", "1-0", "f", "v")), texts(withMaxlenBefore));

        CommandPlan withMaxlenAfter = rewriter
                .rewrite(apply(9, cmd("XADD", "s", "NOMKSTREAM", "MAXLEN", "~", "10", "*", "f", "v")));
        assertEquals(List.of(List.of("XADD", "s", "MAXLEN", "~", "10", "*", "f", "v")), texts(withMaxlenAfter));

        // Field or value literally named NOMKSTREAM must survive intact.
        CommandPlan fieldNamedNomkstream = rewriter
                .rewrite(apply(9, cmd("XADD", "s", "NOMKSTREAM", "1-0", "NOMKSTREAM", "NOMKSTREAM")));
        assertEquals(List.of(List.of("XADD", "s", "1-0", "NOMKSTREAM", "NOMKSTREAM")), texts(fieldNamedNomkstream));

        CommandPlan onlyFieldNamedNomkstream = apply(9, cmd("XADD", "s", "1-0", "NOMKSTREAM", "val"));
        assertSame(onlyFieldNamedNomkstream, rewriter.rewrite(onlyFieldNamedNomkstream));

        // MINID, LIMIT, 7.0 <ms>-*, 8.2+ options, or malformed arity stay untouched (fail closed).
        for (CommandPlan plan : List.of(
                apply(9, cmd("XADD", "s", "NOMKSTREAM", "MINID", "=", "1-0", "2-0", "f", "v")),
                apply(9, cmd("XADD", "s", "NOMKSTREAM", "MAXLEN", "~", "10", "LIMIT", "5", "2-0", "f", "v")),
                apply(9, cmd("XADD", "s", "NOMKSTREAM", "1700000000000-*", "f", "v")),
                apply(9, cmd("XADD", "s", "NOMKSTREAM", "KEEPREF", "1-0", "f", "v")),
                apply(9, cmd("XADD", "s", "NOMKSTREAM", "1-0", "orphan")))) {
            assertSame(plan, rewriter.rewrite(plan));
        }

        // 7.0 -> 6.2 target understands NOMKSTREAM natively.
        CommandPlan toSixTwo = apply(9, cmd("XADD", "s", "NOMKSTREAM", "1-0", "f", "v"));
        assertSame(toSixTwo, TargetDialectRewriter.forVersions(V70, V62).rewrite(toSixTwo));
    }

    @Test
    void lmoveRightLeftBecomesRpoplpushWhileOtherDirectionsStayUntouched() {
        TargetDialectRewriter rewriter = TargetDialectRewriter.forVersions(V70, V50);
        CommandPlan rl = rewriter.rewrite(apply(33, cmd("LMOVE", "{a}:src", "{a}:dst", "right", "LEFT")));
        assertEquals(List.of(List.of("RPOPLPUSH", "{a}:src", "{a}:dst")), texts(rl));
        assertEquals(33, rl.commands().get(0).slot());

        for (CommandPlan other : List.of(
                apply(33, cmd("LMOVE", "{a}:src", "{a}:dst", "LEFT", "RIGHT")),
                apply(33, cmd("LMOVE", "{a}:src", "{a}:dst", "LEFT", "LEFT")),
                apply(33, cmd("LMOVE", "{a}:src", "{a}:dst", "RIGHT", "RIGHT")),
                apply(33, cmd("LMOVE", "{a}:src", "{a}:dst", "RIGHT", "LEFT", "EXTRA")))) {
            assertSame(other, rewriter.rewrite(other));
        }
        CommandPlan toSixTwo = apply(33, cmd("LMOVE", "{a}:src", "{a}:dst", "RIGHT", "LEFT"));
        assertSame(toSixTwo, TargetDialectRewriter.forVersions(V70, V62).rewrite(toSixTwo));
    }

    @Test
    void xgroupEntriesReadIsExcludedAndStaysUntouched() {
        TargetDialectRewriter rewriter = TargetDialectRewriter.forVersions(V70, V50);
        CommandPlan setid = apply(5, cmd("XGROUP", "SETID", "s", "g", "1-0", "ENTRIESREAD", "3"));
        CommandPlan create = apply(5, cmd("XGROUP", "CREATE", "s", "g", "0-0", "MKSTREAM", "ENTRIESREAD", "0"));
        assertSame(setid, rewriter.rewrite(setid));
        assertSame(create, rewriter.rewrite(create));
    }

    @Test
    void restoreReencodesFooterAndIncompatibleEncodingsWhileKeepingOptions() {
        // String dump from RDB v10 -> target 5.0 (RDB v9): object untouched, footer becomes 9 with fresh CRC64.
        byte[] stringObj = object(RdbStreamParser.TYPE_STRING, rdb -> rdb.string("hello"));
        byte[] v10String = dumpPayload(stringObj, 10);
        TargetDialectRewriter sevenToFive = TargetDialectRewriter.forVersions(V70, V50);
        CommandPlan rewrittenStr = sevenToFive.rewrite(apply(12, rawCmd(
                bytes("RESTORE"), bytes("k:str"), bytes("60000"), v10String,
                bytes("REPLACE"), bytes("ABSTTL"), bytes("FREQ"), bytes("5"))));
        List<byte[]> strArgs = rewrittenStr.commands().get(0).arguments();
        assertEquals(8, strArgs.size());
        assertEquals("REPLACE", new String(strArgs.get(4), StandardCharsets.US_ASCII));
        assertEquals("ABSTTL", new String(strArgs.get(5), StandardCharsets.US_ASCII));
        assertEquals("FREQ", new String(strArgs.get(6), StandardCharsets.US_ASCII));
        assertEquals("5", new String(strArgs.get(7), StandardCharsets.US_ASCII));
        byte[] outStr = strArgs.get(3);
        assertEquals(9, dumpVersion(outStr));
        assertValidCrc(outStr);
        assertArrayEquals(stringObj, dumpObject(outStr));

        // Hash listpack (type 16, RDB v10) -> target 6.2 (RDB v9): converted to plain hash (type 4) + footer 9.
        byte[] hashLpObj = object(RdbStreamParser.TYPE_HASH_LISTPACK, rdb -> rdb.string(
                listpack("f1", "v1", "f2", "v2")));
        byte[] v10Hash = dumpPayload(hashLpObj, 10);
        CommandPlan rewrittenHash = TargetDialectRewriter.forVersions(V70, V62).rewrite(apply(12, rawCmd(
                bytes("RESTORE"), bytes("k:hash"), bytes("0"), v10Hash, bytes("REPLACE"))));
        byte[] outHash = rewrittenHash.commands().get(0).arguments().get(3);
        assertEquals(9, dumpVersion(outHash));
        assertValidCrc(outHash);
        assertEquals(RdbStreamParser.TYPE_HASH, outHash[0] & 0xff);

        // Set listpack (type 20, RDB v11) -> target 7.0 (RDB v10): converted to plain set (type 2) + footer 10.
        byte[] setLpObj = object(RdbStreamParser.TYPE_SET_LISTPACK, rdb -> rdb.string(
                listpack("m1", "m2")));
        byte[] v11Set = dumpPayload(setLpObj, 11);
        CommandPlan rewrittenSet = TargetDialectRewriter.forVersions(V72, V70).rewrite(apply(12, rawCmd(
                bytes("RESTORE"), bytes("k:set"), bytes("0"), v11Set)));
        byte[] outSet = rewrittenSet.commands().get(0).arguments().get(3);
        assertEquals(10, dumpVersion(outSet));
        assertValidCrc(outSet);
        assertEquals(RdbStreamParser.TYPE_SET, outSet[0] & 0xff);

        // Hash listpack (type 16, RDB v11) -> target 7.0 (RDB v10): 7.0 loads type 16 natively, only footer changes.
        byte[] v11Hash = dumpPayload(hashLpObj, 11);
        CommandPlan keptHash = TargetDialectRewriter.forVersions(V72, V70).rewrite(apply(12, rawCmd(
                bytes("RESTORE"), bytes("k:hash70"), bytes("0"), v11Hash)));
        byte[] outHash70 = keptHash.commands().get(0).arguments().get(3);
        assertEquals(10, dumpVersion(outHash70));
        assertValidCrc(outHash70);
        assertArrayEquals(hashLpObj, dumpObject(outHash70));

        // Already-compatible v9 payload on 7.0 -> 5.0 passes through with zero re-encoding.
        byte[] v9String = dumpPayload(stringObj, 9);
        CommandPlan alreadyV9 = apply(12, rawCmd(bytes("RESTORE"), bytes("k:v9"), bytes("0"), v9String));
        assertSame(alreadyV9, sevenToFive.rewrite(alreadyV9));
    }

    @Test
    void restoreFailsClosedOnUnconvertibleTypesAndCorruptPayloads() {
        TargetDialectRewriter sevenToFive = TargetDialectRewriter.forVersions(V70, V50);

        // Stream v2 (type 19) cannot be re-encoded for 5.0: throws UnsupportedTargetEncodingException naming key.
        byte[] streamV2 = dumpPayload(new byte[]{RdbStreamParser.TYPE_STREAM_LISTPACKS_2, 0}, 10);
        UnsupportedTargetEncodingException unsupported = assertThrows(UnsupportedTargetEncodingException.class,
                () -> sevenToFive.rewrite(apply(1, rawCmd(bytes("RESTORE"), bytes("k:stream"), bytes("0"), streamV2))));
        assertEquals(RdbStreamParser.TYPE_STREAM_LISTPACKS_2, unsupported.rdbType());
        assertTrue(unsupported.getMessage().contains("; key=k:stream"), unsupported.getMessage());

        // Hash field expiration (type 24, RDB v12) cannot be re-encoded for 7.2 (RDB v11).
        byte[] hashEx = dumpPayload(new byte[]{RdbStreamParser.TYPE_HASH_METADATA, 0}, 12);
        UnsupportedTargetEncodingException hashExError = assertThrows(UnsupportedTargetEncodingException.class,
                () -> TargetDialectRewriter.forVersions(V74, V72)
                        .rewrite(apply(1, rawCmd(bytes("RESTORE"), bytes("k:hex"), bytes("0"), hashEx))));
        assertEquals(RdbStreamParser.TYPE_HASH_METADATA, hashExError.rdbType());
        assertTrue(hashExError.getMessage().contains("; key=k:hex"), hashExError.getMessage());

        // Bad CRC64 fails closed before decoding.
        byte[] badCrc = dumpPayload(object(RdbStreamParser.TYPE_STRING, rdb -> rdb.string("hello")), 10);
        badCrc[badCrc.length - 1] ^= 0x01;
        RespProtocolException crcErr = assertThrows(RespProtocolException.class,
                () -> sevenToFive.rewrite(apply(1, rawCmd(bytes("RESTORE"), bytes("k:crc"), bytes("0"), badCrc))));
        assertTrue(crcErr.getMessage().contains("CRC64 mismatch"), crcErr.getMessage());
        assertTrue(crcErr.getMessage().contains("; key=k:crc"), crcErr.getMessage());

        // Truncated payload (< 11 bytes) fails closed.
        RespProtocolException truncErr = assertThrows(RespProtocolException.class,
                () -> sevenToFive.rewrite(apply(1, rawCmd(bytes("RESTORE"), bytes("k:short"), bytes("0"),
                        new byte[]{0, 1, 2}))));
        assertTrue(truncErr.getMessage().contains("truncated"), truncErr.getMessage());
        assertTrue(truncErr.getMessage().contains("; key=k:short"), truncErr.getMessage());
    }

    @Test
    void rewritesInsideMultiCommandTransactionPlanAndLeavesNonApplyPlansUntouched() {
        TargetDialectRewriter rewriter = TargetDialectRewriter.forVersions(V70, V50);
        CommandPlan tx = new CommandPlan(CommandPlan.Disposition.APPLY, List.of(
                cmd(10, "SET", "{t}:a", "1", "PXAT", "1796627543135"),
                cmd(10, "INCR", "{t}:b"),
                cmd(10, "LMOVE", "{t}:l1", "{t}:l2", "RIGHT", "LEFT"),
                cmd(10, "XADD", "{t}:s", "NOMKSTREAM", "1-0", "f", "v")), null);
        CommandPlan rewritten = rewriter.rewrite(tx);
        assertEquals(List.of(
                List.of("SET", "{t}:a", "1"),
                List.of("PEXPIREAT", "{t}:a", "1796627543135"),
                List.of("INCR", "{t}:b"),
                List.of("RPOPLPUSH", "{t}:l1", "{t}:l2"),
                List.of("XADD", "{t}:s", "1-0", "f", "v")), texts(rewritten));
        for (var c : rewritten.commands())
            assertEquals(10, c.slot());

        CommandPlan skip = CommandPlan.skip();
        CommandPlan block = CommandPlan.block("BLOCKED_UNSUPPORTED_COMMAND");
        assertSame(skip, rewriter.rewrite(skip));
        assertSame(block, rewriter.rewrite(block));
    }

    @Test
    void adr053RewrittenCommandsKeepTheSourceCommandsOffset() {
        TargetDialectRewriter rewriter = TargetDialectRewriter.forVersions(V70, V50);
        CommandPlan plan = new CommandPlan(CommandPlan.Disposition.APPLY, List.of(
                at(500, "SET", "{t}:a", "1", "PXAT", "1796627543135"),
                at(600, "INCR", "{t}:b"),
                at(700, "LMOVE", "{t}:l1", "{t}:l2", "RIGHT", "LEFT"),
                at(800, "XADD", "{t}:s", "NOMKSTREAM", "1-0", "f", "v")), null);
        CommandPlan rewritten = rewriter.rewrite(plan);
        assertEquals(List.of(500L, 500L, 600L, 700L, 800L),
                rewritten.commands().stream().map(CommandPlan.PlannedCommand::sourceEndOffset).toList());
    }

    private static CommandPlan.PlannedCommand at(long endOffset, String... args) {
        List<byte[]> raw = new ArrayList<>(args.length);
        for (String arg : args)
            raw.add(bytes(arg));
        return new CommandPlan.PlannedCommand(10, raw, endOffset);
    }

    private static CommandPlan apply(int slot, CommandPlan.PlannedCommand command) {
        return new CommandPlan(CommandPlan.Disposition.APPLY, List.of(
                new CommandPlan.PlannedCommand(slot, command.arguments())), null);
    }

    private static CommandPlan.PlannedCommand cmd(String... args) {
        return cmd(-1, args);
    }

    private static CommandPlan.PlannedCommand cmd(int slot, String... args) {
        List<byte[]> raw = new ArrayList<>(args.length);
        for (String arg : args)
            raw.add(bytes(arg));
        return new CommandPlan.PlannedCommand(slot, raw);
    }

    private static CommandPlan.PlannedCommand rawCmd(byte[]... args) {
        return new CommandPlan.PlannedCommand(-1, List.of(args));
    }

    private static List<List<String>> texts(CommandPlan plan) {
        return plan.commands().stream()
                .map(c -> c.arguments().stream().map(b -> new String(b, StandardCharsets.UTF_8)).toList())
                .toList();
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] object(int type, java.util.function.Consumer<Rdb> body) {
        Rdb rdb = new Rdb();
        rdb.write(type);
        body.accept(rdb);
        return rdb.raw();
    }

    private static byte[] dumpPayload(byte[] object, int rdbVersion) {
        ByteArrayOutputStream out = new ByteArrayOutputStream(object.length + 10);
        out.writeBytes(object);
        out.write(rdbVersion & 0xff);
        out.write((rdbVersion >>> 8) & 0xff);
        byte[] withoutCrc = out.toByteArray();
        long crc = RedisCrc64.calculate(withoutCrc);
        for (int i = 0; i < 8; i++)
            out.write((int) (crc >>> (8 * i)) & 0xff);
        return out.toByteArray();
    }

    private static int dumpVersion(byte[] payload) {
        int footer = payload.length - 10;
        return (payload[footer] & 0xff) | ((payload[footer + 1] & 0xff) << 8);
    }

    private static byte[] dumpObject(byte[] payload) {
        byte[] obj = new byte[payload.length - 10];
        System.arraycopy(payload, 0, obj, 0, obj.length);
        return obj;
    }

    private static void assertValidCrc(byte[] payload) {
        int crcOffset = payload.length - 8;
        long expected = RedisCrc64.update(0L, payload, 0, crcOffset);
        long actual = 0L;
        for (int i = 0; i < 8; i++)
            actual |= (payload[crcOffset + i] & 0xffL) << (8 * i);
        assertEquals(expected, actual, "CRC64 mismatch in rewritten dump payload");
    }
}
