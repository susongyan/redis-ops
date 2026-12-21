package io.github.susongyan.redisops.worker.protocol;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.function.LongSupplier;
import java.util.function.LongUnaryOperator;

/**
 * Rewrites relative-expiry commands into absolute ones on the source's clock (ADR-053).
 *
 * <p>
 * Redis releases below 7.0 propagate {@code EXPIRE}, {@code PEXPIRE}, {@code SET … EX|PX}, {@code SETEX},
 * {@code PSETEX} and {@code RESTORE key <ttl>} with the <em>relative</em> duration the client asked for, so a
 * replica that applies the command late (backlog, spool replay) starts the TTL late by exactly its lag. This
 * rewriter turns each of them into the absolute timestamp at which the key must expire, computed from the
 * source's wall clock when <em>that</em> command was received by the worker, looked up by the command's
 * {@link CommandPlan.PlannedCommand#sourceEndOffset() replication offset}. That is a late bound — the target
 * key never expires before the source's; a timestamp already in the past makes the target drop the key, which
 * is what the source has already done. 7.0+ sources already propagate absolute forms ({@code PEXPIREAT},
 * {@code SET … PXAT}); those pass through untouched, as does every malformed or unrecognized command. The
 * rewriter never throws, never reads the target and never compares with the current time; every emitted command
 * keeps the original's slot and source offset.
 *
 * <p>
 * Forms, with {@code T = source time at the command's offset}:
 * <ul>
 * <li>{@code EXPIRE key s} / {@code PEXPIRE key ms} → {@code PEXPIREAT key T+ms}</li>
 * <li>{@code SETEX key s v} / {@code PSETEX key ms v} / {@code SET key v EX n|PX n} →
 * {@code SET key v PXAT T+ms} when the target is at least 6.2, otherwise {@code SET key value} +
 * {@code PEXPIREAT key T+ms}</li>
 * <li>{@code SET key v … EX n|PX n … XX} → on targets at least 6.2 the pair is replaced in place by
 * {@code PXAT T+ms}, so the condition stays atomic; below 6.2 it is split into {@code SET key value XX} +
 * {@code PEXPIREAT key T+ms}, which holds because the source's key existed and so, by the late bound, does
 * the target's</li>
 * <li>{@code SET key v … EX n|PX n …} with {@code NX} or {@code GET} on a target below 6.2 → left relative:
 * splitting an {@code NX} would let {@code PEXPIREAT} re-date a stale key the {@code SET} skipped</li>
 * <li>{@code RESTORE key ttl payload [options]} with {@code ttl > 0} and no {@code ABSTTL} → ttl becomes
 * {@code T+ms} and {@code ABSTTL} is appended</li>
 * </ul>
 *
 * <p>
 * A plan that needs no change is returned as the same instance. {@link Outcome#candidates()} counts the
 * well-formed relative forms seen; {@link Outcome#rewritten()} those actually rewritten. The difference is
 * commands that arrived without a usable source time ({@code < 0}).
 */
public final class RelativeExpiryRewriter {
    /** {@code enabled == false}: never scans arguments. */
    public static final RelativeExpiryRewriter DISABLED = new RelativeExpiryRewriter(false, false);

    /** The plan to apply, plus how many relative-expiry commands were seen and how many were rewritten. */
    public record Outcome(CommandPlan plan, int candidates, int rewritten) {
    }

    private record Attempt(List<CommandPlan.PlannedCommand> replacement, boolean candidate) {
    }

    private static final Attempt UNTOUCHED = new Attempt(null, false);
    private static final Attempt NO_TIME = new Attempt(null, true);

    /**
     * The relative TTL of a {@code SET key value [options]}: where the {@code EX|PX} pair sits and what else came with
     * it.
     */
    private record SetExpiry(int optionAt, boolean millis, boolean nx, boolean xx, boolean get) {
        boolean conditional() {
            return nx || xx || get;
        }
    }

    private static final int EXPIRE = 0, PEXPIRE = 1, SETEX = 2, PSETEX = 3, SET = 4, RESTORE = 5;
    /** Lower-cased: {@link #verb} compares the lower-cased token byte by byte, allocating nothing. */
    private static final byte[][] VERBS = {
            ascii("expire"), ascii("pexpire"), ascii("setex"), ascii("psetex"), ascii("set"), ascii("restore"),};

    private static final byte[] CMD_SET = ascii("SET");
    private static final byte[] CMD_PEXPIREAT = ascii("PEXPIREAT");
    private static final byte[] CMD_PXAT = ascii("PXAT");
    private static final byte[] CMD_XX = ascii("XX");
    private static final byte[] CMD_ABSTTL = ascii("ABSTTL");

    private final boolean enabled;
    private final boolean targetSupportsSetAbsoluteTtl;

    public RelativeExpiryRewriter(boolean enabled, boolean targetSupportsSetAbsoluteTtl) {
        this.enabled = enabled;
        this.targetSupportsSetAbsoluteTtl = targetSupportsSetAbsoluteTtl;
    }

    public boolean enabled() {
        return enabled;
    }

    /**
     * Whether {@code command} carries a relative TTL that {@link #rewrite} could date, whatever the target:
     * the receive-time index of the worker samples exactly these commands, so the sampled set is a superset
     * of the rewritten one by construction. Pure and never throws; reads the command's own arrays without
     * cloning, and allocates nothing for a command that is not one of them.
     */
    public static boolean carriesRelativeTtl(ReplicationCommand command) {
        List<byte[]> args = command.rawArguments();
        if (args.isEmpty())
            return false;
        return carriesRelativeTtl(verb(args.get(0)), args);
    }

    /** Same, {@code verb} being the index {@link #verb} made of the command name. */
    static boolean carriesRelativeTtl(int verb, List<byte[]> args) {
        return switch (verb) {
            case EXPIRE, PEXPIRE -> args.size() == 3 && deltaMillis(args.get(2), verb == PEXPIRE) != null;
            case SETEX, PSETEX -> args.size() == 4 && deltaMillis(args.get(2), verb == PSETEX) != null;
            case SET -> relativeSetExpiry(args) != null;
            case RESTORE -> relativeRestoreTtl(args) > 0;
            default -> false;
        };
    }

    /** Rewrites the relative-expiry commands of an {@link CommandPlan.Disposition#APPLY} plan at one source time. */
    public Outcome rewrite(CommandPlan plan, long sourceTimeMillis) {
        return rewrite(plan, offset -> sourceTimeMillis);
    }

    /** Same, {@code sourceTimeMillis} being asked only once a relative TTL is seen. */
    public Outcome rewrite(CommandPlan plan, LongSupplier sourceTimeMillis) {
        return rewrite(plan, offset -> sourceTimeMillis.getAsLong());
    }

    /**
     * Rewrites the relative-expiry commands of an {@link CommandPlan.Disposition#APPLY} plan, asking
     * {@code sourceTime} for the source's clock at the replication offset each candidate was received at.
     * {@code < 0} means the source clock is unknown: candidates are only counted. A plan without a candidate
     * costs no lookup.
     */
    public Outcome rewrite(CommandPlan plan, LongUnaryOperator sourceTime) {
        if (!enabled || plan.disposition() != CommandPlan.Disposition.APPLY || plan.commands().isEmpty())
            return new Outcome(plan, 0, 0);
        List<CommandPlan.PlannedCommand> commands = plan.commands();
        List<CommandPlan.PlannedCommand> rewritten = null;
        int candidates = 0;
        int count = 0;
        for (int i = 0; i < commands.size(); i++) {
            CommandPlan.PlannedCommand original = commands.get(i);
            Attempt attempt = rewriteCommand(original, sourceTime);
            if (attempt.replacement() == null) {
                if (attempt.candidate())
                    candidates++;
                if (rewritten != null)
                    rewritten.add(original);
                continue;
            }
            candidates++;
            count++;
            if (rewritten == null) {
                rewritten = new ArrayList<>(commands.size() + 1);
                for (int j = 0; j < i; j++)
                    rewritten.add(commands.get(j));
            }
            rewritten.addAll(attempt.replacement());
        }
        return rewritten == null
                ? new Outcome(plan, candidates, count)
                : new Outcome(new CommandPlan(plan.disposition(), List.copyOf(rewritten), plan.reason()),
                        candidates, count);
    }

    private Attempt rewriteCommand(CommandPlan.PlannedCommand command, LongUnaryOperator sourceTime) {
        List<byte[]> args = command.rawArguments();
        // The shortest form is EXPIRE key s.
        if (args.size() < 3)
            return UNTOUCHED;
        int verb = verb(args.get(0));
        if (!carriesRelativeTtl(verb, args))
            return UNTOUCHED;
        return switch (verb) {
            case EXPIRE, PEXPIRE -> expireAt(command, args.get(1), deltaMillis(args.get(2), verb == PEXPIRE),
                    sourceTime);
            case SETEX, PSETEX -> setWithAbsoluteTtl(command, args.get(1), args.get(3),
                    deltaMillis(args.get(2), verb == PSETEX), sourceTime);
            case SET -> rewriteSet(command, args, sourceTime);
            case RESTORE -> rewriteRestore(command, args, sourceTime);
            default -> UNTOUCHED;
        };
    }

    private Attempt expireAt(CommandPlan.PlannedCommand command, byte[] key, Long delta,
            LongUnaryOperator sourceTime) {
        if (delta == null)
            return UNTOUCHED;
        return absolute(command, delta, sourceTime, absolute -> new Attempt(
                List.of(command.withArguments(command.slot(), List.of(CMD_PEXPIREAT, key, ascii(absolute)))),
                true));
    }

    private Attempt setWithAbsoluteTtl(CommandPlan.PlannedCommand command, byte[] key, byte[] value, Long delta,
            LongUnaryOperator sourceTime) {
        if (delta == null)
            return UNTOUCHED;
        return absolute(command, delta, sourceTime,
                absolute -> setWithAbsoluteTtl(command, key, value, absolute));
    }

    private Attempt rewriteSet(CommandPlan.PlannedCommand command, List<byte[]> args, LongUnaryOperator sourceTime) {
        SetExpiry expiry = relativeSetExpiry(args);
        if (expiry == null)
            return UNTOUCHED;
        boolean below62 = !targetSupportsSetAbsoluteTtl && expiry.conditional();
        if (below62 && !(expiry.xx() && !expiry.nx() && !expiry.get()))
            // NX or GET on a target without PXAT stays relative (documented residual): not a candidate.
            return UNTOUCHED;
        return absolute(command, deltaMillis(args.get(expiry.optionAt() + 1), expiry.millis()), sourceTime,
                absolute -> {
                    if (!expiry.conditional())
                        return setWithAbsoluteTtl(command, args.get(1), args.get(2), absolute);
                    if (!below62) {
                        List<byte[]> rebuilt = new ArrayList<>(args);
                        rebuilt.set(expiry.optionAt(), CMD_PXAT);
                        rebuilt.set(expiry.optionAt() + 1, ascii(absolute));
                        return new Attempt(List.of(command.withArguments(command.slot(), rebuilt)), true);
                    }
                    int slot = command.slot();
                    return new Attempt(List.of(
                            command.withArguments(slot, List.of(CMD_SET, args.get(1), args.get(2), CMD_XX)),
                            command.withArguments(slot,
                                    List.of(CMD_PEXPIREAT, args.get(1), ascii(absolute)))),
                            true);
                });
    }

    private Attempt rewriteRestore(CommandPlan.PlannedCommand command, List<byte[]> args,
            LongUnaryOperator sourceTime) {
        long ttl = relativeRestoreTtl(args);
        if (ttl <= 0)
            return UNTOUCHED;
        return absolute(command, ttl, sourceTime, absolute -> {
            List<byte[]> rebuilt = new ArrayList<>(args.size() + 1);
            rebuilt.addAll(args);
            rebuilt.set(2, ascii(absolute));
            rebuilt.add(CMD_ABSTTL);
            return new Attempt(List.of(command.withArguments(command.slot(), rebuilt)), true);
        });
    }

    private interface Absolute {
        Attempt apply(long absolute);
    }

    /**
     * {@code source time at the command's offset + delta}, handed to {@code next}; an unknown source time
     * ({@code < 0}) makes the command a candidate left as is, an overflow leaves it out entirely.
     */
    private static Attempt absolute(CommandPlan.PlannedCommand command, Long delta, LongUnaryOperator sourceTime,
            Absolute next) {
        if (delta == null)
            return UNTOUCHED;
        long sourceTimeMillis = sourceTime.applyAsLong(command.sourceEndOffset());
        Long absolute = absoluteMillis(sourceTimeMillis, delta);
        if (absolute == null)
            return sourceTimeMillis < 0 ? NO_TIME : UNTOUCHED;
        return next.apply(absolute);
    }

    /**
     * The relative TTL of a {@code SET key value [options]}, or {@code null} when there is none to date: no
     * {@code EX|PX} pair, an already absolute or kept TTL, an option this rewriter does not know (fail
     * closed, the target judges), or a duration that is not a long.
     */
    private static SetExpiry relativeSetExpiry(List<byte[]> args) {
        if (args.size() < 3)
            return null;
        int optionAt = -1;
        boolean millis = false, nx = false, xx = false, get = false;
        int i = 3;
        while (i < args.size()) {
            String option = asciiUpper(args.get(i));
            switch (option == null ? "" : option) {
                case "EX", "PX" -> {
                    if (optionAt >= 0 || i + 1 >= args.size())
                        return null;
                    optionAt = i;
                    millis = "PX".equals(option);
                    i += 2;
                }
                case "EXAT", "PXAT", "KEEPTTL" -> {
                    // Already absolute or keeping the old TTL: nothing to do.
                    return null;
                }
                case "NX" -> {
                    nx = true;
                    i++;
                }
                case "XX" -> {
                    xx = true;
                    i++;
                }
                case "GET" -> {
                    get = true;
                    i++;
                }
                default -> {
                    return null;
                }
            }
        }
        if (optionAt < 0 || deltaMillis(args.get(optionAt + 1), millis) == null)
            return null;
        return new SetExpiry(optionAt, millis, nx, xx, get);
    }

    /** The relative TTL of a {@code RESTORE key ttl payload [options]}, or {@code -1} when there is none to date. */
    private static long relativeRestoreTtl(List<byte[]> args) {
        if (args.size() < 4)
            return -1;
        Long ttl = parseSignedLong(args.get(2));
        if (ttl == null || ttl <= 0)
            return -1;
        for (int i = 4; i < args.size(); i++) {
            if ("ABSTTL".equals(asciiUpper(args.get(i))))
                return -1;
        }
        return ttl;
    }

    /**
     * Which of the verbs this rewriter knows {@code token} names, case-insensitively, or {@code -1}: allocates nothing.
     */
    static int verb(byte[] token) {
        for (int v = 0; v < VERBS.length; v++) {
            byte[] verb = VERBS[v];
            if (verb.length != token.length)
                continue;
            int i = 0;
            while (i < verb.length && asciiLower(token[i]) == verb[i])
                i++;
            if (i == verb.length)
                return v;
        }
        return -1;
    }

    private static byte asciiLower(byte b) {
        return b >= 'A' && b <= 'Z' ? (byte) (b + 32) : b;
    }

    private Attempt setWithAbsoluteTtl(CommandPlan.PlannedCommand command, byte[] key, byte[] value,
            long absolute) {
        byte[] timestamp = ascii(absolute);
        int slot = command.slot();
        return targetSupportsSetAbsoluteTtl
                ? new Attempt(List.of(command.withArguments(slot,
                        List.of(CMD_SET, key, value, CMD_PXAT, timestamp))), true)
                : new Attempt(List.of(
                        command.withArguments(slot, List.of(CMD_SET, key, value)),
                        command.withArguments(slot, List.of(CMD_PEXPIREAT, key, timestamp))), true);
    }

    /** Relative duration in milliseconds, or {@code null} when the token is not a valid duration. */
    private static Long deltaMillis(byte[] token, boolean millis) {
        Long value = parseSignedLong(token);
        if (value == null)
            return null;
        if (millis)
            return value;
        try {
            return Math.multiplyExact(value, 1000L);
        } catch (ArithmeticException overflow) {
            return null;
        }
    }

    /** {@code sourceTimeMillis + delta}, or {@code null} when the time is unknown or the sum overflows. */
    private static Long absoluteMillis(long sourceTimeMillis, long delta) {
        if (sourceTimeMillis < 0)
            return null;
        try {
            return Math.addExact(sourceTimeMillis, delta);
        } catch (ArithmeticException overflow) {
            return null;
        }
    }

    private static Long parseSignedLong(byte[] token) {
        return TargetDialectRewriter.isSignedLong(token)
                ? Long.parseLong(new String(token, StandardCharsets.US_ASCII))
                : null;
    }

    private static String asciiUpper(byte[] token) {
        return TargetDialectRewriter.asciiUpper(token);
    }

    private static byte[] ascii(String value) {
        return value.getBytes(StandardCharsets.US_ASCII);
    }

    private static byte[] ascii(long value) {
        return Long.toString(value).getBytes(StandardCharsets.US_ASCII);
    }
}
