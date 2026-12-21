package io.github.susongyan.redisops.worker.protocol;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Class A incremental command rewriter for downgrade migrations (ADR-045).
 *
 * <p>
 * Applies only pure syntax and payload-encoding rewrites that depend solely on the command's own
 * arguments, never read the target, preserve cluster slot assignment, and remain replay-idempotent
 * under ADR-040:
 * <ul>
 * <li>{@code SET key value PXAT <ms>} → {@code SET key value} + {@code PEXPIREAT key <ms>}, and
 * {@code SET key value EXAT <s>} → {@code SET key value} + {@code EXPIREAT key <s>}, when the
 * source is at least 6.2 and the target is below 6.2. Only exact 5-argument forms with a valid
 * signed 64-bit timestamp are rewritten; every other {@code SET} form passes through unchanged.</li>
 * <li>{@code XADD key [options] <id> field value ...} → drops {@code NOMKSTREAM} option(s) before
 * {@code <id>} when the source is at least 6.2 and the target is below 6.2. Scanning stops at
 * {@code <id>} so fields or values named {@code NOMKSTREAM} are untouched; any {@code MINID},
 * {@code LIMIT}, or unrecognized option leaves the command untouched (fail closed).</li>
 * <li>{@code LMOVE src dst RIGHT LEFT} → {@code RPOPLPUSH src dst} when the source is at least 6.2
 * and the target is below 6.2. The other three directions stay untouched.</li>
 * <li>{@code RESTORE key ttl <payload> [options...]} → re-encodes {@code <payload>} via
 * {@link RdbLegacyEncoder#reencodeDumpPayload(byte[], byte[], RdbTarget)} when the source's RDB
 * version exceeds the target's. Payloads whose footer version and value type the target already
 * loads pass through untouched; unconvertible types throw
 * {@link UnsupportedTargetEncodingException} and corrupt payloads throw
 * {@link RespProtocolException}.</li>
 * </ul>
 *
 * <p>
 * Automatically enabled whenever the source release exceeds the target release and at least one
 * Class A threshold applies; same-version and upgrade migrations use {@link #NOOP} with zero
 * overhead. Candidate {@code XGROUP … ENTRIESREAD} stripping is intentionally excluded (ADR-045).
 */
public final class TargetDialectRewriter {
    public static final TargetDialectRewriter NOOP = new TargetDialectRewriter(null, false, false);

    private static final byte[] CMD_SET = ascii("SET");
    private static final byte[] CMD_PEXPIREAT = ascii("PEXPIREAT");
    private static final byte[] CMD_EXPIREAT = ascii("EXPIREAT");
    private static final byte[] CMD_RPOPLPUSH = ascii("RPOPLPUSH");

    private final RdbTarget target;
    private final boolean syntaxBelow62;
    private final boolean restorePayload;

    private TargetDialectRewriter(RdbTarget target, boolean syntaxBelow62, boolean restorePayload) {
        this.target = target;
        this.syntaxBelow62 = syntaxBelow62;
        this.restorePayload = restorePayload;
    }

    /**
     * Builds the rewriter for a migration from {@code highestSource} to {@code lowestTarget}.
     * Returns {@link #NOOP} when the migration is not a downgrade or no Class A rule applies.
     */
    public static TargetDialectRewriter forVersions(RdbTarget highestSource, RdbTarget lowestTarget) {
        Objects.requireNonNull(highestSource, "highestSource");
        Objects.requireNonNull(lowestTarget, "lowestTarget");
        if (!highestSource.isNewerThan(lowestTarget))
            return NOOP;
        boolean syntaxBelow62 = highestSource.atLeast(6, 2) && lowestTarget.isBelow(6, 2);
        boolean restorePayload = highestSource.rdbVersion() > lowestTarget.rdbVersion();
        if (!syntaxBelow62 && !restorePayload)
            return NOOP;
        return new TargetDialectRewriter(lowestTarget, syntaxBelow62, restorePayload);
    }

    /** Whether at least one Class A rewrite rule is active for this version pair. */
    public boolean active() {
        return syntaxBelow62 || restorePayload;
    }

    /**
     * Rewrites the commands of an {@link CommandPlan.Disposition#APPLY} plan when needed, keeping
     * non-APPLY plans and untouched commands allocation-free.
     */
    public CommandPlan rewrite(CommandPlan plan) {
        if (!active() || plan.disposition() != CommandPlan.Disposition.APPLY || plan.commands().isEmpty())
            return plan;
        List<CommandPlan.PlannedCommand> commands = plan.commands();
        List<CommandPlan.PlannedCommand> rewritten = null;
        for (int i = 0; i < commands.size(); i++) {
            CommandPlan.PlannedCommand original = commands.get(i);
            List<CommandPlan.PlannedCommand> replacement = rewriteCommand(original);
            if (replacement != null) {
                if (rewritten == null) {
                    rewritten = new ArrayList<>(commands.size() + 1);
                    for (int j = 0; j < i; j++)
                        rewritten.add(commands.get(j));
                }
                rewritten.addAll(replacement);
            } else if (rewritten != null) {
                rewritten.add(original);
            }
        }
        return rewritten == null ? plan : new CommandPlan(plan.disposition(), List.copyOf(rewritten), plan.reason());
    }

    /** Returns replacement command(s), or {@code null} if {@code command} stays unchanged. */
    private List<CommandPlan.PlannedCommand> rewriteCommand(CommandPlan.PlannedCommand command) {
        List<byte[]> args = command.rawArguments();
        if (args.isEmpty())
            return null;
        String name = asciiUpper(args.get(0));
        if (name == null)
            return null;
        return switch (name) {
            case "SET" -> syntaxBelow62 ? rewriteSet(command) : null;
            case "XADD" -> syntaxBelow62 ? rewriteXadd(command) : null;
            case "LMOVE" -> syntaxBelow62 ? rewriteLmove(command) : null;
            case "RESTORE" -> restorePayload ? rewriteRestore(command) : null;
            default -> null;
        };
    }

    private static List<CommandPlan.PlannedCommand> rewriteSet(CommandPlan.PlannedCommand command) {
        List<byte[]> args = command.rawArguments();
        if (args.size() != 5)
            return null;
        String option = asciiUpper(args.get(3));
        boolean pxat = "PXAT".equals(option);
        boolean exat = !pxat && "EXAT".equals(option);
        if (!pxat && !exat)
            return null;
        if (!isSignedLong(args.get(4)))
            return null;
        int slot = command.slot();
        return List.of(
                command.withArguments(slot, List.of(CMD_SET, args.get(1), args.get(2))),
                command.withArguments(slot, List.of(pxat ? CMD_PEXPIREAT : CMD_EXPIREAT,
                        args.get(1), args.get(4))));
    }

    private static List<CommandPlan.PlannedCommand> rewriteXadd(CommandPlan.PlannedCommand command) {
        List<byte[]> args = command.rawArguments();
        if (args.size() < 6)
            return null;
        List<Integer> drop = null;
        int idPos = -1;
        int i = 2;
        while (i < args.size()) {
            byte[] token = args.get(i);
            String opt = asciiUpper(token);
            if ("NOMKSTREAM".equals(opt)) {
                if (drop == null)
                    drop = new ArrayList<>(1);
                drop.add(i);
                i++;
            } else if ("MAXLEN".equals(opt)) {
                if (i + 1 >= args.size())
                    return null;
                byte[] next = args.get(i + 1);
                if (isSingleByte(next, '~') || isSingleByte(next, '=')) {
                    if (i + 2 >= args.size() || !isNonNegativeLong(args.get(i + 2)))
                        return null;
                    i += 3;
                } else {
                    if (!isNonNegativeLong(next))
                        return null;
                    i += 2;
                }
            } else if (isStreamId(token)) {
                idPos = i;
                break;
            } else {
                // MINID, LIMIT, Redis 8.2+ options, or invalid token: leave untouched (fail closed).
                return null;
            }
        }
        if (drop == null || idPos < 0)
            return null;
        int remaining = args.size() - idPos - 1;
        if (remaining < 2 || (remaining & 1) != 0)
            return null;
        List<byte[]> rebuilt = new ArrayList<>(args.size() - drop.size());
        int dropCursor = 0;
        for (int idx = 0; idx < args.size(); idx++) {
            if (dropCursor < drop.size() && drop.get(dropCursor) == idx) {
                dropCursor++;
                continue;
            }
            rebuilt.add(args.get(idx));
        }
        return List.of(command.withArguments(command.slot(), rebuilt));
    }

    private static List<CommandPlan.PlannedCommand> rewriteLmove(CommandPlan.PlannedCommand command) {
        List<byte[]> args = command.rawArguments();
        if (args.size() != 5)
            return null;
        if (!"RIGHT".equals(asciiUpper(args.get(3))) || !"LEFT".equals(asciiUpper(args.get(4))))
            return null;
        return List.of(command.withArguments(command.slot(),
                List.of(CMD_RPOPLPUSH, args.get(1), args.get(2))));
    }

    private List<CommandPlan.PlannedCommand> rewriteRestore(CommandPlan.PlannedCommand command) {
        List<byte[]> args = command.rawArguments();
        if (args.size() < 4)
            return null;
        byte[] payload = args.get(3);
        byte[] rewritten = RdbLegacyEncoder.reencodeDumpPayload(args.get(1), payload, target);
        if (rewritten == payload)
            return null;
        List<byte[]> rebuilt = new ArrayList<>(args.size());
        for (int i = 0; i < args.size(); i++)
            rebuilt.add(i == 3 ? rewritten : args.get(i));
        return List.of(command.withArguments(command.slot(), rebuilt));
    }

    private static byte[] ascii(String value) {
        return value.getBytes(StandardCharsets.US_ASCII);
    }

    private static boolean isSingleByte(byte[] value, char ch) {
        return value.length == 1 && (value[0] & 0xff) == ch;
    }

    /** Upper-case ASCII token, or {@code null} if empty, too long for a keyword, or non-ASCII. */
    static String asciiUpper(byte[] token) {
        if (token.length == 0 || token.length > 32)
            return null;
        char[] chars = new char[token.length];
        for (int i = 0; i < token.length; i++) {
            int b = token[i] & 0xff;
            if (b < 0x20 || b > 0x7e)
                return null;
            chars[i] = (b >= 'a' && b <= 'z') ? (char) (b - 32) : (char) b;
        }
        return new String(chars);
    }

    static boolean isSignedLong(byte[] token) {
        if (token.length == 0 || token.length > 20)
            return false;
        int start = token[0] == '-' ? 1 : 0;
        if (start == token.length)
            return false;
        for (int i = start; i < token.length; i++) {
            int b = token[i] & 0xff;
            if (b < '0' || b > '9')
                return false;
        }
        try {
            Long.parseLong(new String(token, StandardCharsets.US_ASCII));
            return true;
        } catch (NumberFormatException overflow) {
            return false;
        }
    }

    private static boolean isNonNegativeLong(byte[] token) {
        if (token.length == 0 || token.length > 19)
            return false;
        for (byte b : token) {
            if (b < '0' || b > '9')
                return false;
        }
        try {
            Long.parseLong(new String(token, StandardCharsets.US_ASCII));
            return true;
        } catch (NumberFormatException overflow) {
            return false;
        }
    }

    /**
     * Recognizes a Redis 5.0/6.0-compatible stream entry ID: {@code *}, {@code <ms>}, or
     * {@code <ms>-<seq>} (unsigned 64-bit integers). Rejects {@code <ms>-*} (7.0+) so it is not
     * rewritten for older targets.
     */
    private static boolean isStreamId(byte[] token) {
        if (token.length == 0 || token.length > 41)
            return false;
        if (token.length == 1 && token[0] == '*')
            return true;
        int dash = -1;
        for (int i = 0; i < token.length; i++) {
            byte b = token[i];
            if (b == '-') {
                if (dash >= 0)
                    return false;
                dash = i;
            } else if (b < '0' || b > '9') {
                return false;
            }
        }
        if (dash < 0)
            return isUnsignedLong(token, 0, token.length);
        return isUnsignedLong(token, 0, dash) && isUnsignedLong(token, dash + 1, token.length);
    }

    private static boolean isUnsignedLong(byte[] token, int from, int to) {
        int len = to - from;
        if (len <= 0 || len > 20)
            return false;
        try {
            Long.parseUnsignedLong(new String(token, from, len, StandardCharsets.US_ASCII));
            return true;
        } catch (NumberFormatException overflow) {
            return false;
        }
    }
}
