package io.github.susongyan.redisops.worker.protocol;

import java.util.Objects;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The Redis version a full sync's payloads are encoded for, as far as the RDB format goes: which
 * RDB version its {@code RESTORE} accepts in a payload's footer and which value types it can load
 * (ADR-041 §1). The table follows {@code RDB_VERSION} and the type numbers of each release's
 * {@code src/rdb.h}:
 *
 * <ul>
 * <li>5.0 – 6.2: RDB version 9, value types 0–15.</li>
 * <li>7.0 – 7.1: 10, adds 16 (hash listpack), 17 (zset listpack), 18 (quicklist2), 19
 * (stream listpacks v2).</li>
 * <li>7.2 – 7.3: 11, adds 20 (set listpack), 21 (stream listpacks v3).</li>
 * <li>7.4 – 8.4: 12, adds 22–25 (hash field expiration).</li>
 * </ul>
 *
 * A server refuses a payload whose footer names an RDB version above its own before it looks at the
 * value, and a value type it does not know after. Versions outside the certified range 5.0 – 8.4
 * (the same bound as the precheck's version check) are refused here, so nothing is encoded on a
 * guess.
 */
public final class RdbTarget {
    /** Value types known up to each RDB version; types above it arrived in a later version. */
    private static final int HIGHEST_TYPE_RDB_9 = 15, HIGHEST_TYPE_RDB_10 = 19, HIGHEST_TYPE_RDB_11 = 21,
            HIGHEST_TYPE_RDB_12 = 25;
    /** The RDB version of Redis 5.0 – 6.2, which reads every type 0–15 as is. */
    public static final int LOWEST_RDB_VERSION = 9;
    /**
     * The RDB version Redis Functions arrive with (7.0). A target below it has no {@code FUNCTION}
     * command.
     */
    public static final int FUNCTIONS_RDB_VERSION = 10;

    private static final Pattern VERSION = Pattern
            .compile("([0-9]{1,3})\\.([0-9]{1,3})(?:\\.[0-9]{1,6})?(?:[-+][A-Za-z0-9._-]{1,32})?");

    private final String version;
    private final int major;
    private final int minor;

    private RdbTarget(String version, int major, int minor) {
        this.version = version;
        this.major = major;
        this.minor = minor;
    }

    /**
     * The target for a {@code redis_version} as {@code INFO server} reports it. A version that is
     * not a release inside 5.0 – 8.4 is rejected.
     */
    public static RdbTarget of(String redisVersion) {
        String value = redisVersion == null ? "" : redisVersion.trim();
        Matcher matcher = VERSION.matcher(value);
        if (!matcher.matches())
            throw new IllegalArgumentException("not a Redis version: \"" + value + "\"");
        int major = Integer.parseInt(matcher.group(1)), minor = Integer.parseInt(matcher.group(2));
        if (major < 5 || major > 8 || major == 8 && minor > 4)
            throw new IllegalArgumentException(
                    "Redis " + major + "." + minor + " is outside certified range 5.0-8.4");
        return new RdbTarget(value, major, minor);
    }

    /**
     * Whether a source RDB of this version may carry something a target cannot load as is. A source
     * up to version 9 needs no target at all: every certified target reads it unchanged.
     */
    public static boolean mayNeedTarget(int sourceRdbVersion) {
        return sourceRdbVersion > LOWEST_RDB_VERSION;
    }

    /** The older of two nodes of one cluster by {@code (major, minor)}: its limits are the cluster's. */
    public static RdbTarget oldest(RdbTarget left, RdbTarget right) {
        Objects.requireNonNull(left);
        Objects.requireNonNull(right);
        return left.compareRelease(right) <= 0 ? left : right;
    }

    /** The newer of two nodes of one cluster by {@code (major, minor)}. */
    public static RdbTarget newest(RdbTarget left, RdbTarget right) {
        Objects.requireNonNull(left);
        Objects.requireNonNull(right);
        return left.compareRelease(right) >= 0 ? left : right;
    }

    /** Compares two release lines by {@code (major, minor)}; patch levels are ignored. */
    public int compareRelease(RdbTarget other) {
        Objects.requireNonNull(other);
        int cmp = Integer.compare(this.major, other.major);
        return cmp != 0 ? cmp : Integer.compare(this.minor, other.minor);
    }

    /** Whether this release line is strictly newer than {@code other} by {@code (major, minor)}. */
    public boolean isNewerThan(RdbTarget other) {
        return compareRelease(other) > 0;
    }

    /** Whether this release line is at least {@code major.minor}. */
    public boolean atLeast(int major, int minor) {
        return this.major > major || this.major == major && this.minor >= minor;
    }

    /** Whether this release line is strictly below {@code major.minor}. */
    public boolean isBelow(int major, int minor) {
        return this.major < major || this.major == major && this.minor < minor;
    }

    /** The version string this was created from, e.g. {@code 5.0.7}. */
    public String version() {
        return version;
    }

    public int major() {
        return major;
    }

    public int minor() {
        return minor;
    }

    /** The {@code RDB_VERSION} of the release line. */
    public int rdbVersion() {
        if (major == 5 || major == 6)
            return 9;
        if (major == 7)
            return minor >= 4 ? 12 : minor >= 2 ? 11 : 10;
        return 12; // 8.0 – 8.4
    }

    /**
     * The RDB type {@code rdbSaveObject} of this release writes a stream with: 15 up to 6.2, 19 in
     * 7.0 – 7.1 and 21 since 7.2 ({@code RDB_TYPE_STREAM_LISTPACKS}, {@code _2} and {@code _3} in
     * each release's {@code src/rdb.c}). Whether a target loads it is {@link #loads}.
     */
    public int streamRdbType() {
        if (major < 7)
            return 15;
        return major == 7 && minor < 2 ? 19 : 21;
    }

    /** Whether the server's {@code RESTORE} can load a value of this RDB type. */
    public boolean loads(int rdbType) {
        return rdbType >= 0 && rdbType <= switch (rdbVersion()) {
            case 9 -> HIGHEST_TYPE_RDB_9;
            case 10 -> HIGHEST_TYPE_RDB_10;
            case 11 -> HIGHEST_TYPE_RDB_11;
            default -> HIGHEST_TYPE_RDB_12;
        };
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof RdbTarget target && major == target.major && minor == target.minor;
    }

    @Override
    public int hashCode() {
        return major * 31 + minor;
    }

    @Override
    public String toString() {
        return "Redis " + major + "." + minor;
    }
}
