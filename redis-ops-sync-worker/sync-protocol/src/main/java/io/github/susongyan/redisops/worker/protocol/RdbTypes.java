package io.github.susongyan.redisops.worker.protocol;

import java.nio.charset.StandardCharsets;

/**
 * What a failure record can say about a value without quoting it (ADR-041 §2): the name of its
 * RDB type, what the trailer of a DUMP payload says about itself, and the label that names a key.
 * A value never enters any of it.
 */
public final class RdbTypes {
    private static final int KEY_DISPLAY_LIMIT = 1000;
    /** {@code [type][value][RDB version, 2 bytes little-endian][CRC64, 8 bytes little-endian]}. */
    private static final int TRAILER_BYTES = 10;

    private RdbTypes() {
    }

    /** The type's name for messages, in the terms the Redis documentation uses. */
    public static String typeName(int rdbType) {
        return switch (rdbType) {
            case RdbStreamParser.TYPE_STRING -> "string";
            case RdbStreamParser.TYPE_LIST -> "list";
            case RdbStreamParser.TYPE_SET -> "set";
            case RdbStreamParser.TYPE_ZSET, RdbStreamParser.TYPE_ZSET_2 -> "zset";
            case RdbStreamParser.TYPE_HASH -> "hash";
            case RdbStreamParser.TYPE_MODULE, RdbStreamParser.TYPE_MODULE_2 -> "module";
            case RdbStreamParser.TYPE_HASH_ZIPMAP -> "hash (zipmap)";
            case RdbStreamParser.TYPE_LIST_ZIPLIST -> "list (ziplist)";
            case RdbStreamParser.TYPE_SET_INTSET -> "set (intset)";
            case RdbStreamParser.TYPE_ZSET_ZIPLIST -> "zset (ziplist)";
            case RdbStreamParser.TYPE_HASH_ZIPLIST -> "hash (ziplist)";
            case RdbStreamParser.TYPE_LIST_QUICKLIST -> "list (quicklist)";
            case RdbStreamParser.TYPE_STREAM_LISTPACKS, RdbStreamParser.TYPE_STREAM_LISTPACKS_2,
                    RdbStreamParser.TYPE_STREAM_LISTPACKS_3 ->
                "stream";
            case RdbStreamParser.TYPE_HASH_LISTPACK -> "hash (listpack)";
            case RdbStreamParser.TYPE_ZSET_LISTPACK -> "zset (listpack)";
            case RdbStreamParser.TYPE_LIST_QUICKLIST_2 -> "list (quicklist2)";
            case RdbStreamParser.TYPE_SET_LISTPACK -> "set (listpack)";
            case RdbStreamParser.TYPE_HASH_METADATA_PRE_GA, RdbStreamParser.TYPE_HASH_LISTPACK_EX_PRE_GA ->
                "hash with field TTL (pre-GA)";
            case RdbStreamParser.TYPE_HASH_METADATA, RdbStreamParser.TYPE_HASH_LISTPACK_EX -> "hash with field TTL";
            default -> "unknown";
        };
    }

    /** The type byte that leads a DUMP payload, or -1 for a payload that has none. */
    public static int typeOf(byte[] payload) {
        return payload == null || payload.length == 0 ? -1 : payload[0] & 0xff;
    }

    /**
     * The RDB version the trailer of a DUMP payload names — the version a target refuses above its
     * own before it looks at the value — or -1 for a payload too short to have a trailer.
     */
    public static int footerVersion(byte[] payload) {
        if (payload == null || payload.length < TRAILER_BYTES)
            return -1;
        int at = payload.length - TRAILER_BYTES;
        return (payload[at] & 0xff) | ((payload[at + 1] & 0xff) << 8);
    }

    /**
     * {@code "; key=<name>"} for a key, control characters escaped so the record stays on one
     * line; empty when there is no key. The key goes last, where a truncation of the record cuts
     * the key and not the reason (ADR-039 allows the name in operations records).
     */
    public static String keyLabel(byte[] key) {
        if (key == null)
            return "";
        String text = new String(key, StandardCharsets.UTF_8);
        StringBuilder out = new StringBuilder("; key=");
        for (int i = 0; i < text.length() && out.length() <= KEY_DISPLAY_LIMIT; i++) {
            char c = text.charAt(i);
            if (c == '\r')
                out.append("\\r");
            else if (c == '\n')
                out.append("\\n");
            else if (c == '\t')
                out.append("\\t");
            else if (c < 0x20 || c == 0x7f)
                out.append(String.format("\\x%02x", (int) c));
            else
                out.append(c);
        }
        if (out.length() > KEY_DISPLAY_LIMIT) {
            out.setLength(KEY_DISPLAY_LIMIT);
            out.append("...");
        }
        return out.toString();
    }
}
