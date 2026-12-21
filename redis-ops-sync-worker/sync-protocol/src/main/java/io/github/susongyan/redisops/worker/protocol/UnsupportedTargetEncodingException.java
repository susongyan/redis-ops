package io.github.susongyan.redisops.worker.protocol;

/**
 * Something in the source RDB that the target cannot load and the worker cannot re-encode
 * (ADR-041 §1): a stream, a hash with field expiration or a pre-GA type on a target older than the
 * version that introduced it, or a Redis Function library on a target below 7.0. The full sync fails
 * on it; the key is never skipped. The message names the key, never a value: it goes to the task
 * event, {@code last_error} and the worker log, where key names are allowed (ADR-039), with the key
 * last so that a truncation of the record cuts the key and not the reason.
 */
public final class UnsupportedTargetEncodingException extends RespProtocolException {
    /** No single key: the source carries something that is not a key's value. */
    public static final int NO_KEY_TYPE = -1;

    private final byte[] key;
    private final int rdbType;
    private final String targetVersion;

    private UnsupportedTargetEncodingException(byte[] key, int rdbType, RdbTarget target, String message) {
        super(message);
        this.key = key == null ? null : key.clone();
        this.rdbType = rdbType;
        this.targetVersion = target.version();
    }

    /** A value of an RDB type the target does not know, for which there is no re-encoding. */
    static UnsupportedTargetEncodingException value(byte[] key, int rdbType, RdbTarget target) {
        return new UnsupportedTargetEncodingException(key, rdbType, target,
                "cannot deliver RDB type " + rdbType + " (" + RdbLegacyEncoder.typeName(rdbType) + ") to target "
                        + target + " (RDB version " + target.rdbVersion()
                        + "): the worker cannot re-encode it" + keyLabel(key));
    }

    /** A Redis Function library in the source, on a target that has no {@code FUNCTION} command. */
    static UnsupportedTargetEncodingException functionLibrary(RdbTarget target) {
        return new UnsupportedTargetEncodingException(null, NO_KEY_TYPE, target,
                "the source carries a Redis Function library, which target " + target + " (RDB version "
                        + target.rdbVersion() + ") does not support: Functions need Redis 7.0");
    }

    /** The key the value belongs to, or {@code null} when there is no single key. */
    public byte[] key() {
        return key == null ? null : key.clone();
    }

    /** The RDB type of the value, or {@link #NO_KEY_TYPE}. */
    public int rdbType() {
        return rdbType;
    }

    /** The target's version as {@code INFO server} reported it, e.g. {@code 5.0.7}. */
    public String targetVersion() {
        return targetVersion;
    }

    /** {@code "; key=<name>"} for a key, last in the message (see {@link RdbTypes#keyLabel}). */
    static String keyLabel(byte[] key) {
        return RdbTypes.keyLabel(key);
    }
}
