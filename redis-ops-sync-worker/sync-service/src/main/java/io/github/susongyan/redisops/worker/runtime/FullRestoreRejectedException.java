package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.RdbTypes;
import io.github.susongyan.redisops.worker.protocol.RespProtocolException;
import io.github.susongyan.redisops.worker.protocol.TargetErrorClass;

/**
 * The target refused a {@code RESTORE} the worker sent for a value of the full sync (ADR-041 §2).
 * The message names the value's RDB type, the payload's size and footer version, its place in the
 * batch, the error class and the target's reply — never the value — with the key last, where a
 * truncation of the record cuts the key and not the reason.
 *
 * <p>
 * A reply of the permanent class ({@link TargetErrorClass#PERMANENT}: a payload the target cannot
 * load) is answered the same way by every retry, so {@link FullRestorePool} and the Cluster router
 * fail on it at once; a transient one is retried like an unreachable target.
 */
final class FullRestoreRejectedException extends RespProtocolException {
    private final byte[] key;
    private final int rdbType;
    private final long payloadBytes;
    private final int footerVersion;
    private final int index;
    private final int batchSize;
    private final String errorText;
    private final TargetErrorClass errorClass;

    private FullRestoreRejectedException(byte[] key, byte[] payload, int index, int batchSize,
            String errorText) {
        super(message(key, payload, index, batchSize, errorText));
        this.key = key;
        this.rdbType = RdbTypes.typeOf(payload);
        this.payloadBytes = payload == null ? 0 : payload.length;
        this.footerVersion = RdbTypes.footerVersion(payload);
        this.index = index;
        this.batchSize = batchSize;
        this.errorText = errorText;
        this.errorClass = TargetErrorClass.of(errorText);
    }

    /** The target's refusal of the {@code index}-th (0-based) of {@code batchSize} RESTOREs. */
    static FullRestoreRejectedException restoring(TargetCommandSession.RestoreRequest request, int index,
            int batchSize, String errorText) {
        return new FullRestoreRejectedException(request.key(), request.payload(), index, batchSize, errorText);
    }

    private static String message(byte[] key, byte[] payload, int index, int batchSize, String errorText) {
        int type = RdbTypes.typeOf(payload);
        return "target rejected RESTORE with \"" + FailureDetail.reply(errorText) + "\" ("
                + TargetErrorClass.of(errorText) + "): RDB type "
                + (type < 0 ? "none" : type + " (" + RdbTypes.typeName(type) + ")") + ", "
                + (payload == null ? 0 : payload.length) + " payload bytes, footer RDB version "
                + RdbTypes.footerVersion(payload) + ", batch item " + (index + 1) + " of " + batchSize
                + FailureDetail.keyLabel(key);
    }

    /** The key of the refused value; a copy, as the request owns its own. */
    byte[] key() {
        return key.clone();
    }

    public int rdbType() {
        return rdbType;
    }

    public long payloadBytes() {
        return payloadBytes;
    }

    /** The RDB version the payload's footer names, or -1 for a payload without a trailer. */
    public int footerVersion() {
        return footerVersion;
    }

    /** The refused RESTORE's place in its batch, 0-based. */
    public int index() {
        return index;
    }

    public int batchSize() {
        return batchSize;
    }

    /** The reply as the target sent it. */
    public String errorText() {
        return errorText;
    }

    public TargetErrorClass errorClass() {
        return errorClass;
    }
}
