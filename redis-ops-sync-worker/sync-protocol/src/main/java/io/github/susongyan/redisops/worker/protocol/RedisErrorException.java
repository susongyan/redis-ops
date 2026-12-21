package io.github.susongyan.redisops.worker.protocol;

/**
 * A Redis error reply to a command the worker sent on its own ({@code INFO replication} for the
 * offset watermark, fence publication, full restore). The message stays "<command> failed:
 * <error text>";
 * {@link #errorClass()} classifies the reply's first word with the ADR-040 §6 table, so a caller
 * can tell a refusal that clears by itself from one the server will answer every time.
 */
public class RedisErrorException extends RespProtocolException {
    private final String errorText;

    public RedisErrorException(String command, String errorText) {
        super(command + " failed: " + errorText);
        this.errorText = errorText;
    }

    /** The reply without its leading {@code -}, e.g. {@code CLUSTERDOWN The cluster is down}. */
    public String errorText() {
        return errorText;
    }

    public TargetErrorClass errorClass() {
        return TargetErrorClass.of(errorText);
    }
}
