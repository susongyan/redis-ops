package io.github.susongyan.redisops.worker.protocol;

/**
 * Threshold routing for split-mode RDB parsing ({@code RdbStreamParser.parse(consumer, options)}).
 * Enabled only when the runner allows element-level splitting: the RESTORE threshold is positive
 * and the task command policy permits safe split. The single-argument {@code parse} never sees
 * this class and keeps its exact legacy behavior.
 *
 * <p>
 * Both thresholds compare against the value's wire (DUMP) size — for LZF-compressed blobs
 * that is the compressed size, which is what a RESTORE would send.
 *
 * @param maxRestoreBytes
 *            values at or below this size keep using the RESTORE path
 * @param hardCapBytes
 *            total cap for whole-value paths — fallback RESTORE, un-splittable types, and blobs
 *            that must be materialized whole before decoding; larger values are skipped with an
 *            alert. Must stay below the target's {@code proto-max-bulk-len} (default 512MB):
 *            that invariant is what keeps such a payload itself sendable
 * @param skipUnsupportedTypes
 *            when {@code true}, MODULE_2 values are skipped instead of failing
 *            the task (old MODULE values always fail: no length framing)
 * @param streamHardCapBytes
 *            optional policy cap for streaming splits (0 = unbounded). A streaming split
 *            processes one element or node at a time with per-element protocol limits enforced
 *            downstream, so no total bound is needed for correctness — this exists only for
 *            operators who want to bound how large a single rebuilt collection may grow
 */
public record SplitOptions(long maxRestoreBytes, long hardCapBytes, boolean skipUnsupportedTypes,
        long streamHardCapBytes) {

    public SplitOptions {
        if (maxRestoreBytes <= 0)
            throw new IllegalArgumentException("maxRestoreBytes must be positive");
        if (hardCapBytes < maxRestoreBytes)
            throw new IllegalArgumentException("hardCapBytes must be >= maxRestoreBytes");
        if (streamHardCapBytes != 0 && streamHardCapBytes < maxRestoreBytes)
            throw new IllegalArgumentException(
                    "streamHardCapBytes must be 0 (unbounded) or >= maxRestoreBytes");
    }

    /** Legacy shape: streaming splits unbounded. */
    public SplitOptions(long maxRestoreBytes, long hardCapBytes, boolean skipUnsupportedTypes) {
        this(maxRestoreBytes, hardCapBytes, skipUnsupportedTypes, 0L);
    }

    /** True when a streaming split must abort after consuming {@code consumed} value bytes. */
    boolean streamOverCap(long consumed) {
        return streamHardCapBytes > 0 && consumed > streamHardCapBytes;
    }
}
