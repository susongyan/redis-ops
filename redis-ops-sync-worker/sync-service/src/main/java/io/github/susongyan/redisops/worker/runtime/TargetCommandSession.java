package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.CommandPlan;
import io.github.susongyan.redisops.worker.protocol.RedisErrorException;
import io.github.susongyan.redisops.worker.protocol.RespCodec;
import io.github.susongyan.redisops.worker.protocol.RespProtocolException;
import io.github.susongyan.redisops.worker.protocol.RespValue;
import io.github.susongyan.redisops.worker.protocol.TargetErrorClass;

import java.io.*;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;

public final class TargetCommandSession implements AutoCloseable, SourceOffsetWatermark.Session {
    private final Socket socket;
    private final RespCodec codec;
    private final byte[] checkpointKey;
    private final byte[] fenceKey;
    private final byte[] fullProgressPrefix;
    private final long taskId;

    /** {@code hb} is no longer written (ADR-043); a leftover of a task that ran before it is still that task's own. */
    private static final java.util.Set<String> RESERVED_KEY_TYPES = java.util.Set.of("ckpt", "hb", "fence", "cursor",
            "full_progress");
    /** DEL commands in flight per pipelined chunk of deleteKeys. */
    private static final int DELETE_PIPELINE = 1000;
    /** SCAN COUNT of the reserved-namespace walk: the reply stays small (MATCH), the round trips do not. */
    private static final String RESERVED_SCAN_COUNT = "10000";
    /**
     * {@code MEMORY USAGE key SAMPLES n} of the precheck probe: an estimate over {@code n} sampled
     * elements per nesting level instead of the exact walk of the whole collection, which is O(N)
     * for a large hash/set/zset and ran to minutes over a 5,000-key sample on production data.
     */
    static final int PROBE_MEMORY_SAMPLES = 5;
    /** Standalone MULTI drains QUEUED replies in chunks (ADR-051). Cluster pipelines read concurrently. */
    static final int MULTI_IO_CHUNK_COMMANDS = 1000;
    static final long MULTI_IO_CHUNK_BYTES = 1024L * 1024;

    public TargetCommandSession(WorkerRedisConnectionProfile profile, int database, long taskId,
            Duration connectTimeout, Duration socketTimeout)
            throws IOException {
        this(profile, RedisEndpoint.parse(profile.seedEndpoints().get(0)), database, taskId, connectTimeout,
                socketTimeout);
    }

    public TargetCommandSession(WorkerRedisConnectionProfile profile, RedisEndpoint endpoint, int database,
            long taskId, Duration connectTimeout, Duration socketTimeout) throws IOException {
        this(profile, endpoint, database, taskId, connectTimeout, socketTimeout,
                standaloneKeyspace(taskId, "standalone"), true);
    }

    TargetCommandSession(WorkerRedisConnectionProfile profile, RedisEndpoint endpoint, int database,
            long taskId, Duration connectTimeout, Duration socketTimeout, String channel) throws IOException {
        this(profile, endpoint, database, taskId, connectTimeout, socketTimeout,
                standaloneKeyspace(taskId, channel), true);
    }

    /**
     * Session to one Cluster node whose own reserved keys are those of {@code slot}: the
     * full-progress keys always, the fence and cursor pair only when {@code slot} is the channel's
     * anchor (ADR-040 §1). A session on any other slot never reads or writes the pair; its
     * keyspace entry for the cursor merely keeps the ownership checks consistent.
     */
    static TargetCommandSession clusterSlot(WorkerRedisConnectionProfile profile, RedisEndpoint endpoint,
            long taskId, Duration connectTimeout, Duration socketTimeout, String channel, int slot)
            throws IOException {
        byte[] progress = ClusterSlotKeyspace.fullProgress(taskId, channel, slot, 0);
        int separator = lastIndexOf(progress, (byte) ':');
        Keyspace keyspace = new Keyspace(ClusterSlotKeyspace.cursor(taskId, channel, slot),
                ClusterSlotKeyspace.fence(taskId, channel, slot),
                java.util.Arrays.copyOf(progress, separator + 1));
        return new TargetCommandSession(profile, endpoint, 0, taskId, connectTimeout, socketTimeout, keyspace,
                false);
    }

    private TargetCommandSession(WorkerRedisConnectionProfile profile, RedisEndpoint endpoint, int database,
            long taskId, Duration connectTimeout, Duration socketTimeout, Keyspace keyspace,
            boolean selectDatabase) throws IOException {
        if (socketTimeout.isZero() || socketTimeout.isNegative())
            throw new IllegalArgumentException("socket timeout must be positive");
        socket = new Socket();
        try {
            socket.setKeepAlive(true);
            socket.setTcpNoDelay(true);
            socket.connect(new InetSocketAddress(endpoint.host(), endpoint.port()),
                    Math.toIntExact(connectTimeout.toMillis()));
            // A target that accepts the connection but never replies (huge RESTORE stuck on a slow
            // master, half-open TCP) must surface as a read timeout instead of hanging the worker.
            socket.setSoTimeout(Math.toIntExact(socketTimeout.toMillis()));
            codec = new RespCodec(new BufferedInputStream(socket.getInputStream(), 64 * 1024),
                    new BufferedOutputStream(socket.getOutputStream(), 64 * 1024));
            checkpointKey = keyspace.checkpoint();
            fenceKey = keyspace.fence();
            fullProgressPrefix = keyspace.fullProgressPrefix();
            this.taskId = taskId;
            authenticate(profile);
            if (selectDatabase)
                expectOk(command("SELECT", Integer.toString(database)), "SELECT");
        } catch (IOException | RuntimeException error) {
            close();
            throw error;
        }
    }

    public Optional<TargetCheckpoint> checkpoint() throws IOException {
        return checkpoint(command(bytes("GET"), checkpointKey));
    }

    /**
     * Deletes this task's own persistent reserved keys found on the connected node. A fresh start
     * always carries a new full sync epoch and the control plane only starts terminal tasks, so
     * every own-task key here belongs to a finished attempt: its worker is gone, and republished
     * fencing fails any zombie transaction. Recovery must never call this - it continues the
     * current attempt rather than superseding it.
     */
    public long deleteOwnReservedKeys() throws IOException {
        return deleteOwnReservedKeys(null);
    }

    long deleteOwnReservedKeys(LeaseGuard freshLease) throws IOException {
        if (freshLease != null)
            freshLease.assertValid();
        return deleteKeys(ownReservedKeys(), freshLease);
    }

    List<byte[]> ownReservedKeys() throws IOException {
        List<byte[]> own = new java.util.ArrayList<>();
        for (byte[] key : scanReservedKeys())
            if (ownedByTask(key, taskId))
                own.add(key);
        return own;
    }

    /** How long a replication reader waits for {@code INFO replication}: it reads the offset between two commands. */
    private static final int REPLICATION_OFFSET_TIMEOUT_MILLIS = 3000;

    /**
     * Replication id and offset of the connected node, as {@code INFO replication} reports them for a
     * master (ADR-043 §2); empty when the node is not a master or reports no offset, which proves
     * nothing. Read with a short timeout: the caller is a replication reader, which must not wait
     * on it.
     */
    public Optional<SourceOffsetWatermark.MasterOffset> replicationOffset() throws IOException {
        int previousTimeout = socket.getSoTimeout();
        socket.setSoTimeout(Math.min(previousTimeout, REPLICATION_OFFSET_TIMEOUT_MILLIS));
        try {
            RespValue response = command("INFO", "replication");
            failOnError(response, "INFO replication");
            if (!(response instanceof RespValue.Bulk bulk))
                throw new RespProtocolException("INFO replication returned an unexpected response");
            return parseReplicationOffset(new String(bulk.value(), StandardCharsets.US_ASCII));
        } finally {
            socket.setSoTimeout(previousTimeout);
        }
    }

    /**
     * Wall-clock time of the connected node in milliseconds since the epoch, as {@code TIME} reports
     * it (ADR-053); empty when the reply is not a {@code TIME} reply. Read with a short timeout, for
     * the same reason as {@link #replicationOffset()}. An error reply — a renamed command, an ACL —
     * surfaces as {@link RedisErrorException}, which the watermark counts and drops.
     */
    @Override
    public OptionalLong sourceTimeMillis() throws IOException {
        int previousTimeout = socket.getSoTimeout();
        socket.setSoTimeout(Math.min(previousTimeout, REPLICATION_OFFSET_TIMEOUT_MILLIS));
        try {
            RespValue response = command("TIME");
            failOnError(response, "TIME");
            return parseSourceTime(response);
        } finally {
            socket.setSoTimeout(previousTimeout);
        }
    }

    /**
     * {@code [seconds, microseconds]} of a {@code TIME} reply, in milliseconds since the epoch; empty
     * unless the reply is an array of two integers.
     */
    static OptionalLong parseSourceTime(RespValue response) {
        if (!(response instanceof RespValue.Array array) || array.values().size() != 2)
            return OptionalLong.empty();
        Long seconds = bulkLong(array.values().get(0));
        Long micros = bulkLong(array.values().get(1));
        if (seconds == null || seconds < 0 || micros == null || micros < 0 || micros > 999_999)
            return OptionalLong.empty();
        try {
            return OptionalLong.of(Math.addExact(Math.multiplyExact(seconds, 1000L), micros / 1000));
        } catch (ArithmeticException overflow) {
            return OptionalLong.empty();
        }
    }

    /** The integer a bulk string spells in ASCII, or {@code null} if it spells none. */
    private static Long bulkLong(RespValue value) {
        if (!(value instanceof RespValue.Bulk bulk))
            return null;
        String text = new String(bulk.value(), StandardCharsets.US_ASCII);
        if (text.isEmpty() || text.length() > 19)
            return null;
        for (int i = 0; i < text.length(); i++)
            if (text.charAt(i) < '0' || text.charAt(i) > '9')
                return null;
        try {
            return Long.parseLong(text);
        } catch (NumberFormatException notALong) {
            return null;
        }
    }

    /**
     * {@code master_replid} and {@code master_repl_offset} of an {@code INFO replication} reply; empty
     * unless the node says it is a master and reports both. A replica reports the id of its master but
     * no offset of its own, so an id without an offset proves nothing.
     */
    static Optional<SourceOffsetWatermark.MasterOffset> parseReplicationOffset(String info) {
        String role = null;
        String replicationId = null;
        Long offset = null;
        for (String line : info.split("\\r?\\n")) {
            int colon = line.indexOf(':');
            if (colon < 0)
                continue;
            String value = line.substring(colon + 1).strip();
            switch (line.substring(0, colon)) {
                case "role" -> role = value;
                case "master_replid" -> replicationId = value;
                case "master_repl_offset" -> offset = parseOffset(value);
                default -> {
                }
            }
        }
        if (!"master".equals(role) || replicationId == null || replicationId.isEmpty() || offset == null)
            return Optional.empty();
        return Optional.of(new SourceOffsetWatermark.MasterOffset(replicationId, offset));
    }

    private static Long parseOffset(String value) {
        try {
            long offset = Long.parseLong(value);
            return offset < 0 ? null : offset;
        } catch (NumberFormatException unparsable) {
            return null;
        }
    }

    void requireMultiKeyVersion(io.github.susongyan.redisops.sync.contract.SyncCommandPolicy policy)
            throws IOException {
        int previousTimeout = socket.getSoTimeout();
        socket.setSoTimeout(3000);
        try {
            RespValue response = command("INFO", "server");
            if (response instanceof RespValue.Bulk bulk) {
                for (String line : new String(bulk.value(), StandardCharsets.US_ASCII).split("\\r?\\n")) {
                    if (line.startsWith("redis_version:")) {
                        String[] components = line.substring("redis_version:".length()).split("\\.");
                        try {
                            int major = Integer.parseInt(components[0]);
                            int minor = Integer.parseInt(components[1]);
                            if (policy.supportsMultiKeyRedisVersion(major, minor))
                                return;
                        } catch (RuntimeException invalid) {
                            // Fail closed without returning raw server data.
                        }
                        break;
                    }
                }
            }
            throw new SyncBlockedException("BLOCKED_UNSUPPORTED_REDIS_VERSION",
                    "Redis version is outside the selected command policy compatibility range");
        } finally {
            socket.setSoTimeout(previousTimeout);
        }
    }

    public long dbsize() throws IOException {
        RespValue response = command("DBSIZE");
        if (!(response instanceof RespValue.IntegerValue value))
            throw new RespProtocolException("DBSIZE returned an unexpected response");
        return value.value();
    }

    /** Non-destructive availability probe: COMMAND INFO reports nil entries for renamed/unknown commands. */
    public boolean commandAvailable(String name) throws IOException {
        RespValue response = command("COMMAND", "INFO", name);
        if (response instanceof RespValue.Array array)
            return !array.values().isEmpty() && !(array.values().get(0) instanceof RespValue.NullValue);
        throw new RespProtocolException("COMMAND INFO returned an unexpected response");
    }

    public Map<String, Long> commandStats() throws IOException {
        RespValue response = command("INFO", "commandstats");
        if (!(response instanceof RespValue.Bulk bulk))
            throw new RespProtocolException("INFO commandstats returned an unexpected response");
        String info = new String(bulk.value(), StandardCharsets.UTF_8);
        Map<String, Long> result = new LinkedHashMap<>();
        for (String line : info.split("\\r?\\n")) {
            if (!line.startsWith("cmdstat_"))
                continue;
            int separator = line.indexOf(':');
            int calls = line.indexOf("calls=", separator);
            if (separator < 0 || calls < 0)
                continue;
            int end = line.indexOf(',', calls);
            String command = line.substring("cmdstat_".length(), separator)
                    .replace('|', ' ').toUpperCase(Locale.ROOT);
            String count = line.substring(calls + "calls=".length(), end < 0 ? line.length() : end);
            result.merge(command, Long.parseLong(count), Long::sum);
        }
        return Map.copyOf(result);
    }

    /**
     * Names of commands on the connected node that write or may replicate without being read-only
     * (ADR-044 §5). Calls {@code COMMAND} and recursively walks Redis 7.0+'s subcommands slot
     * (index 9), normalizing {@code '|'} to a space and uppercasing to match {@link #commandStats()}.
     */
    public Set<String> replicatingCommands() throws IOException {
        return parseReplicatingCommands(command("COMMAND"));
    }

    static Set<String> parseReplicatingCommands(RespValue response) throws RespProtocolException {
        if (!(response instanceof RespValue.Array entries))
            throw new RespProtocolException("COMMAND returned an unexpected response");
        Set<String> commands = new LinkedHashSet<>();
        collectReplicatingCommands(entries, commands);
        return Set.copyOf(commands);
    }

    private static void collectReplicatingCommands(RespValue.Array entries, Set<String> out)
            throws RespProtocolException {
        for (RespValue item : entries.values()) {
            if (!(item instanceof RespValue.Array info) || info.values().size() < 3)
                throw new RespProtocolException("COMMAND returned an unexpected entry");
            String rawName = respText(info.values().get(0));
            if (rawName == null)
                throw new RespProtocolException("COMMAND returned an unexpected command name");
            if (!(info.values().get(2) instanceof RespValue.Array flagValues))
                throw new RespProtocolException("COMMAND returned an unexpected flags entry");
            boolean write = false, mayReplicate = false, readonly = false;
            for (RespValue flagValue : flagValues.values()) {
                String flag = respText(flagValue);
                if (flag == null)
                    continue;
                switch (flag.toLowerCase(Locale.ROOT)) {
                    case "write" -> write = true;
                    case "may_replicate" -> mayReplicate = true;
                    case "readonly" -> readonly = true;
                    default -> {
                    }
                }
            }
            if (write || (mayReplicate && !readonly))
                out.add(rawName.replace('|', ' ').toUpperCase(Locale.ROOT));
            if (info.values().size() > 9 && info.values().get(9) instanceof RespValue.Array subcommands
                    && !subcommands.values().isEmpty())
                collectReplicatingCommands(subcommands, out);
        }
    }

    private static String respText(RespValue value) {
        if (value instanceof RespValue.Bulk bulk)
            return new String(bulk.value(), StandardCharsets.UTF_8);
        if (value instanceof RespValue.Simple simple)
            return simple.value();
        return null;
    }

    /**
     * Names of the Redis Function libraries on the connected node ({@code FUNCTION LIST}, Redis 7.0
     * and later; each library replies as an array whose first field is its name). A refusal — ACL,
     * renamed command — surfaces as the exception; the caller decides whether that may pass.
     */
    public List<String> functionLibraries() throws IOException {
        RespValue response = command("FUNCTION", "LIST");
        if (!(response instanceof RespValue.Array array))
            throw new RespProtocolException("FUNCTION LIST returned an unexpected response");
        List<String> names = new ArrayList<>();
        for (RespValue library : array.values()) {
            if (!(library instanceof RespValue.Array fields) || fields.values().isEmpty()
                    || !(fields.values().get(0) instanceof RespValue.Bulk name))
                throw new RespProtocolException("FUNCTION LIST returned an unexpected response");
            names.add(new String(name.value(), StandardCharsets.UTF_8));
        }
        return List.copyOf(names);
    }

    public Optional<TargetFence> currentFence() throws IOException {
        RespValue value = command(bytes("GET"), fenceKey);
        if (value == RespValue.NullValue.INSTANCE)
            return Optional.empty();
        if (!(value instanceof RespValue.Bulk bulk))
            throw new RespProtocolException("fence GET returned an unexpected response");
        return Optional.of(TargetFence.decode(bulk.value()));
    }

    public void assertReservedNamespaceAvailable() throws IOException {
        if (!foreignReservedKeys().isEmpty())
            throw new SyncBlockedException("BLOCKED_RESERVED_NAMESPACE",
                    "target contains a Redis Ops reserved key owned by another task");
    }

    /**
     * All keys in the Redis Ops reserved namespace on the connected node. A full cursor walk of
     * the keyspace whatever the COUNT; a large COUNT only shortens the walk by round trips (Redis
     * visits up to ten times the COUNT buckets per call), which is what a target holding tens of
     * millions of keys pays for on every precheck, start and fence publication.
     */
    private List<byte[]> scanReservedKeys() throws IOException {
        List<byte[]> found = new java.util.ArrayList<>();
        String cursor = "0";
        do {
            RespValue response = command(bytes("SCAN"), bytes(cursor), bytes("MATCH"),
                    bytes("__redis_ops_sync_*"), bytes("COUNT"), bytes(RESERVED_SCAN_COUNT));
            if (!(response instanceof RespValue.Array outer) || outer.values().size() != 2
                    || !(outer.values().get(0) instanceof RespValue.Bulk next)
                    || !(outer.values().get(1) instanceof RespValue.Array keys))
                throw new RespProtocolException("SCAN returned an unexpected response");
            cursor = new String(next.value(), StandardCharsets.US_ASCII);
            for (RespValue value : keys.values()) {
                if (!(value instanceof RespValue.Bulk key))
                    throw new RespProtocolException("SCAN key is not a bulk string");
                found.add(key.value());
            }
        } while (!"0".equals(cursor));
        return found;
    }

    /** Reserved-namespace keys not owned by this task; callers decide whether the owning task is still alive. */
    public List<byte[]> foreignReservedKeys() throws IOException {
        List<byte[]> foreign = new java.util.ArrayList<>();
        for (byte[] key : scanReservedKeys()) {
            if (!java.util.Arrays.equals(key, checkpointKey)
                    && !java.util.Arrays.equals(key, fenceKey)
                    && !startsWith(key, fullProgressPrefix)
                    && !ownedByTask(key, taskId))
                foreign.add(key);
        }
        return foreign;
    }

    public long deleteKeys(List<byte[]> keys) throws IOException {
        return deleteKeys(keys, null);
    }

    long deleteKeys(List<byte[]> keys, LeaseGuard freshLease) throws IOException {
        return deleteKeys(keys, freshLease, null);
    }

    long deletePrecheckKeys(List<byte[]> keys, Runnable beforeBatch) throws IOException {
        return deleteKeys(keys, null, beforeBatch);
    }

    private long deleteKeys(List<byte[]> keys, LeaseGuard freshLease, Runnable beforeBatch) throws IOException {
        long deleted = 0;
        // Pipelined in chunks, one DEL per key: a cluster target rejects a multi-key DEL whose
        // keys hash to different slots (CROSSSLOT), and reserved keys rarely share a hash tag.
        for (int start = 0; start < keys.size(); start += DELETE_PIPELINE) {
            if (beforeBatch != null)
                beforeBatch.run();
            List<byte[]> chunk = keys.subList(start, Math.min(keys.size(), start + DELETE_PIPELINE));
            // A buffered write can itself flush on a full buffer. Check before enqueueing each DEL.
            for (byte[] key : chunk) {
                if (freshLease != null)
                    freshLease.assertValid();
                codec.writeCommandBuffered(bytes("DEL"), key);
            }
            if (freshLease != null)
                freshLease.assertValid();
            codec.flush();
            for (int i = 0; i < chunk.size(); i++) {
                RespValue response = codec.read();
                failOnError(response, "DEL");
                if (response instanceof RespValue.IntegerValue value)
                    deleted += value.value();
                else
                    throw new RespProtocolException("DEL returned an unexpected response");
            }
        }
        if (freshLease != null)
            freshLease.assertValid();
        return deleted;
    }

    /**
     * Parses the owning task id out of a reserved key. Standalone keys carry "{taskId}:channel" after the
     * type segment; cluster keys carry "{slotTag}:{taskId}:channel" where the tag is alphanumeric, so a
     * fully numeric tag means the standalone layout. Unparsable keys return empty and stay treated as foreign.
     */
    static java.util.OptionalLong ownerTaskId(byte[] key) {
        String text = new String(key, StandardCharsets.US_ASCII);
        if (!text.startsWith("__redis_ops_sync_"))
            return java.util.OptionalLong.empty();
        int typeEnd = text.indexOf("__", "__redis_ops_sync_".length());
        if (typeEnd < 0 || typeEnd + 3 > text.length()
                || !RESERVED_KEY_TYPES.contains(text.substring("__redis_ops_sync_".length(), typeEnd)))
            return java.util.OptionalLong.empty();
        String rest = text.substring(typeEnd + 3);
        if (!rest.startsWith("{"))
            return java.util.OptionalLong.empty();
        int tagEnd = rest.indexOf('}');
        if (tagEnd < 1)
            return java.util.OptionalLong.empty();
        String tag = rest.substring(1, tagEnd);
        String candidate;
        if (tag.chars().allMatch(Character::isDigit))
            candidate = tag; // standalone "{taskId}:channel"
        else {
            if (!rest.startsWith(":", tagEnd + 1))
                return java.util.OptionalLong.empty();
            int idEnd = rest.indexOf(':', tagEnd + 2);
            candidate = idEnd < 0 ? rest.substring(tagEnd + 2) : rest.substring(tagEnd + 2, idEnd);
        }
        try {
            long owner = Long.parseLong(candidate);
            return owner > 0 ? java.util.OptionalLong.of(owner) : java.util.OptionalLong.empty();
        } catch (NumberFormatException unparsable) {
            return java.util.OptionalLong.empty();
        }
    }

    /**
     * A reserved key belongs to this task when it carries this task's id, regardless of channel
     * or cluster slot tag. Standalone keys carry "{taskId}:channel" after the type segment;
     * cluster keys carry "{slotTag}:{taskId}:channel". Ownership by taskId alone lets a re-run
     * of the same task skip its own leftover metadata without opening the namespace to other
     * tasks.
     */
    static boolean ownedByTask(byte[] key, long taskId) {
        String text = new String(key, StandardCharsets.US_ASCII);
        if (!text.startsWith("__redis_ops_sync_"))
            return false;
        int typeEnd = text.indexOf("__", "__redis_ops_sync_".length());
        if (typeEnd < 0 || typeEnd + 3 > text.length()
                || !RESERVED_KEY_TYPES.contains(text.substring("__redis_ops_sync_".length(), typeEnd)))
            return false;
        String rest = text.substring(typeEnd + 3);
        if (rest.startsWith("{" + taskId + "}:"))
            return true;
        if (!rest.startsWith("{"))
            return false;
        int tagEnd = rest.indexOf('}');
        return tagEnd > 0 && rest.startsWith(":" + taskId + ":", tagEnd + 1);
    }

    public void restore(byte[] key, long absoluteExpireMillis, byte[] payload) throws IOException {
        long ttl = absoluteExpireMillis < 0 ? 0 : absoluteExpireMillis;
        expectOk(command(bytes("RESTORE"), key, bytes(Long.toString(ttl)), payload, bytes("REPLACE"),
                bytes("ABSTTL")), "RESTORE");
    }

    public void restoreBatch(List<RestoreRequest> requests, TargetFence expectedFence, int lane,
            LeaseGuard leaseGuard) throws IOException {
        restoreBatch(requests, expectedFence, lane, leaseGuard, fenceKey, fullProgressPrefix);
    }

    private void restoreBatch(List<RestoreRequest> requests, TargetFence expectedFence, int lane,
            LeaseGuard leaseGuard, byte[] operationFenceKey, byte[] operationProgressPrefix)
            throws IOException {
        leaseGuard.assertValid();
        expectOk(command(bytes("WATCH"), operationFenceKey), "WATCH");
        try {
            assertFenceValue(command(bytes("GET"), operationFenceKey), expectedFence);
            leaseGuard.assertValid();
            expectOk(command("MULTI"), "MULTI");
            for (RestoreRequest request : requests) {
                long ttl = request.absoluteExpireMillis() < 0 ? 0 : request.absoluteExpireMillis();
                codec.writeCommandBuffered(bytes("RESTORE"), request.key(), bytes(Long.toString(ttl)),
                        request.payload(), bytes("REPLACE"), bytes("ABSTTL"));
            }
            byte[] progressKey = concat(operationProgressPrefix, bytes(Integer.toString(lane)));
            byte[] progress = bytes(expectedFence.generation() + "|" + requests.size() + "|"
                    + Instant.now().toEpochMilli());
            codec.writeCommandBuffered(bytes("SET"), progressKey, progress);
            codec.flush();
            for (int i = 0; i < requests.size() + 1; i++)
                expectQueued(codec.read(), i < requests.size() ? requests.get(i) : null, i, requests.size());
            leaseGuard.assertValid();
            RespValue result = command("EXEC");
            if (result == RespValue.NullValue.INSTANCE)
                throw new FencingException("full restore batch lost the target fence");
            assertRestores(result, requests);
        } catch (RuntimeException | IOException error) {
            unwatchQuietly();
            throw error;
        }
    }

    /**
     * The EXEC replies of a full restore batch, one per RESTORE and one for the progress key: the
     * error on a RESTORE names that value ({@link FullRestoreRejectedException}), anything else
     * stays the transaction's error.
     */
    private static void assertRestores(RespValue result, List<RestoreRequest> requests) {
        if (!(result instanceof RespValue.Array array))
            throw new RespProtocolException("EXEC returned an unexpected response");
        List<RespValue> replies = array.values();
        for (int i = 0; i < replies.size(); i++) {
            RespValue item = replies.get(i);
            if (item instanceof RespValue.Error error && i < requests.size())
                throw FullRestoreRejectedException.restoring(requests.get(i), i, requests.size(),
                        error.value());
            failOnError(item, "full restore transaction");
        }
    }

    /**
     * Restores a multi-slot batch that is guaranteed to live on one target node: every RESTORE in
     * a single pipelined flush, then every reply read back in order, one round trip for the whole
     * node batch. No fence is watched here — under the two-key layout only the channel's anchor
     * slot carries one, and a Cluster WATCH cannot span slots — so the lease guard before and
     * after the flush is what bounds a writer whose lease already ran out (ADR-040 §7). RESTORE
     * REPLACE is idempotent and the authoritative full-sync progress lives in the control
     * database, so a failed batch costs nothing but the retry. All replies are consumed before an
     * error is reported, so the connection stays usable; an IO failure leaves it unfit for reuse.
     */
    void restoreNodeBatch(List<RestoreRequest> requests, LeaseGuard leaseGuard) throws IOException {
        leaseGuard.assertValid();
        for (RestoreRequest request : requests) {
            long ttl = request.absoluteExpireMillis() < 0 ? 0 : request.absoluteExpireMillis();
            codec.writeCommandBuffered(bytes("RESTORE"), request.key(), bytes(Long.toString(ttl)),
                    request.payload(), bytes("REPLACE"), bytes("ABSTTL"));
        }
        codec.flush();
        RespValue.Error failed = null;
        int failedIndex = -1;
        for (int i = 0; i < requests.size(); i++) {
            RespValue reply = codec.read();
            if (failed == null && reply instanceof RespValue.Error error) {
                failed = error;
                failedIndex = i;
            }
        }
        leaseGuard.assertValid();
        if (failed != null)
            throw FullRestoreRejectedException.restoring(requests.get(failedIndex), failedIndex, requests.size(),
                    failed.value());
    }

    /**
     * Applies one split-key batch inside the standard WATCH-fence transaction (design doc §7.1):
     * WATCH fence → fence GET → MULTI → raw commands → EXEC. Unlike {@code restoreBatch} no progress
     * key is written inside the transaction — the authoritative full-sync progress lives in the
     * control database, and the finalize batch must stay a pure RENAME(+PEXPIREAT) so the target
     * switches from the complete old value to the complete new value atomically. Any failed command
     * leaves the reply stream partially consumed, so the connection is only fit for reconnect
     * afterwards.
     */
    void applySplitBatch(List<byte[][]> commands, TargetFence expectedFence, LeaseGuard leaseGuard)
            throws IOException {
        leaseGuard.assertValid();
        expectOk(command(bytes("WATCH"), fenceKey), "WATCH");
        try {
            assertFenceValue(command(bytes("GET"), fenceKey), expectedFence);
            leaseGuard.assertValid();
            expectOk(command("MULTI"), "MULTI");
            for (byte[][] planned : commands)
                codec.writeCommandBuffered(planned);
            codec.flush();
            for (int i = 0; i < commands.size(); i++)
                expectQueued(codec.read());
            leaseGuard.assertValid();
            RespValue result = command("EXEC");
            if (result == RespValue.NullValue.INSTANCE)
                throw new FencingException("split key batch lost the target fence");
            assertTransaction(result, "split key transaction");
        } catch (RuntimeException | IOException error) {
            unwatchQuietly();
            throw error;
        }
    }

    /**
     * Cluster-node variant of {@link #applySplitBatch(List, TargetFence, LeaseGuard)}: the same
     * single transaction in one flush, but nothing is watched. The split key's slot carries no
     * fence under the two-key layout, so the lease guard bounds a stale writer instead
     * (ADR-040 §7). A refused command aborts the EXEC on the server (EXECABORT) and applies
     * nothing; every reply of the flush is consumed, so the connection stays usable.
     */
    void applySplitBatch(List<byte[][]> commands, LeaseGuard leaseGuard) throws IOException {
        leaseGuard.assertValid();
        codec.writeCommandBuffered(bytes("MULTI"));
        for (byte[][] planned : commands)
            codec.writeCommandBuffered(planned);
        codec.writeCommandBuffered(bytes("EXEC"));
        codec.flush();
        expectOk(codec.read(), "MULTI");
        RespValue.Error refused = null;
        for (int i = 0; i < commands.size(); i++) {
            RespValue queued = codec.read();
            if (refused == null && queued instanceof RespValue.Error error)
                refused = error;
        }
        leaseGuard.assertValid();
        RespValue result = codec.read();
        if (refused != null)
            throw new RespProtocolException("split key command refused: " + refused.value());
        if (result == RespValue.NullValue.INSTANCE)
            throw new RespProtocolException("split key transaction was aborted by the target");
        assertTransaction(result, "split key transaction");
    }

    /** List length of {@code key}; used to reconcile an ambiguous RPUSH batch retry. */
    long llen(byte[] key) throws IOException {
        RespValue response = command(bytes("LLEN"), key);
        if (!(response instanceof RespValue.IntegerValue value))
            throw new RespProtocolException("LLEN returned an unexpected response");
        return value.value();
    }

    /** 1 when {@code key} exists, 0 otherwise; used to reconcile an ambiguous finalize batch. */
    long exists(byte[] key) throws IOException {
        RespValue response = command(bytes("EXISTS"), key);
        if (!(response instanceof RespValue.IntegerValue value))
            throw new RespProtocolException("EXISTS returned an unexpected response");
        return value.value();
    }

    /** Best-effort delete of a temporary split key; returns the number of keys removed. */
    long unlink(byte[] key) throws IOException {
        RespValue response = command(bytes("UNLINK"), key);
        if (!(response instanceof RespValue.IntegerValue value))
            throw new RespProtocolException("UNLINK returned an unexpected response");
        return value.value();
    }

    /** Live {@code proto-max-bulk-len} (bytes); one element argument may not exceed this. */
    long protoMaxBulkLen() throws IOException {
        return configBytes("proto-max-bulk-len");
    }

    /** Live {@code CONFIG GET} of a byte-valued parameter, such as {@code repl-backlog-size}. */
    long configBytes(String parameter) throws IOException {
        RespValue response = command("CONFIG", "GET", parameter);
        if (response instanceof RespValue.Array array && array.values().size() == 2
                && array.values().get(1) instanceof RespValue.Bulk bulk)
            return Long.parseLong(new String(bulk.value(), StandardCharsets.US_ASCII).trim());
        throw new RespProtocolException("CONFIG GET " + parameter + " returned an unexpected response");
    }

    /**
     * One page of a precheck sampling SCAN (no MATCH: filtering stays client-side in {@code KeyFilter}
     * so the sample covers exactly the task's include/exclude semantics). The caller drives the
     * cursor and the per-node key budget.
     */
    ScanPage scanPage(String cursor, int count) throws IOException {
        RespValue response = command(bytes("SCAN"), bytes(cursor), bytes("COUNT"), bytes(Integer.toString(count)));
        if (!(response instanceof RespValue.Array outer) || outer.values().size() != 2
                || !(outer.values().get(0) instanceof RespValue.Bulk next)
                || !(outer.values().get(1) instanceof RespValue.Array keys))
            throw new RespProtocolException("SCAN returned an unexpected response");
        List<byte[]> page = new ArrayList<>(keys.values().size());
        for (RespValue value : keys.values()) {
            if (!(value instanceof RespValue.Bulk key))
                throw new RespProtocolException("SCAN key is not a bulk string");
            page.add(key.value());
        }
        return new ScanPage(new String(next.value(), StandardCharsets.US_ASCII), List.copyOf(page));
    }

    /**
     * Pipelined TYPE + MEMORY USAGE SAMPLES over one page of sampled keys (chunks of 200 keys per
     * flush so the reply stream stays bounded). The size is an estimate ({@link #PROBE_MEMORY_SAMPLES}),
     * which the 64 MiB / hard-cap classes of the sample are coarse enough for. A key that vanishes
     * between SCAN and probe surfaces as {@code type="none"} or a {@code null} memory value; the
     * caller skips those.
     */
    List<KeyProbe> probeKeys(List<byte[]> keys) throws IOException {
        List<KeyProbe> probes = new ArrayList<>(keys.size());
        String samples = Integer.toString(PROBE_MEMORY_SAMPLES);
        for (int from = 0; from < keys.size(); from += 200) {
            List<byte[]> chunk = keys.subList(from, Math.min(keys.size(), from + 200));
            for (byte[] key : chunk) {
                codec.writeCommandBuffered(bytes("TYPE"), key);
                codec.writeCommandBuffered(bytes("MEMORY"), bytes("USAGE"), key, bytes("SAMPLES"),
                        bytes(samples));
            }
            codec.flush();
            for (byte[] ignored : chunk) {
                RespValue type = codec.read();
                if (type instanceof RespValue.Error error)
                    throw new RespProtocolException("TYPE failed: " + error.value());
                if (!(type instanceof RespValue.Simple simple))
                    throw new RespProtocolException("TYPE returned an unexpected response");
                RespValue memory = codec.read();
                if (memory instanceof RespValue.Error error)
                    throw new RespProtocolException("MEMORY USAGE failed: " + error.value());
                Long memoryBytes;
                if (memory == RespValue.NullValue.INSTANCE)
                    memoryBytes = null;
                else if (memory instanceof RespValue.IntegerValue value)
                    memoryBytes = value.value();
                else
                    throw new RespProtocolException("MEMORY USAGE returned an unexpected response");
                probes.add(new KeyProbe(simple.value(), memoryBytes));
            }
        }
        return probes;
    }

    record ScanPage(String nextCursor, List<byte[]> keys) {
    }

    record KeyProbe(String type, Long memoryBytes) {
    }

    public void loadFunction(byte[] payload, TargetFence expectedFence, LeaseGuard leaseGuard) throws IOException {
        leaseGuard.assertValid();
        expectOk(command(bytes("WATCH"), fenceKey), "WATCH");
        try {
            assertFenceValue(command(bytes("GET"), fenceKey), expectedFence);
            expectOk(command("MULTI"), "MULTI");
            expectQueued(command(bytes("FUNCTION"), bytes("LOAD"), bytes("REPLACE"), payload));
            leaseGuard.assertValid();
            RespValue result = command("EXEC");
            if (result == RespValue.NullValue.INSTANCE)
                throw new FencingException("function load lost the target fence");
            assertTransaction(result, "FUNCTION LOAD");
        } catch (RuntimeException | IOException error) {
            unwatchQuietly();
            throw error;
        }
    }

    /**
     * Cluster-node variant without a fence: only the channel's anchor slot carries one
     * (ADR-040 §1), so the lease guard before and after the command bounds a stale writer, the
     * same way it bounds the business commands of the other nodes (§7). FUNCTION LOAD REPLACE
     * with the same library is idempotent, and the next full sync loads the current one.
     */
    void loadFunction(byte[] payload, LeaseGuard leaseGuard) throws IOException {
        leaseGuard.assertValid();
        failOnError(command(bytes("FUNCTION"), bytes("LOAD"), bytes("REPLACE"), payload), "FUNCTION LOAD");
        leaseGuard.assertValid();
    }

    public FencePublication publishFence(TargetFence requested, LeaseGuard leaseGuard) throws IOException {
        return publishFence(requested, leaseGuard, fenceKey, checkpointKey);
    }

    /**
     * Two round trips (ADR-040 §2): {@code [WATCH fence cursor, GET fence, GET cursor]} validates
     * both keys in one window, then {@code [MULTI, SET fence, EXEC]} publishes inside that window.
     * The cursor read here is the recovery entry point, so no separate GET follows. A cursor or
     * fence value this worker cannot decode (a pending marker left by protocol v2 included) is
     * not ours to interpret: the task blocks on the reserved namespace instead of failing, which
     * would purge the keys.
     */
    private FencePublication publishFence(TargetFence requested, LeaseGuard leaseGuard,
            byte[] operationFenceKey, byte[] operationCursorKey) throws IOException {
        for (int attempt = 0; attempt < 20; attempt++) {
            ControlState state = readControlState(leaseGuard, operationFenceKey, operationCursorKey);
            if (state.fence().isPresent()) {
                TargetFence existing = state.fence().get();
                if (!existing.epoch().equals(requested.epoch())) {
                    command("UNWATCH");
                    throw new SyncBlockedException("BLOCKED_RESERVED_NAMESPACE",
                            "target fence belongs to another full sync epoch");
                }
                if (existing.generation() > requested.generation()) {
                    command("UNWATCH");
                    throw new FencingException("target fence belongs to a newer worker generation");
                }
                if (existing.generation() == requested.generation() && !existing.ownedBy(requested)) {
                    command("UNWATCH");
                    throw new FencingException("target fence generation belongs to another runtime");
                }
            }
            if (state.cursor().isPresent() && !state.cursor().get().epoch().equals(requested.epoch())) {
                command("UNWATCH");
                throw new SyncBlockedException("BLOCKED_RESERVED_NAMESPACE",
                        "target checkpoint belongs to another full sync epoch");
            }
            leaseGuard.assertValid();
            codec.writeCommandBuffered(bytes("MULTI"));
            codec.writeCommandBuffered(bytes("SET"), operationFenceKey, requested.encode());
            codec.writeCommandBuffered(bytes("EXEC"));
            codec.flush();
            expectOk(codec.read(), "MULTI");
            expectQueued(codec.read());
            RespValue result = codec.read();
            if (result == RespValue.NullValue.INSTANCE)
                continue;
            assertTransaction(result, "target fence transaction");
            return new FencePublication(requested, state.cursor());
        }
        throw new IllegalStateException("target fence transaction remained contended");
    }

    /** Fence and cursor as read inside one WATCH window. */
    public record ControlState(Optional<TargetFence> fence, Optional<TargetCheckpoint> cursor) {
    }

    /**
     * {@code [WATCH fence cursor, GET fence, GET cursor]} in one flush (ADR-040 §3 step 1). The
     * WATCH stays open for the caller's {@link #writeCursor}; nothing is written here, so a
     * failure only costs the connection, which the caller closes.
     */
    ControlState readControlState(LeaseGuard leaseGuard) throws IOException {
        return readControlState(leaseGuard, fenceKey, checkpointKey);
    }

    private ControlState readControlState(LeaseGuard leaseGuard, byte[] operationFenceKey,
            byte[] operationCursorKey) throws IOException {
        leaseGuard.assertValid();
        codec.writeCommandBuffered(bytes("WATCH"), operationFenceKey, operationCursorKey);
        codec.writeCommandBuffered(bytes("GET"), operationFenceKey);
        codec.writeCommandBuffered(bytes("GET"), operationCursorKey);
        codec.flush();
        RespValue watched = codec.read();
        RespValue fenceValue = codec.read();
        RespValue cursorValue = codec.read();
        expectOk(watched, "WATCH");
        return new ControlState(fence(fenceValue), checkpoint(cursorValue));
    }

    /**
     * Standalone target: the whole batch as one atomic transaction, {@code [MULTI, commands…,
     * EXEC]} in one flush, inside the WATCH window of the preceding {@link #readControlState}.
     * EXEC clears every WATCH, so the window for the cursor write is re-armed in the same flush
     * ({@code WATCH fence cursor, GET fence}) and the fence is read back; {@link #writeCursor}
     * runs under it. A nil EXEC means the window was broken (fence or cursor changed) and nothing
     * was applied. A command refused at queue time applies nothing (EXEC answers EXECABORT); every
     * reply of the flush is consumed, so the connection stays usable.
     */
    void applyMulti(List<CommandPlan.PlannedCommand> commands, TargetFence expectedFence,
            LeaseGuard leaseGuard) throws IOException {
        rejectDestructive(commands);
        leaseGuard.assertValid();
        TargetCommandRejectedException queueTime = null;
        int rejected = 0;
        RespValue applied;
        RespValue rearmed;
        RespValue fenceValue;
        boolean multiUncommitted = false;
        try {
            if (commands.isEmpty() || multiChunkEnd(commands, 0) == commands.size()) {
                multiUncommitted = true;
                codec.writeCommandBuffered(bytes("MULTI"));
                for (CommandPlan.PlannedCommand planned : commands)
                    codec.writeCommandBuffered(planned);
                codec.writeCommandBuffered(bytes("EXEC"));
                codec.writeCommandBuffered(bytes("WATCH"), fenceKey, checkpointKey);
                codec.writeCommandBuffered(bytes("GET"), fenceKey);
                codec.flush();
                expectOk(codec.read(), "MULTI");
                for (int i = 0; i < commands.size(); i++) {
                    RespValue queued = codec.read();
                    if (queued instanceof RespValue.Error) {
                        rejected++;
                        if (queueTime == null)
                            queueTime = TargetCommandRejectedException.queueTime(i, commands.get(i), queued);
                    } else if (queueTime == null)
                        expectQueued(queued);
                }
                leaseGuard.assertValid();
                applied = codec.read();
                rearmed = codec.read();
                fenceValue = codec.read();
                multiUncommitted = false;
            } else {
                multiUncommitted = true;
                int offset = 0;
                while (offset < commands.size()) {
                    leaseGuard.assertValid();
                    int end = multiChunkEnd(commands, offset);
                    boolean first = offset == 0;
                    boolean last = end == commands.size();
                    if (first)
                        codec.writeCommandBuffered(bytes("MULTI"));
                    for (int i = offset; i < end; i++)
                        codec.writeCommandBuffered(commands.get(i));
                    if (last) {
                        codec.writeCommandBuffered(bytes("EXEC"));
                        codec.writeCommandBuffered(bytes("WATCH"), fenceKey, checkpointKey);
                        codec.writeCommandBuffered(bytes("GET"), fenceKey);
                    }
                    codec.flush();
                    if (first)
                        expectOk(codec.read(), "MULTI");
                    for (int i = offset; i < end; i++) {
                        RespValue queued = codec.read();
                        if (queued instanceof RespValue.Error) {
                            rejected++;
                            if (queueTime == null)
                                queueTime = TargetCommandRejectedException.queueTime(i, commands.get(i), queued);
                        } else if (queueTime == null)
                            expectQueued(queued);
                    }
                    offset = end;
                }
                leaseGuard.assertValid();
                applied = codec.read();
                rearmed = codec.read();
                fenceValue = codec.read();
                multiUncommitted = false;
            }
        } catch (IOException | RuntimeException failure) {
            // Never leave a half-open MULTI on a socket after a mid-chunk lease loss or protocol error;
            // closing causes Redis to discard the uncommitted transaction cleanly.
            if (multiUncommitted)
                close();
            throw failure;
        }
        expectOk(rearmed, "WATCH");
        assertFenceValue(fenceValue, expectedFence);
        if (queueTime != null)
            throw queueTime.withRejected(rejected);
        if (applied == RespValue.NullValue.INSTANCE)
            throw new FencingException("target batch lost the WATCH window on the target");
        if (!(applied instanceof RespValue.Array array) || array.values().size() != commands.size())
            throw new RespProtocolException("EXEC returned an unexpected response");
        TargetCommandRejectedException failed = null;
        int failedCount = 0;
        for (int i = 0; i < commands.size(); i++) {
            RespValue reply = array.values().get(i);
            if (!(reply instanceof RespValue.Error))
                continue;
            failedCount++;
            if (failed == null)
                failed = TargetCommandRejectedException.execTime(i, commands.get(i), reply);
        }
        // EXEC answers each command on its own: the ones not refused took effect, MULTI or not.
        if (failed != null)
            throw failed.beside(commands.size() - failedCount).withRejected(failedCount);
    }

    /**
     * One target node, one logical batch (ADR-061). No second count or byte window on the wire.
     * A single command cannot elicit a normal reply before the entire request has been sent.
     */
    void applyPipeline(List<CommandPlan.PlannedCommand> commands, LeaseGuard leaseGuard) throws IOException {
        rejectDestructive(commands);
        TargetCommandRejectedException rejected = null;
        try {
            if (commands.size() > 1) {
                rejected = duplexPipeline(commands, leaseGuard);
            } else if (!commands.isEmpty()) {
                writePipeline(commands, leaseGuard);
                rejected = readPipelineReplies(commands);
            }
            leaseGuard.assertValid();
        } catch (IOException | RuntimeException | Error failure) {
            close(); // An incomplete reply stream cannot be reused, even after a lost lease.
            throw failure;
        }
        if (rejected != null)
            throw rejected;
    }

    private void writePipeline(List<CommandPlan.PlannedCommand> commands, LeaseGuard leaseGuard)
            throws IOException {
        writePipelineBuffered(commands, leaseGuard);
        flushPipeline(leaseGuard);
    }

    /** ADR-075: one writer may put multiple ordered business groups in one flush. */
    void writePipelineBuffered(List<CommandPlan.PlannedCommand> commands, LeaseGuard leaseGuard)
            throws IOException {
        for (var command : commands) {
            checkPipeline(leaseGuard);
            codec.writeCommandBuffered(command);
        }
    }

    void flushPipeline(LeaseGuard leaseGuard) throws IOException {
        // Large arguments may have gone straight to the socket. Never flush a buffered tail after lease loss.
        checkPipeline(leaseGuard);
        codec.flush();
    }

    private static void checkPipeline(LeaseGuard leaseGuard) {
        leaseGuard.assertValid();
        if (Thread.currentThread().isInterrupted())
            throw new CancellationException("cluster pipeline interrupted");
    }

    /** Drain the entire group, including replies after the first Redis rejection, before reusing the socket. */
    private TargetCommandRejectedException readPipelineReplies(List<CommandPlan.PlannedCommand> commands)
            throws IOException {
        return readPipelineReplies(commands, null);
    }

    /** The shared socket can carry any planned command. Only plain SET requires an OK reply. */
    TargetCommandRejectedException readPipelineReplies(List<CommandPlan.PlannedCommand> commands, LeaseGuard lease)
            throws IOException {
        TargetCommandRejectedException rejected = null;
        int count = 0;
        for (int i = 0; i < commands.size(); i++) {
            if (lease != null)
                checkPipeline(lease);
            RespValue response = codec.read();
            if (response instanceof RespValue.Error reply) {
                count++;
                // A later permanent error must veto a retry even when a MOVED came first.
                if (rejected == null || (rejected.errorClass() == TargetErrorClass.TRANSIENT
                        && TargetErrorClass.of(reply) == TargetErrorClass.PERMANENT))
                    rejected = TargetCommandRejectedException.execTime(i, commands.get(i), reply);
            } else if (lease != null && commands.get(i).isPlainSet()
                    && !(response instanceof RespValue.Simple ok && "OK".equals(ok.value())))
                throw new RespProtocolException("unexpected Cluster SET response");
        }
        return rejected == null ? null : rejected.withRejected(count);
    }

    private TargetCommandRejectedException duplexPipeline(List<CommandPlan.PlannedCommand> commands,
            LeaseGuard leaseGuard) throws IOException {
        // A socket has independent input and output. On failure either side must unblock the other
        // before the scope joins the reader, especially if the writer loses its lease mid-batch.
        try (var scope = Executors.newVirtualThreadPerTaskExecutor()) {
            var reader = scope.submit(() -> {
                try {
                    return readPipelineReplies(commands);
                } catch (Exception | Error failure) {
                    close();
                    throw failure;
                }
            });
            try {
                writePipeline(commands, leaseGuard);
                return reader.get();
            } catch (InterruptedException interrupted) {
                close();
                Thread.currentThread().interrupt();
                throw new CancellationException("interrupted waiting for cluster pipeline replies");
            } catch (ExecutionException failed) {
                if (failed.getCause() instanceof RuntimeException error)
                    throw error;
                if (failed.getCause() instanceof Error error)
                    throw error;
                throw (IOException) failed.getCause();
            } catch (IOException | RuntimeException | Error failure) {
                close();
                throw failure;
            }
        }
    }

    private static int multiChunkEnd(List<CommandPlan.PlannedCommand> commands, int offset) {
        int end = offset;
        long chunkBytes = 0;
        while (end < commands.size() && end - offset < MULTI_IO_CHUNK_COMMANDS) {
            long cmdBytes = commands.get(end).encodedBytes();
            if (end > offset && chunkBytes + cmdBytes > MULTI_IO_CHUNK_BYTES)
                break;
            chunkBytes += cmdBytes;
            end++;
        }
        return end;
    }

    /**
     * {@code [MULTI, SET cursor, EXEC]} in one flush, protected by the WATCH window of the
     * {@link #readControlState} that preceded it (ADR-040 §3 step 3). A nil EXEC means fence or
     * cursor changed in between: this writer no longer owns the target.
     */
    void writeCursor(TargetCheckpoint next, LeaseGuard leaseGuard) throws IOException {
        writeControl(checkpointKey, next.encode(), "target cursor transaction", leaseGuard);
    }

    private void writeControl(byte[] key, byte[] value, String operation, LeaseGuard leaseGuard)
            throws IOException {
        leaseGuard.assertValid();
        codec.writeCommandBuffered(bytes("MULTI"));
        codec.writeCommandBuffered(bytes("SET"), key, value);
        codec.writeCommandBuffered(bytes("EXEC"));
        codec.flush();
        expectOk(codec.read(), "MULTI");
        expectQueued(codec.read());
        RespValue result = codec.read();
        if (result == RespValue.NullValue.INSTANCE)
            throw new FencingException(operation + " lost the WATCH window on the target");
        assertTransaction(result, operation);
    }

    static void rejectDestructive(List<CommandPlan.PlannedCommand> commands) {
        for (var planned : commands) {
            if (io.github.susongyan.redisops.sync.contract.SyncCommandCapabilities.destructive(planned.commandName()))
                throw new SyncBlockedException("BLOCKED_DESTRUCTIVE_BATCH_CONFIRMATION",
                        "database-wide deletion would erase the batch confirmation state");
        }
    }

    /**
     * One standalone batch in three round trips (ADR-040 §3): read and validate in a WATCH
     * window, apply the commands atomically, write the cursor inside the same window. Callers
     * that recover from a lost connection between the stages drive the stages themselves
     * ({@link TargetBatchApplier}); this method suits callers without that recovery.
     */
    public TargetCheckpoint apply(List<CommandPlan.PlannedCommand> commands, TargetCheckpoint next,
            TargetFence expectedFence, LeaseGuard leaseGuard)
            throws IOException {
        CursorDecision decision = CursorDecision.of(readControlState(leaseGuard), next, expectedFence);
        if (decision.sendCommands())
            applyMulti(commands, expectedFence, leaseGuard);
        if (decision.writeCursor())
            writeCursor(decision.outcome(), leaseGuard);
        return decision.outcome();
    }

    @Override
    public void close() {
        try {
            socket.close();
        } catch (IOException ignored) {
            // Best effort during shutdown.
        }
    }

    private void authenticate(WorkerRedisConnectionProfile profile) throws IOException {
        if (profile.password() == null)
            return;
        byte[] password = encode(profile.password());
        try {
            if (profile.username() == null || profile.username().isBlank())
                expectOk(command(bytes("AUTH"), password), "AUTH");
            else
                expectOk(command(bytes("AUTH"), bytes(profile.username()), password), "AUTH");
        } finally {
            java.util.Arrays.fill(password, (byte) 0);
        }
    }

    private RespValue command(String... arguments) throws IOException {
        codec.writeCommand(arguments);
        return codec.read();
    }

    private RespValue command(byte[]... arguments) throws IOException {
        codec.writeCommand(arguments);
        return codec.read();
    }

    private Optional<TargetCheckpoint> checkpoint(RespValue value) {
        if (value == RespValue.NullValue.INSTANCE)
            return Optional.empty();
        if (!(value instanceof RespValue.Bulk bulk))
            throw new RespProtocolException("checkpoint GET returned an unexpected response");
        return Optional.of(TargetCheckpoint.decode(bulk.value()));
    }

    private Optional<TargetFence> fence(RespValue value) {
        if (value == RespValue.NullValue.INSTANCE)
            return Optional.empty();
        if (!(value instanceof RespValue.Bulk bulk))
            throw new RespProtocolException("fence GET returned an unexpected response: "
                    + value.getClass().getSimpleName());
        try {
            return Optional.of(TargetFence.decode(bulk.value()));
        } catch (RuntimeException unreadable) {
            // A fence this worker cannot parse is not a protocol accident: the key is ours, the
            // value is not, and only an operator can tell which attempt wrote it.
            throw new SyncBlockedException("BLOCKED_RESERVED_NAMESPACE",
                    "reserved fence key contains invalid data");
        }
    }

    private void assertFenceValue(RespValue value, TargetFence expected) {
        Optional<TargetFence> actual = fence(value);
        if (actual.isEmpty() || !actual.get().ownedBy(expected))
            throw new FencingException("target fence no longer belongs to this worker runtime");
    }

    private void unwatchQuietly() {
        try {
            command("UNWATCH");
        } catch (Exception ignored) {
            // The connection is closed by the caller when its fencing operation fails.
        }
    }

    private static void assertTransaction(RespValue result, String operation) {
        if (!(result instanceof RespValue.Array array))
            throw new RespProtocolException("EXEC returned an unexpected response");
        for (RespValue item : array.values())
            failOnError(item, operation);
    }

    private static void expectOk(RespValue value, String command) {
        if (value instanceof RespValue.Simple simple && "OK".equalsIgnoreCase(simple.value()))
            return;
        failOnError(value, command);
        throw new RespProtocolException(command + " did not return OK");
    }

    /**
     * One queued command. {@code request} names the RESTORE the reply answers inside a full restore
     * batch (null for the progress key that follows them): its refusal here is that value's.
     */
    private static void expectQueued(RespValue value) {
        expectQueued(value, null, 0, 1);
    }

    private static void expectQueued(RespValue value, RestoreRequest request, int index, int batchSize) {
        if (value instanceof RespValue.Simple simple && "QUEUED".equalsIgnoreCase(simple.value()))
            return;
        if (request != null && value instanceof RespValue.Error error)
            throw FullRestoreRejectedException.restoring(request, index, batchSize, error.value());
        failOnError(value, "queued command");
        throw new RespProtocolException("target command was not queued");
    }

    private static void failOnError(RespValue value, String command) {
        if (value instanceof RespValue.Error error)
            throw new RedisErrorException(command, error.value());
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] encode(char[] value) {
        try {
            ByteBuffer encoded = StandardCharsets.UTF_8.newEncoder().encode(CharBuffer.wrap(value));
            byte[] result = new byte[encoded.remaining()];
            encoded.get(result);
            if (encoded.hasArray())
                java.util.Arrays.fill(encoded.array(), (byte) 0);
            return result;
        } catch (Exception error) {
            throw new RespProtocolException("cannot encode Redis password", error);
        }
    }

    private static boolean startsWith(byte[] value, byte[] prefix) {
        if (value.length < prefix.length)
            return false;
        for (int i = 0; i < prefix.length; i++)
            if (value[i] != prefix[i])
                return false;
        return true;
    }

    private static byte[] concat(byte[] left, byte[] right) {
        byte[] result = java.util.Arrays.copyOf(left, left.length + right.length);
        System.arraycopy(right, 0, result, left.length, right.length);
        return result;
    }

    private static Keyspace standaloneKeyspace(long taskId, String channel) {
        String safeChannel = safeChannel(channel);
        return new Keyspace(
                bytes("__redis_ops_sync_ckpt__:{" + taskId + "}:" + safeChannel),
                bytes("__redis_ops_sync_fence__:{" + taskId + "}:" + safeChannel),
                bytes("__redis_ops_sync_full_progress__:{" + taskId + "}:" + safeChannel + ":"));
    }

    static String safeChannel(String channel) {
        if (channel == null || channel.isBlank() || !channel.matches("[A-Za-z0-9._-]+"))
            throw new IllegalArgumentException("invalid sync channel");
        return channel;
    }

    private static int lastIndexOf(byte[] value, byte expected) {
        for (int i = value.length - 1; i >= 0; i--)
            if (value[i] == expected)
                return i;
        throw new IllegalArgumentException("full progress key has no separator");
    }

    private record Keyspace(byte[] checkpoint, byte[] fence, byte[] fullProgressPrefix) {
        private Keyspace {
            checkpoint = checkpoint.clone();
            fence = fence.clone();
            fullProgressPrefix = fullProgressPrefix.clone();
        }
    }

    public record FencePublication(TargetFence fence, Optional<TargetCheckpoint> checkpoint) {
    }

    /**
     * Owns its key and payload: the constructor takes one defensive copy, and accessors return the
     * stored arrays directly (a copy per access would multiply the heap cost of every large key
     * flowing through the restore queue — callers only read them).
     */
    public record RestoreRequest(byte[] key, long absoluteExpireMillis, byte[] payload) {
        public RestoreRequest {
            key = key.clone();
            payload = payload.clone();
        }

        /** Wire-level size estimate used for queue budgeting and transaction byte caps. */
        public long estimatedBytes() {
            return key.length + payload.length + 128L;
        }
    }

    public static final class FencingException extends IllegalStateException {
        public FencingException(String message) {
            super(message);
        }
    }
}
