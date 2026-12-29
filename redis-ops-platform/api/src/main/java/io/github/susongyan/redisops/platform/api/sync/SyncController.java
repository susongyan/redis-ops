package io.github.susongyan.redisops.platform.api.sync;

import io.github.susongyan.redisops.platform.api.*;
import io.github.susongyan.redisops.platform.application.IdempotencyService;
import io.github.susongyan.redisops.platform.application.sync.SyncService;
import io.github.susongyan.redisops.platform.common.PageResult;
import io.github.susongyan.redisops.platform.domain.asset.ClusterMode;
import io.github.susongyan.redisops.platform.domain.sync.*;
import io.github.susongyan.redisops.sync.contract.SyncCommandCapabilities;
import io.github.susongyan.redisops.sync.contract.SyncCommandCapability;
import io.github.susongyan.redisops.sync.contract.SyncCommandPolicy;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.Valid;
import jakarta.validation.constraints.*;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

import java.util.*;

@RestController
public class SyncController {
    private final SyncService service;
    private final IdempotencyService idempotency;
    public SyncController(SyncService service, IdempotencyService idempotency) {
        this.service = service;
        this.idempotency = idempotency;
    }

    @PostMapping("/api/v1/sync-tasks")
    @ResponseStatus(HttpStatus.CREATED)
    ApiResponse<SyncTask> create(@RequestHeader("Idempotency-Key") String key,
            @Valid @RequestBody SyncTaskRequest body, HttpServletRequest request) {
        String operator = operator(request);
        return wrap(idempotency.execute(operator, key, "SYNC_TASK_CREATE", body,
                () -> service.create(body.relationId, body.sourceClusterId, body.targetClusterId, body.purpose,
                        body.syncMode, body.sourceDb, body.targetDb, body.includePatterns, body.excludePatterns,
                        body.rateLimitOps, body.bandwidthLimitBytesPerSecond, body.spoolLimitBytes,
                        body.fullApplyConcurrency, body.fullApplyPipelineSize,
                        body.incrementalApplyPipelineSize, body.bufferMode,
                        body.commandPolicy == null ? null : body.commandPolicy.allowDestructiveCommands,
                        body.commandPolicy == null ? null : body.commandPolicy.allowSafeSplit,
                        body.commandPolicy == null ? null : body.commandPolicy.additionalBlockedCommands,
                        body.commandPolicy == null ? null : body.commandPolicy.policyVersion, operator),
                x -> x.id().toString(), id -> service.get(Long.parseLong(id))), request);
    }

    @GetMapping("/api/v1/sync-tasks")
    ApiResponse<List<SyncTask>> list(@RequestParam(required = false) Long relationId, HttpServletRequest request) {
        return wrap(service.list(relationId), request);
    }

    @GetMapping("/api/v1/sync-buffer-modes")
    ApiResponse<List<String>> bufferModes(HttpServletRequest request) {
        return wrap(service.selectableBufferModes(), request);
    }

    @GetMapping("/api/v1/sync-command-capabilities")
    ApiResponse<CommandCapabilityResponse> commandCapabilities(
            @RequestParam ClusterMode targetMode,
            @RequestParam(defaultValue = "false") boolean allowDestructiveCommands,
            @RequestParam(defaultValue = "true") boolean allowSafeSplit,
            @RequestParam(required = false) Set<String> additionalBlockedCommands,
            @RequestParam(defaultValue = "v3") String policyVersion,
            HttpServletRequest request) {
        var policy = new SyncCommandPolicy(allowDestructiveCommands, allowSafeSplit,
                additionalBlockedCommands, policyVersion);
        return wrap(new CommandCapabilityResponse(targetMode, policy, "BLOCK",
                SyncCommandCapabilities.all(targetMode == ClusterMode.CLUSTER, policy)), request);
    }

    @GetMapping("/api/v1/sync-tasks/{id}")
    ApiResponse<TaskDetail> get(@PathVariable long id, HttpServletRequest request) {
        PageResult<SyncTaskEvent> events = service.events(id, 1, 20);
        return wrap(new TaskDetail(service.get(id), events.items(), events.total(),
                service.runtime(id).orElse(null), service.channels(id),
                service.precheck(id).orElse(null), service.metrics(id, 100), service.fullProgress(id),
                service.skippedKeys(id)), request);
    }

    @GetMapping("/api/v1/sync-task-workers")
    ApiResponse<List<SyncWorkerAssignment>> workers(@RequestParam List<Long> taskIds, HttpServletRequest request) {
        return wrap(service.workerAssignments(taskIds), request);
    }

    @GetMapping("/api/v1/sync-workers")
    ApiResponse<List<SyncWorkerInstance>> workerRegistry(HttpServletRequest request) {
        return wrap(service.workers(), request);
    }

    @GetMapping("/api/v1/sync-worker-tasks")
    ApiResponse<List<SyncWorkerRuntimeRow>> workerRuntimes(HttpServletRequest request) {
        return wrap(service.workerRuntimes(), request);
    }

    @GetMapping("/api/v1/sync-workers/{instanceName}/load")
    ApiResponse<WorkerLoad> workerLoad(@PathVariable String instanceName, HttpServletRequest request) {
        return wrap(service.workerLoad(instanceName), request);
    }

    @GetMapping("/api/v1/sync-tasks/{id}/events")
    ApiResponse<PageResult<SyncTaskEvent>> events(@PathVariable long id,
            @RequestParam(defaultValue = "1") int page,
            @RequestParam(defaultValue = "20") int size, HttpServletRequest request) {
        return wrap(service.events(id, page, size), request);
    }

    @PostMapping("/api/v1/sync-tasks/{id}/prechecks")
    @ResponseStatus(HttpStatus.ACCEPTED)
    ApiResponse<SyncTask> precheck(@PathVariable long id, @RequestHeader("Idempotency-Key") String key,
            @RequestHeader("If-Match") long version,
            @RequestBody(required = false) @Valid PrecheckRequest body, HttpServletRequest request) {
        return action(request, key, "SYNC_PRECHECK", body == null ? Map.of("taskId", id) : body.idempotencyInput(),
                () -> service.requestPrecheck(id, version, body == null ? null : body.workerInstance(),
                        body == null ? null : body.resetMode(), operator(request), key));
    }

    @GetMapping("/api/v1/sync-tasks/{id}/precheck")
    ApiResponse<SyncPrecheckReport> precheckResult(@PathVariable long id, HttpServletRequest request) {
        return wrap(service.precheck(id).orElse(null), request);
    }

    @PostMapping("/api/v1/sync-tasks/{id}/start")
    @ResponseStatus(HttpStatus.ACCEPTED)
    ApiResponse<SyncTask> start(@PathVariable long id, @RequestHeader("Idempotency-Key") String key,
            @RequestHeader("If-Match") long version, @Valid @RequestBody StartRequest body,
            HttpServletRequest request) {
        return action(request, key, "SYNC_START", body.idempotencyInput(),
                () -> service.requestStart(id, version, body.writeFenced,
                        body.writeFenceNote, body.resetMode, body.allowTargetFlush, body.workerInstance(),
                        body.clearWorkerAssignment(), body.confirmTaskNo(), operator(request), key));
    }

    @PostMapping("/api/v1/sync-tasks/{id}/pause")
    @ResponseStatus(HttpStatus.ACCEPTED)
    ApiResponse<SyncTask> pause(@PathVariable long id, @RequestHeader("Idempotency-Key") String key,
            @RequestHeader("If-Match") long version, HttpServletRequest request) {
        return action(request, key, "SYNC_PAUSE", Map.of("taskId", id),
                () -> service.requestPause(id, version, operator(request), key));
    }

    @PostMapping("/api/v1/sync-tasks/{id}/resume")
    @ResponseStatus(HttpStatus.ACCEPTED)
    ApiResponse<SyncTask> resume(@PathVariable long id, @RequestHeader("Idempotency-Key") String key,
            @RequestHeader("If-Match") long version, HttpServletRequest request) {
        return action(request, key, "SYNC_RESUME", Map.of("taskId", id),
                () -> service.requestResume(id, version, operator(request), key));
    }

    @PostMapping("/api/v1/sync-tasks/{id}/restart-full")
    @ResponseStatus(HttpStatus.ACCEPTED)
    ApiResponse<SyncTask> restartFull(@PathVariable long id, @RequestHeader("Idempotency-Key") String key,
            @RequestHeader("If-Match") long version, @Valid @RequestBody RestartFullRequest body,
            HttpServletRequest request) {
        return action(request, key, "SYNC_RESTART_FULL", body, () -> service.requestRestartFull(id, version,
                body.resetMode, body.allowTargetFlush, body.writeFenced, body.writeFenceNote, operator(request),
                key));
    }

    @PostMapping("/api/v1/sync-tasks/{id}/finish")
    @ResponseStatus(HttpStatus.ACCEPTED)
    ApiResponse<SyncTask> finish(@PathVariable long id, @RequestHeader("Idempotency-Key") String key,
            @RequestHeader("If-Match") long version, @Valid @RequestBody FinishRequest body,
            HttpServletRequest request) {
        return action(request, key, "SYNC_FINISH", body, () -> service.requestFinish(id, version,
                body.sourceWriteFenced, body.sourceFenceNote, operator(request), key));
    }

    @PostMapping("/api/v1/sync-tasks/{id}/cancel")
    @ResponseStatus(HttpStatus.ACCEPTED)
    ApiResponse<SyncTask> cancel(@PathVariable long id, @RequestHeader("Idempotency-Key") String key,
            @RequestHeader("If-Match") long version, HttpServletRequest request) {
        return action(request, key, "SYNC_CANCEL", Map.of("taskId", id),
                () -> service.requestCancel(id, version, operator(request), key));
    }

    @PostMapping("/api/v1/sync-tasks/{id}/spool-cleanup")
    @ResponseStatus(HttpStatus.ACCEPTED)
    ApiResponse<SyncTask> spoolCleanup(@PathVariable long id, @RequestHeader("Idempotency-Key") String key,
            HttpServletRequest request) {
        return action(request, key, "SYNC_SPOOL_CLEANUP", Map.of("taskId", id),
                () -> service.requestSpoolCleanup(id, operator(request)));
    }

    @PutMapping("/api/v1/sync-tasks/{id}/limits")
    @ResponseStatus(HttpStatus.ACCEPTED)
    ApiResponse<SyncTask> limits(@PathVariable long id, @RequestHeader("Idempotency-Key") String key,
            @RequestHeader("If-Match") long version, @Valid @RequestBody LimitRequest body,
            HttpServletRequest request) {
        return action(request, key, "SYNC_LIMITS", body, () -> service.updateLimits(id, version, body.rateLimitOps,
                body.bandwidthLimitBytesPerSecond, body.spoolLimitBytes, body.fullApplyConcurrency,
                body.fullApplyPipelineSize, body.incrementalApplyPipelineSize, body.bufferMode,
                operator(request), key));
    }

    @GetMapping("/api/v1/sync-tasks/{id}/runtime")
    ApiResponse<SyncRuntime> runtime(@PathVariable long id, HttpServletRequest request) {
        return wrap(service.runtime(id).orElse(null), request);
    }
    @GetMapping("/api/v1/sync-tasks/{id}/channels")
    ApiResponse<List<SyncChannelCheckpoint>> channels(@PathVariable long id, HttpServletRequest request) {
        return wrap(service.channels(id), request);
    }
    @GetMapping("/api/v1/sync-tasks/{id}/metrics")
    ApiResponse<List<SyncMetricSnapshot>> metrics(@PathVariable long id,
            @RequestParam(defaultValue = "100") int limit, HttpServletRequest request) {
        return wrap(service.metrics(id, limit), request);
    }
    @GetMapping("/api/v1/sync-tasks/{id}/full-progress")
    ApiResponse<List<SyncFullProgress>> fullProgress(@PathVariable long id, HttpServletRequest request) {
        return wrap(service.fullProgress(id), request);
    }

    @GetMapping("/api/v1/switchovers/{id}")
    ApiResponse<Switchover> getSwitchover(@PathVariable long id, HttpServletRequest request) {
        return wrap(service.getSwitchover(id), request);
    }
    @PostMapping("/api/v1/switchovers/{id}/source-fence-confirm")
    ApiResponse<Switchover> sourceFence(@PathVariable long id, @RequestHeader("Idempotency-Key") String key,
            @RequestHeader("If-Match") long version,
            @Valid @RequestBody SourceFenceRequest body, HttpServletRequest request) {
        String operator = operator(request);
        return wrap(idempotency.execute(operator, key, "SWITCHOVER_SOURCE_FENCE", body,
                () -> service.confirmSourceFence(id, version, body.note, operator, key), x -> x.id().toString(),
                rid -> service.getSwitchover(Long.parseLong(rid))), request);
    }
    @PostMapping("/api/v1/switchovers/{id}/confirm")
    ApiResponse<Switchover> confirm(@PathVariable long id, @RequestHeader("Idempotency-Key") String key,
            @RequestHeader("If-Match") long version, HttpServletRequest request) {
        String operator = operator(request);
        return wrap(idempotency.execute(operator, key, "SWITCHOVER_CONFIRM", id,
                () -> service.confirm(id, version, operator), x -> x.id().toString(),
                rid -> service.getSwitchover(Long.parseLong(rid))), request);
    }
    @PostMapping("/api/v1/switchovers/{id}/cancel")
    ApiResponse<Switchover> cancelSwitchover(@PathVariable long id, @RequestHeader("Idempotency-Key") String key,
            @RequestHeader("If-Match") long version, HttpServletRequest request) {
        String operator = operator(request);
        return wrap(idempotency.execute(operator, key, "SWITCHOVER_CANCEL", id,
                () -> service.cancel(id, version, operator), x -> x.id().toString(),
                rid -> service.getSwitchover(Long.parseLong(rid))), request);
    }

    public record SyncTaskRequest(Long relationId, Long sourceClusterId, Long targetClusterId, SyncPurpose purpose,
            SyncMode syncMode, Integer sourceDb, Integer targetDb,
            @Size(max = 100) List<String> includePatterns, @Size(max = 100) List<String> excludePatterns,
            @PositiveOrZero Long rateLimitOps, @PositiveOrZero Long bandwidthLimitBytesPerSecond,
            @Positive Long spoolLimitBytes,
            @Min(1) @Max(64) Integer fullApplyConcurrency,
            @Min(1) @Max(10000) Integer fullApplyPipelineSize,
            @Min(1) @Max(10000) Integer incrementalApplyPipelineSize,
            @Pattern(regexp = "SPOOL|MEMORY|HYBRID") String bufferMode,
            @Valid SyncCommandPolicyRequest commandPolicy, Boolean confirmFullKeyspace) {
        @AssertTrue(message = "full keyspace requires explicit confirmation")
        public boolean isFullKeyspaceConfirmed() {
            boolean full = includePatterns == null || includePatterns.isEmpty()
                    || includePatterns.stream().anyMatch(pattern -> pattern != null && pattern.matches("\\*+"));
            return !full || Boolean.TRUE.equals(confirmFullKeyspace);
        }
    }
    public record SyncCommandPolicyRequest(
            Boolean allowDestructiveCommands,
            Boolean allowSafeSplit,
            @Size(max = 100) Set<@Pattern(regexp = "[A-Za-z][A-Za-z0-9_-]{0,63}") String> additionalBlockedCommands,
            @Pattern(regexp = "v[123]") String policyVersion) {
    }
    public record CommandCapabilityResponse(
            ClusterMode targetMode,
            SyncCommandPolicy policy,
            String unknownCommandPolicy,
            List<SyncCommandCapability> commands) {
    }
    // IdempotencyService hashes the record's string representation, including its simple
    // name and component order. Keep completed requests replayable across the M1 upgrade.
    private static final class LegacyInputs {
        record PrecheckRequest(String workerInstance) {
        }
        record StartRequest(boolean writeFenced, String writeFenceNote, String resetMode, boolean allowTargetFlush,
                String workerInstance, boolean clearWorkerAssignment) {
        }
    }
    public record PrecheckRequest(@Size(max = 128) String workerInstance,
            @Pattern(regexp = "PRESERVE|FLUSH") String resetMode) {
        Object idempotencyInput() {
            return resetMode == null ? new LegacyInputs.PrecheckRequest(workerInstance) : this;
        }
    }
    // clearWorkerAssignment defaults to false when the field is omitted (CONTRACT.md 契约 3):
    // workerInstance = null keeps the assignment chosen at precheck time, it never clears it.
    public record StartRequest(boolean writeFenced, String writeFenceNote,
            @Pattern(regexp = "PRESERVE|FLUSH") String resetMode, boolean allowTargetFlush,
            @Size(max = 128) String workerInstance, boolean clearWorkerAssignment,
            @Size(max = 64) String confirmTaskNo) {
        Object idempotencyInput() {
            return confirmTaskNo == null
                    ? new LegacyInputs.StartRequest(writeFenced, writeFenceNote, resetMode, allowTargetFlush,
                            workerInstance, clearWorkerAssignment)
                    : this;
        }
    }
    public record RestartFullRequest(Boolean writeFenced, String writeFenceNote,
            @Pattern(regexp = "PRESERVE|FLUSH") String resetMode, boolean allowTargetFlush) {
    }
    public record FinishRequest(boolean sourceWriteFenced, String sourceFenceNote) {
    }
    public record SourceFenceRequest(@NotBlank String note) {
    }
    public record LimitRequest(@NotNull @PositiveOrZero Long rateLimitOps,
            @NotNull @PositiveOrZero Long bandwidthLimitBytesPerSecond,
            @Positive long spoolLimitBytes,
            @Min(1) @Max(64) Integer fullApplyConcurrency,
            @Min(1) @Max(10000) Integer fullApplyPipelineSize,
            @Min(1) @Max(10000) Integer incrementalApplyPipelineSize,
            // null keeps the buffer as it is; a change is allowed before the precheck only (ADR-055).
            @Pattern(regexp = "SPOOL|MEMORY|HYBRID") String bufferMode) {
    }
    public record TaskDetail(SyncTask task, List<SyncTaskEvent> events, long eventTotal, SyncRuntime runtime,
            List<SyncChannelCheckpoint> channels, SyncPrecheckReport precheck,
            List<SyncMetricSnapshot> metrics, List<SyncFullProgress> fullProgress,
            List<SyncTaskEvent> skippedKeys) {
    }

    private ApiResponse<SyncTask> action(HttpServletRequest request, String key, String operation, Object body,
            java.util.function.Supplier<SyncTask> action) {
        String operator = operator(request);
        return wrap(idempotency.execute(operator, key, operation, body, action, x -> x.id().toString(),
                rid -> service.get(Long.parseLong(rid))), request);
    }
    private static String operator(HttpServletRequest request) {
        String x = request.getUserPrincipal().getName();
        return x == null ? "anonymous" : x;
    }
    private static <T> ApiResponse<T> wrap(T value, HttpServletRequest request) {
        return ApiResponse.of(value, String.valueOf(request.getAttribute(RequestIdFilter.ATTRIBUTE)));
    }
}
