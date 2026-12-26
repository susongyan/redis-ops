package io.github.susongyan.redisops.platform.api.governance;

import io.github.susongyan.redisops.platform.api.*;
import io.github.susongyan.redisops.platform.application.IdempotencyService;
import io.github.susongyan.redisops.platform.application.governance.CleanupGovernanceService;
import io.github.susongyan.redisops.platform.domain.governance.*;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.constraints.*;
import java.util.*;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

@RestController
public class CleanupGovernanceController {
    private final CleanupGovernanceService service;
    private final IdempotencyService idempotency;
    public CleanupGovernanceController(CleanupGovernanceService service, IdempotencyService idempotency) {
        this.service = service;
        this.idempotency = idempotency;
    }
    @PostMapping("/api/v1/cleanup-governance-tasks")
    @ResponseStatus(HttpStatus.CREATED)
    ApiResponse<CleanupGovernanceTask> create(@RequestHeader("Idempotency-Key") String key,
            @jakarta.validation.Valid @RequestBody Create body,
            HttpServletRequest request) {
        return response(idempotency.execute(operator(request), key, "CLEANUP_GOVERNANCE_CREATE", body,
                () -> service.create(body.clusterId, body.databaseNo, body.includePattern, body.impactLimit,
                        body.scanRatePerSecond == null ? 200 : body.scanRatePerSecond, operator(request), body.mode),
                x -> x.id().toString(), x -> service.get(Long.parseLong(x))), request);
    }
    @GetMapping("/api/v1/cleanup-governance-tasks")
    ApiResponse<List<CleanupGovernanceTask>> list(HttpServletRequest request) {
        return response(service.list(), request);
    }
    @GetMapping("/api/v1/cleanup-governance-tasks/{id}")
    ApiResponse<Detail> get(@PathVariable long id, HttpServletRequest request) {
        var runs = service.runs(id).stream().map(r -> new RunDetail(r, service.runCheckpoints(r.id()))).toList();
        return response(
                new Detail(service.get(id), service.latest(id).orElse(null), service.checkpoints(id), runs,
                        service.impact(id)),
                request);
    }
    @PostMapping("/api/v1/cleanup-governance-tasks/{id}/dry-run")
    ApiResponse<CleanupGovernanceTask> dryRun(@PathVariable long id, @RequestHeader("Idempotency-Key") String key,
            @RequestHeader("If-Match") long version, HttpServletRequest request) {
        return command(id, key, version, "CLEANUP_GOVERNANCE_DRY_RUN",
                () -> service.dryRun(id, version, operator(request), key), request);
    }
    @PostMapping("/api/v1/cleanup-governance-tasks/{id}/skip-dry-run-and-start")
    ApiResponse<CleanupGovernanceTask> skip(@PathVariable long id, @RequestHeader("Idempotency-Key") String key,
            @RequestHeader("If-Match") long version, @jakarta.validation.Valid @RequestBody Skip body,
            HttpServletRequest request) {
        return response(idempotency.execute(operator(request), key, "CLEANUP_GOVERNANCE_SKIP_DRY_RUN_AND_START",
                new Command(id, version, body),
                () -> service.skipDryRunAndStart(id, version, operator(request), body.reason(), key, body.mode,
                        body.acceptedRisk),
                x -> x.id().toString(), x -> service.get(Long.parseLong(x))), request);
    }
    record Skip(@NotBlank @Size(max = 500) String reason, @NotNull @AssertTrue Boolean confirmed,
            @NotNull @Pattern(regexp = CleanupGovernanceTask.KEY_NAME) String mode,
            @NotNull @Pattern(regexp = CleanupGovernanceTask.NAME_RISK) String acceptedRisk) {
    }
    @PostMapping("/api/v1/cleanup-governance-tasks/{id}/approve")
    ApiResponse<CleanupGovernanceTask> approve(@PathVariable long id, @RequestHeader("Idempotency-Key") String key,
            @RequestHeader("If-Match") long version, @jakarta.validation.Valid @RequestBody Approval body,
            HttpServletRequest request) {
        return command(id, key, version, "CLEANUP_GOVERNANCE_APPROVE", body,
                () -> service.approve(id, version, operator(request), body.note, body.mode, body.acceptedRisk),
                request);
    }
    @PostMapping("/api/v1/cleanup-governance-tasks/{id}/start")
    ApiResponse<CleanupGovernanceTask> start(@PathVariable long id, @RequestHeader("Idempotency-Key") String key,
            @RequestHeader("If-Match") long version, @jakarta.validation.Valid @RequestBody Start body,
            HttpServletRequest request) {
        return command(id, key, version, "CLEANUP_GOVERNANCE_START", body,
                () -> service.start(id, version, operator(request), key, body.mode, body.acceptedRisk), request);
    }
    @PostMapping("/api/v1/cleanup-governance-tasks/{id}/pause")
    ApiResponse<CleanupGovernanceTask> pause(@PathVariable long id, @RequestHeader("Idempotency-Key") String key,
            @RequestHeader("If-Match") long version, HttpServletRequest request) {
        return command(id, key, version, "CLEANUP_GOVERNANCE_PAUSE",
                () -> service.pause(id, version, operator(request)), request);
    }
    @PostMapping("/api/v1/cleanup-governance-tasks/{id}/cancel")
    ApiResponse<CleanupGovernanceTask> cancel(@PathVariable long id, @RequestHeader("Idempotency-Key") String key,
            @RequestHeader("If-Match") long version, HttpServletRequest request) {
        return command(id, key, version, "CLEANUP_GOVERNANCE_CANCEL",
                () -> service.cancel(id, version, operator(request)), request);
    }
    private ApiResponse<CleanupGovernanceTask> command(long id, String key, long version, String op,
            java.util.function.Supplier<CleanupGovernanceTask> action, HttpServletRequest request) {
        return command(id, key, version, op, null, action, request);
    }
    private ApiResponse<CleanupGovernanceTask> command(long id, String key, long version, String op, Object body,
            java.util.function.Supplier<CleanupGovernanceTask> action, HttpServletRequest request) {
        return response(idempotency.execute(operator(request), key, op, new Command(id, version, body), action,
                x -> x.id().toString(), x -> service.get(Long.parseLong(x))), request);
    }
    record Create(@Positive long clusterId, @Min(0) Integer databaseNo, String includePattern,
            @Min(1) @Max(10000000) long impactLimit, @Min(1) @Max(100000) Integer scanRatePerSecond,
            @Pattern(regexp = "STRICT|KEY_NAME") String mode) {
    }
    record Command(long id, long version, Object body) {
    }
    record Start(@NotNull @Pattern(regexp = CleanupGovernanceTask.KEY_NAME) String mode,
            @NotNull @Pattern(regexp = CleanupGovernanceTask.NAME_RISK) String acceptedRisk) {
    }
    record Approval(@NotBlank @Size(max = 512) String note,
            @NotNull @Pattern(regexp = CleanupGovernanceTask.KEY_NAME) String mode,
            @NotNull @Pattern(regexp = CleanupGovernanceTask.NAME_RISK) String acceptedRisk) {
    }
    record RunDetail(CleanupGovernanceRun run, List<CleanupGovernanceCheckpoint> checkpoints) {
    }
    record Detail(CleanupGovernanceTask task, CleanupGovernanceRun latestRun,
            List<CleanupGovernanceCheckpoint> checkpoints, List<RunDetail> runs, GovernanceWriter.Impact impact) {
    }
    private static String operator(HttpServletRequest request) {
        String value = request.getUserPrincipal().getName();
        return value == null ? "anonymous" : value;
    }
    private static <T> ApiResponse<T> response(T data, HttpServletRequest request) {
        return ApiResponse.of(data, String.valueOf(request.getAttribute(RequestIdFilter.ATTRIBUTE)));
    }
}
