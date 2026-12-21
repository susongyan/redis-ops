package io.github.susongyan.redisops.platform.api.relation;

import io.github.susongyan.redisops.platform.api.*;
import io.github.susongyan.redisops.platform.application.IdempotencyService;
import io.github.susongyan.redisops.platform.application.relation.RelationFailoverService;
import io.github.susongyan.redisops.platform.domain.relation.*;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import java.time.Instant;
import java.util.List;
import java.util.Map;

/**
 * 灾备切换工单 API(灾备切换设计_精简定稿 §5)。
 * 停写(③)与切流量(⑥)在外部完成;本组接口只覆盖保险丝、账本与读。
 */
@RestController
public class RelationFailoverController {
    private final RelationFailoverService failovers;
    private final IdempotencyService idempotency;

    public RelationFailoverController(RelationFailoverService failovers, IdempotencyService idempotency) {
        this.failovers = failovers;
        this.idempotency = idempotency;
    }

    /** 发起切换工单:PLANNED 两步走(出票→外部停写追平→pause-forward);EMERGENCY 一步熔断。 */
    @PostMapping("/api/v1/cluster-relations/{id}/failovers")
    @ResponseStatus(HttpStatus.CREATED)
    ApiResponse<RelationFailover> init(@PathVariable long id, @RequestHeader("Idempotency-Key") String key,
            @Valid @RequestBody InitRequest b, HttpServletRequest r) {
        String op = op(r);
        return wrap(idempotency.execute(op, key, "FAILOVER_INIT", b,
                () -> failovers.init(id, b.mode, b.switchType, b.note, op),
                x -> x.id().toString(), rid -> failovers.get(Long.parseLong(rid))), r);
    }

    /** 事后补登记:平台缺席期间外部已完成的切换,出票即终态。 */
    @PostMapping("/api/v1/cluster-relations/{id}/failovers/register")
    @ResponseStatus(HttpStatus.CREATED)
    ApiResponse<RelationFailover> register(@PathVariable long id, @RequestHeader("Idempotency-Key") String key,
            @Valid @RequestBody RegisterRequest b, HttpServletRequest r) {
        String op = op(r);
        return wrap(idempotency.execute(op, key, "FAILOVER_REGISTER", b,
                () -> failovers.register(id, b.switchType, b.switchedAt, b.note, op),
                x -> x.id().toString(), rid -> failovers.get(Long.parseLong(rid))), r);
    }

    /** 拉保险丝:停写追平完成后停正向任务(cancel=false 存量型 PAUSE / true 缓存型 CANCEL)。 */
    @PostMapping("/api/v1/failovers/{id}/pause-forward")
    ApiResponse<RelationFailover> pauseForward(@PathVariable long id, @RequestHeader("If-Match") long version,
            @RequestHeader("Idempotency-Key") String key, @Valid @RequestBody(required = false) PauseForwardRequest b,
            HttpServletRequest r) {
        String op = op(r);
        boolean cancel = b != null && Boolean.TRUE.equals(b.cancel);
        return wrap(idempotency.execute(op, key, "FAILOVER_PAUSE_FORWARD", Map.of("id", id, "cancel", cancel),
                () -> failovers.pauseForward(id, version, cancel, op),
                x -> x.id().toString(), rid -> failovers.get(Long.parseLong(rid))), r);
    }

    /** 切流量完成后落账:翻转 active_side,关系回 ACTIVE,工单 DONE。 */
    @PostMapping("/api/v1/failovers/{id}/confirm")
    ApiResponse<RelationFailover> confirm(@PathVariable long id, @RequestHeader("If-Match") long version,
            @RequestHeader("Idempotency-Key") String key, HttpServletRequest r) {
        String op = op(r);
        return wrap(idempotency.execute(op, key, "FAILOVER_CONFIRM", Map.of("id", id, "version", version),
                () -> failovers.confirm(id, version, op),
                x -> x.id().toString(), rid -> failovers.get(Long.parseLong(rid))), r);
    }

    /** 中止(仅计划切换):恢复拉停的任务,关系回 ACTIVE。 */
    @PostMapping("/api/v1/failovers/{id}/abort")
    ApiResponse<RelationFailover> abort(@PathVariable long id, @RequestHeader("If-Match") long version,
            @RequestHeader("Idempotency-Key") String key, @Valid @RequestBody(required = false) AbortRequest b,
            HttpServletRequest r) {
        String op = op(r);
        String note = b == null ? null : b.note();
        return wrap(idempotency.execute(op, key, "FAILOVER_ABORT", Map.of("id", id, "version", version),
                () -> failovers.abort(id, version, note, op),
                x -> x.id().toString(), rid -> failovers.get(Long.parseLong(rid))), r);
    }

    @GetMapping("/api/v1/failovers/{id}")
    ApiResponse<RelationFailover> get(@PathVariable long id, HttpServletRequest r) {
        return wrap(failovers.get(id), r);
    }

    public record InitRequest(@NotNull FailoverMode mode, FailoverSwitchType switchType, String note) {
    }
    public record PauseForwardRequest(Boolean cancel) {
    }
    public record AbortRequest(String note) {
    }
    public record RegisterRequest(@NotNull FailoverSwitchType switchType, @NotNull Instant switchedAt,
            @NotBlank String note) {
    }

    private static String op(HttpServletRequest r) {
        String x = r.getUserPrincipal().getName();
        return x == null ? "anonymous" : x;
    }
    private static <T> ApiResponse<T> wrap(T x, HttpServletRequest r) {
        return ApiResponse.of(x, String.valueOf(r.getAttribute(RequestIdFilter.ATTRIBUTE)));
    }
}
