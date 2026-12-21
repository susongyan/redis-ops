package io.github.susongyan.redisops.platform.api;

import io.github.susongyan.redisops.platform.common.BusinessException;
import jakarta.servlet.http.HttpServletRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.http.*;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.*;
import java.util.List;

@RestControllerAdvice
public class GlobalExceptionHandler {
    private static final Logger log = LoggerFactory.getLogger(GlobalExceptionHandler.class);
    @ExceptionHandler(org.springframework.dao.DataAccessException.class)
    ResponseEntity<ErrorBody> database(org.springframework.dao.DataAccessException e, HttpServletRequest request) {
        // Do not expose SQL, bound parameters, or credentials in the response or logs.
        log.error("database error requestId={} {} {} exception={}", requestId(request), request.getMethod(),
                request.getRequestURI(), e.getClass().getName() + ": " + rootCauseClassName(e));
        return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                .body(new ErrorBody("DATABASE_ERROR", "数据库操作失败，请联系管理员", requestId(request), List.of()));
    }
    @ExceptionHandler(org.springframework.http.converter.HttpMessageNotReadableException.class)
    ResponseEntity<ErrorBody> unreadable(HttpServletRequest request) {
        log.debug("request rejected code=INVALID_REQUEST {} {}", request.getMethod(), request.getRequestURI());
        return ResponseEntity.badRequest()
                .body(new ErrorBody("INVALID_REQUEST", "Invalid request body", requestId(request), List.of()));
    }
    record ErrorBody(String code, String message, String requestId, List<String> details) {
    }
    @ExceptionHandler(BusinessException.class)
    ResponseEntity<ErrorBody> business(BusinessException e, HttpServletRequest request) {
        HttpStatus status = switch (e.code()) {
            case "RESOURCE_NOT_FOUND" -> HttpStatus.NOT_FOUND;
            case "CONCURRENT_MODIFICATION", "RESOURCE_IN_USE", "IDEMPOTENCY_CONFLICT", "REQUEST_IN_PROGRESS" ->
                HttpStatus.CONFLICT;
            default -> HttpStatus.BAD_REQUEST;
        };
        log.warn("business error code={} message={} requestId={} {} {}", e.code(), e.getMessage(),
                requestId(request), request.getMethod(), request.getRequestURI());
        return ResponseEntity.status(status)
                .body(new ErrorBody(e.code(), e.getMessage(), requestId(request), List.of()));
    }
    @ExceptionHandler(DuplicateKeyException.class)
    ResponseEntity<ErrorBody> duplicate(DuplicateKeyException e, HttpServletRequest request) {
        log.debug("request rejected code=DUPLICATE_RESOURCE {} {}", request.getMethod(), request.getRequestURI());
        return ResponseEntity.status(HttpStatus.CONFLICT)
                .body(new ErrorBody("DUPLICATE_RESOURCE", "resource already exists", requestId(request), List.of()));
    }
    @ExceptionHandler(MethodArgumentNotValidException.class)
    ResponseEntity<ErrorBody> validation(MethodArgumentNotValidException e, HttpServletRequest request) {
        log.debug("request rejected code=VALIDATION_FAILED {} {}", request.getMethod(), request.getRequestURI());
        List<String> details = e.getBindingResult().getFieldErrors().stream()
                .map(x -> x.getField() + ": " + x.getDefaultMessage()).toList();
        return ResponseEntity.badRequest()
                .body(new ErrorBody("VALIDATION_FAILED", "request validation failed", requestId(request), details));
    }
    @ExceptionHandler(IllegalArgumentException.class)
    ResponseEntity<ErrorBody> illegalArgument(IllegalArgumentException e, HttpServletRequest request) {
        String code = e.getMessage() == null || e.getMessage().isBlank() ? "INVALID_REQUEST" : e.getMessage();
        log.debug("request rejected code={} {} {}", code, request.getMethod(), request.getRequestURI());
        return ResponseEntity.badRequest().body(new ErrorBody(code, code, requestId(request), List.of()));
    }
    private static String requestId(HttpServletRequest request) {
        return String.valueOf(request.getAttribute(RequestIdFilter.ATTRIBUTE));
    }
    private static String rootCauseClassName(Throwable e) {
        Throwable cause = e;
        while (cause.getCause() != null && cause.getCause() != cause)
            cause = cause.getCause();
        return cause.getClass().getName();
    }
}
