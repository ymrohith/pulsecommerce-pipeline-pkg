package com.pulsecommerce.web;

import com.pulsecommerce.analytics.StoreNotReadyException;
import jakarta.validation.ConstraintViolationException;
import org.apache.kafka.streams.errors.InvalidStateStoreException;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.context.request.WebRequest;
import org.springframework.web.servlet.mvc.method.annotation.ResponseEntityExceptionHandler;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * One place for the pipeline's error responses:
 * <ul>
 *   <li>Bad ingestion input → {@code 400} with field details.</li>
 *   <li>Analytics queried before the stream is RUNNING → {@code 503} with a
 *       {@code Retry-After} hint; the dashboard shows this as "warming up".</li>
 * </ul>
 */
@RestControllerAdvice
public class GlobalExceptionHandler extends ResponseEntityExceptionHandler {

    // --- 400: ingestion validation ----------------------------------------

    @Override
    protected ResponseEntity<Object> handleMethodArgumentNotValid(
            MethodArgumentNotValidException ex,
            HttpHeaders headers,
            HttpStatusCode status,
            WebRequest request) {

        Map<String, String> fieldErrors = ex.getBindingResult().getFieldErrors().stream()
                .collect(Collectors.toMap(
                        fe -> fe.getField(),
                        fe -> fe.getDefaultMessage() == null ? "invalid" : fe.getDefaultMessage(),
                        (a, b) -> a));

        return ResponseEntity.badRequest().body(body(HttpStatus.BAD_REQUEST, "validation failed", fieldErrors));
    }

    @Override
    protected ResponseEntity<Object> handleHttpMessageNotReadable(
            HttpMessageNotReadableException ex,
            HttpHeaders headers,
            HttpStatusCode status,
            WebRequest request) {

        return ResponseEntity.badRequest().body(body(HttpStatus.BAD_REQUEST, "malformed request body", null));
    }

    @ExceptionHandler(ConstraintViolationException.class)
    public ResponseEntity<Map<String, Object>> handleConstraintViolation(
            ConstraintViolationException ex) {

        Map<String, String> violations = ex.getConstraintViolations().stream()
                .collect(Collectors.toMap(
                        v -> v.getPropertyPath().toString(),
                        v -> v.getMessage(),
                        (a, b) -> a));

        return ResponseEntity.badRequest().body(body(HttpStatus.BAD_REQUEST, "validation failed", violations));
    }

    // --- 503: analytics warming up -----------------------------------------

    @ExceptionHandler({StoreNotReadyException.class, InvalidStateStoreException.class})
    public ResponseEntity<Map<String, Object>> handleNotReady(RuntimeException ex) {
        Map<String, Object> b = body(HttpStatus.SERVICE_UNAVAILABLE, "analytics warming up", null);
        b.put("message", ex.getMessage());
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .header("Retry-After", "2")
                .body(b);
    }

    // --- shared body builder -----------------------------------------------

    private Map<String, Object> body(HttpStatus status, String error, Map<String, String> details) {
        Map<String, Object> b = new HashMap<>();
        b.put("timestamp", Instant.now().toString());
        b.put("status", status.value());
        b.put("error", error);
        if (details != null && !details.isEmpty()) {
            b.put("details", details);
        }
        return b;
    }
}
