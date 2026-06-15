package com.pulsecommerce.ingestion;

import com.pulsecommerce.model.ActivityEvent;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotEmpty;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;

/**
 * The firehose entry point. Accepts an event, hands it to Kafka, returns
 * {@code 202 Accepted} — the request was accepted for asynchronous processing
 * and the analytics work happens downstream. The caller never waits for it.
 */
@RestController
@RequestMapping("/api/v1")
@Validated
public class TrackingController {

    private final ActivityEventProducer producer;

    public TrackingController(ActivityEventProducer producer) {
        this.producer = producer;
    }

    /** Ingests a single activity event. */
    @PostMapping("/track")
    public ResponseEntity<Map<String, String>> track(@Valid @RequestBody ActivityEvent event) {
        producer.publish(event.withServerTimestamp());
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(Map.of("status", "accepted"));
    }

    /**
     * Ingests a batch in one call — for clients that buffer events on the device
     * and flush periodically (a common high-volume analytics SDK pattern).
     */
    @PostMapping("/track/batch")
    public ResponseEntity<Map<String, Object>> trackBatch(
            @RequestBody @NotEmpty(message = "batch must not be empty")
            List<@Valid ActivityEvent> events) {

        events.forEach(e -> producer.publish(e.withServerTimestamp()));
        return ResponseEntity.status(HttpStatus.ACCEPTED)
                .body(Map.of("status", "accepted", "count", events.size()));
    }
}
