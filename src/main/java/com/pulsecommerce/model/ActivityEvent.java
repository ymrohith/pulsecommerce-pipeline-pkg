package com.pulsecommerce.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

import java.time.Instant;
import java.util.Map;

/**
 * The single event contract for the pipeline — used both when producing to and
 * consuming from {@code activity-events}.
 *
 * <p>It carries concerns for both directions:
 * <ul>
 *   <li><b>Producing:</b> {@link NotBlank}/{@link NotNull} validate inbound API
 *       requests; {@link JsonInclude}(NON_NULL) keeps the wire payload tidy;
 *       {@link #withServerTimestamp()} stamps the server clock.</li>
 *   <li><b>Consuming:</b> {@link JsonIgnoreProperties}(ignoreUnknown = true)
 *       lets the stream keep working if the payload ever gains a new field.</li>
 * </ul>
 *
 * <p>{@code userId} is the most important field: it becomes the Kafka message
 * key, so all of a user's events land on one partition and stay ordered.
 *
 * @param userId    who acted (used as the Kafka partition key)
 * @param eventType what kind of action it was
 * @param sessionId groups events within one browsing session
 * @param page      the page/route the event occurred on
 * @param productId the product involved, when applicable (nullable)
 * @param metadata  free-form extra attributes (search terms, referrer, etc.)
 * @param eventTime when the event happened; stamped server-side if absent and
 *                  used for event-time windowing in analytics
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonIgnoreProperties(ignoreUnknown = true)
public record ActivityEvent(
        @NotBlank(message = "userId is required") String userId,
        @NotNull(message = "eventType is required") EventType eventType,
        String sessionId,
        String page,
        String productId,
        Map<String, String> metadata,
        Instant eventTime
) {
    /**
     * Returns a copy with {@code eventTime} set to now if it was not supplied,
     * so downstream time-windowed aggregation uses a consistent server clock.
     */
    public ActivityEvent withServerTimestamp() {
        if (eventTime != null) {
            return this;
        }
        return new ActivityEvent(
                userId, eventType, sessionId, page, productId, metadata, Instant.now());
    }
}
