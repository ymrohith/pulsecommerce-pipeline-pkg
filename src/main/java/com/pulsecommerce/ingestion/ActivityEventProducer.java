package com.pulsecommerce.ingestion;

import com.pulsecommerce.Topics;
import com.pulsecommerce.model.ActivityEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.util.concurrent.CompletableFuture;

/**
 * Publishes {@link ActivityEvent}s to {@code activity-events}.
 *
 * <ol>
 *   <li><b>Keyed by userId</b> so Kafka places all of a user's events on the
 *       same partition — guaranteeing per-user ordering downstream.</li>
 *   <li><b>Non-blocking</b>: {@code send} returns a future immediately; the
 *       HTTP thread never waits on the broker ack, which is what keeps the
 *       endpoint fast.</li>
 * </ol>
 */
@Component
public class ActivityEventProducer {

    private static final Logger log = LoggerFactory.getLogger(ActivityEventProducer.class);

    private final KafkaTemplate<String, ActivityEvent> kafkaTemplate;

    public ActivityEventProducer(KafkaTemplate<String, ActivityEvent> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public CompletableFuture<SendResult<String, ActivityEvent>> publish(ActivityEvent event) {
        CompletableFuture<SendResult<String, ActivityEvent>> future =
                kafkaTemplate.send(Topics.ACTIVITY_EVENTS, event.userId(), event);

        future.whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("Failed to publish event for user {}: {}",
                        event.userId(), ex.getMessage());
            } else if (log.isDebugEnabled()) {
                var md = result.getRecordMetadata();
                log.debug("Published {} for user {} -> partition {} offset {}",
                        event.eventType(), event.userId(), md.partition(), md.offset());
            }
        });

        return future;
    }
}
