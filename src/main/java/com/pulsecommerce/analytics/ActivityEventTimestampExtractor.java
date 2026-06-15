package com.pulsecommerce.analytics;

import com.pulsecommerce.model.ActivityEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.streams.processor.TimestampExtractor;

/**
 * Windows on the event's own {@code eventTime} (event-time processing) instead
 * of broker append time. Kafka Streams runs this after deserialization, so
 * {@code record.value()} is already an {@link ActivityEvent}. Falls back to the
 * broker timestamp, then partition time, if the payload has no timestamp.
 */
public class ActivityEventTimestampExtractor implements TimestampExtractor {

    @Override
    public long extract(ConsumerRecord<Object, Object> record, long partitionTime) {
        if (record.value() instanceof ActivityEvent event && event.eventTime() != null) {
            return event.eventTime().toEpochMilli();
        }
        long brokerTimestamp = record.timestamp();
        return brokerTimestamp >= 0 ? brokerTimestamp : partitionTime;
    }
}
