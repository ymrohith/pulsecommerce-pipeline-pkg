package com.pulsecommerce;

/**
 * Topic names shared by the ingestion (producer) and analytics (Kafka Streams)
 * sides. One constant, one source of truth — so the producer and the stream can
 * never drift onto different topic names.
 */
public final class Topics {

    private Topics() {
    }

    public static final String ACTIVITY_EVENTS = "activity-events";
}
