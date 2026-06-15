package com.pulsecommerce.analytics;

/**
 * Thrown when the Kafka Streams app isn't in a state where its stores can be
 * queried yet (starting, rebalancing, or not RUNNING). The web layer maps this
 * to HTTP 503 so callers retry shortly.
 */
public class StoreNotReadyException extends RuntimeException {
    public StoreNotReadyException(String message) {
        super(message);
    }
}
