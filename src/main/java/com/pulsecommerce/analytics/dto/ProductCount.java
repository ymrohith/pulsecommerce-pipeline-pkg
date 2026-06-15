package com.pulsecommerce.analytics.dto;

/** A product and its total interaction count over the queried lookback window. */
public record ProductCount(String productId, long count) {
}
