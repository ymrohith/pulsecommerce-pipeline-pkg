package com.pulsecommerce.analytics.dto;

import java.time.Instant;

/** One 5-minute window's count: its start instant and the number of events. */
public record WindowCount(Instant windowStart, long count) {
}
