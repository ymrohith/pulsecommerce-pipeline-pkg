package com.pulsecommerce;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * The whole Activity/Event tracking pipeline in one application:
 * <ul>
 *   <li><b>Ingestion</b> — a REST endpoint publishes activity events to Kafka.</li>
 *   <li><b>Analytics</b> — a Kafka Streams topology reads those events back and
 *       maintains live windowed aggregates, served via a dashboard.</li>
 * </ul>
 *
 * <p>Both halves live in one process for convenience, but they communicate
 * <em>only</em> through the {@code activity-events} Kafka topic — never via
 * in-memory method calls. The topic is still the architectural boundary, which
 * is why this could be split back into two services with no logic changes.
 */
@SpringBootApplication
public class PulseCommerceApplication {

    public static void main(String[] args) {
        SpringApplication.run(PulseCommerceApplication.class, args);
    }
}
