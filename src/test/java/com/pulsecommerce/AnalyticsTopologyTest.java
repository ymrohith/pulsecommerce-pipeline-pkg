package com.pulsecommerce;

import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.pulsecommerce.analytics.AnalyticsTopology;
import com.pulsecommerce.analytics.JacksonSerde;
import com.pulsecommerce.model.ActivityEvent;
import com.pulsecommerce.model.EventType;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.state.ReadOnlyWindowStore;
import org.apache.kafka.streams.state.WindowStoreIterator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies the windowed aggregation logic with {@link TopologyTestDriver} — the
 * real topology runs in-memory, no broker, fast and deterministic.
 */
class AnalyticsTopologyTest {

    private TopologyTestDriver driver;
    private TestInputTopic<String, ActivityEvent> input;

    // Fixed base instant aligned to a 5-minute window boundary.
    private static final Instant BASE = Instant.parse("2026-06-15T10:00:00Z");

    @BeforeEach
    void setUp() {
        JsonMapper mapper = JsonMapper.builder()
                .addModule(new JavaTimeModule())
                .configure(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS, false)
                .build();
        Serde<ActivityEvent> eventSerde = JacksonSerde.forType(ActivityEvent.class, mapper);

        StreamsBuilder builder = new StreamsBuilder();
        AnalyticsTopology.build(builder, eventSerde);

        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "analytics-test");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");

        driver = new TopologyTestDriver(builder.build(), props);
        input = driver.createInputTopic(
                Topics.ACTIVITY_EVENTS,
                new StringSerializer(),
                eventSerde.serializer());
    }

    @AfterEach
    void tearDown() {
        if (driver != null) {
            driver.close();
        }
    }

    @Test
    void countsPageViewsPerUserWithinAndAcrossWindows() {
        send("user-1", EventType.PAGE_VIEW, null, BASE);
        send("user-1", EventType.PAGE_VIEW, null, BASE.plusSeconds(60));
        send("user-1", EventType.PAGE_VIEW, null, BASE.plusSeconds(360)); // next window
        send("user-2", EventType.PAGE_VIEW, null, BASE.plusSeconds(30));

        ReadOnlyWindowStore<String, Long> store =
                driver.getWindowStore(AnalyticsTopology.PAGEVIEWS_PER_USER_STORE);

        assertThat(fetchSingle(store, "user-1", BASE)).isEqualTo(2L);
        assertThat(fetchSingle(store, "user-1", BASE.plusSeconds(360))).isEqualTo(1L);
        assertThat(fetchSingle(store, "user-2", BASE.plusSeconds(30))).isEqualTo(1L);
    }

    @Test
    void onlyPageViewsCountTowardPageViewStore() {
        send("user-9", EventType.CLICK, null, BASE);
        send("user-9", EventType.PURCHASE, "prod-1", BASE.plusSeconds(10));
        send("user-9", EventType.PAGE_VIEW, null, BASE.plusSeconds(20));

        ReadOnlyWindowStore<String, Long> store =
                driver.getWindowStore(AnalyticsTopology.PAGEVIEWS_PER_USER_STORE);

        assertThat(fetchSingle(store, "user-9", BASE)).isEqualTo(1L);
    }

    @Test
    void trendingProductsCountInteractionsByProduct() {
        send("user-1", EventType.ADD_TO_CART, "prod-A", BASE);
        send("user-2", EventType.PAGE_VIEW, "prod-A", BASE.plusSeconds(30));
        send("user-3", EventType.PURCHASE, "prod-A", BASE.plusSeconds(60));
        send("user-1", EventType.ADD_TO_CART, "prod-B", BASE.plusSeconds(90));
        send("user-4", EventType.SEARCH, null, BASE.plusSeconds(120)); // no product, ignored

        ReadOnlyWindowStore<String, Long> store =
                driver.getWindowStore(AnalyticsTopology.TRENDING_PRODUCTS_STORE);

        assertThat(fetchSingle(store, "prod-A", BASE)).isEqualTo(3L);
        assertThat(fetchSingle(store, "prod-B", BASE)).isEqualTo(1L);
    }

    @Test
    void totalTrafficCountsEveryEvent() {
        send("user-1", EventType.PAGE_VIEW, null, BASE);
        send("user-2", EventType.CLICK, null, BASE.plusSeconds(15));
        send("user-3", EventType.SEARCH, null, BASE.plusSeconds(30));
        send("user-1", EventType.ADD_TO_CART, "prod-A", BASE.plusSeconds(45));

        ReadOnlyWindowStore<String, Long> store =
                driver.getWindowStore(AnalyticsTopology.TRAFFIC_STORE);

        assertThat(fetchSingle(store, AnalyticsTopology.TRAFFIC_KEY, BASE)).isEqualTo(4L);
    }

    // --- helpers -----------------------------------------------------------

    private void send(String userId, EventType type, String productId, Instant when) {
        ActivityEvent event = new ActivityEvent(
                userId, type, "session", "/page", productId, Map.of(), when);
        input.pipeInput(userId, event, when);
    }

    private long fetchSingle(ReadOnlyWindowStore<String, Long> store, String key, Instant within) {
        Instant from = within.minus(Duration.ofMinutes(5));
        Instant to = within.plus(Duration.ofMinutes(5));
        long total = 0L;
        boolean found = false;
        try (WindowStoreIterator<Long> it = store.fetch(key, from, to)) {
            long alignedStart = (within.toEpochMilli() / 300_000L) * 300_000L;
            while (it.hasNext()) {
                var entry = it.next();
                if (entry.key == alignedStart) {
                    total += entry.value;
                    found = true;
                }
            }
        }
        return found ? total : 0L;
    }
}
