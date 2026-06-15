package com.pulsecommerce.analytics;

import com.pulsecommerce.Topics;
import com.pulsecommerce.model.ActivityEvent;
import com.pulsecommerce.model.EventType;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.state.WindowStore;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.time.Duration;

/**
 * Defines what the analytics side computes from {@code activity-events}.
 *
 * <p><b>The consumer-group lesson.</b> This topology runs under the Kafka
 * Streams {@code application.id} {@code analytics-group} (set in
 * application.yml). That id <em>is</em> a consumer group. Even though it runs in
 * the same JVM as the producer, it reads the topic independently: it gets its
 * own full copy of every event and its own committed offsets. Run two instances
 * of the app and Kafka splits the 6 partitions between their analytics
 * consumers — the group scales horizontally.
 *
 * <p>Three rollups, each a tumbling 5-minute window on event time.
 */
@Component
public class AnalyticsTopology {

    public static final String PAGEVIEWS_PER_USER_STORE = "pageviews-per-user-5min";
    public static final String TRENDING_PRODUCTS_STORE = "trending-products-5min";
    public static final String TRAFFIC_STORE = "traffic-per-5min";

    /** The single bucket key under which total traffic is counted. */
    public static final String TRAFFIC_KEY = "ALL";

    public static final Duration WINDOW_SIZE = Duration.ofMinutes(5);

    private final Serde<ActivityEvent> eventSerde;

    public AnalyticsTopology(Serde<ActivityEvent> eventSerde) {
        this.eventSerde = eventSerde;
    }

    /**
     * Spring injects the shared {@link StreamsBuilder} and we register the
     * topology on it; the factory bean starts the streams once the context is
     * ready.
     */
    @Autowired
    public void buildPipeline(StreamsBuilder builder) {
        build(builder, eventSerde);
    }

    /**
     * Pure topology definition, separated from Spring so the unit test can build
     * the same topology and run it through a {@code TopologyTestDriver}.
     */
    public static void build(StreamsBuilder builder, Serde<ActivityEvent> eventSerde) {
        final Serde<String> stringSerde = Serdes.String();
        final Serde<Long> longSerde = Serdes.Long();

        KStream<String, ActivityEvent> events = builder.stream(
                Topics.ACTIVITY_EVENTS,
                Consumed.with(stringSerde, eventSerde)
                        .withTimestampExtractor(new ActivityEventTimestampExtractor()));

        // 1) Page views per user, per 5-minute window.
        events
                .filter((userId, e) -> e != null && e.eventType() == EventType.PAGE_VIEW)
                .groupByKey(Grouped.with(stringSerde, eventSerde))
                .windowedBy(TimeWindows.ofSizeWithNoGrace(WINDOW_SIZE))
                .count(Materialized.<String, Long, WindowStore<Bytes, byte[]>>as(PAGEVIEWS_PER_USER_STORE)
                        .withKeySerde(stringSerde)
                        .withValueSerde(longSerde));

        // 2) Trending products: re-key product-bearing events to productId, count per window.
        events
                .filter((userId, e) -> e != null && e.productId() != null)
                .map((userId, e) -> KeyValue.pair(e.productId(), e))
                .groupByKey(Grouped.with(stringSerde, eventSerde))
                .windowedBy(TimeWindows.ofSizeWithNoGrace(WINDOW_SIZE))
                .count(Materialized.<String, Long, WindowStore<Bytes, byte[]>>as(TRENDING_PRODUCTS_STORE)
                        .withKeySerde(stringSerde)
                        .withValueSerde(longSerde));

        // 3) Total traffic: collapse every event onto one key, count per window.
        //    A single key is a known hotspot (all records to one task); fine at
        //    demo scale, shard the key in production.
        events
                .groupBy((userId, e) -> TRAFFIC_KEY, Grouped.with(stringSerde, eventSerde))
                .windowedBy(TimeWindows.ofSizeWithNoGrace(WINDOW_SIZE))
                .count(Materialized.<String, Long, WindowStore<Bytes, byte[]>>as(TRAFFIC_STORE)
                        .withKeySerde(stringSerde)
                        .withValueSerde(longSerde));
    }
}
