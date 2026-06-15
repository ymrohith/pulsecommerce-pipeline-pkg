package com.pulsecommerce.analytics;

import com.pulsecommerce.analytics.dto.ProductCount;
import com.pulsecommerce.analytics.dto.WindowCount;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StoreQueryParameters;
import org.apache.kafka.streams.kstream.Windowed;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.QueryableStoreType;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.state.ReadOnlyWindowStore;
import org.apache.kafka.streams.state.WindowStoreIterator;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Reads the live aggregates straight out of the Kafka Streams state stores via
 * Interactive Queries — no external database. Guards for the streams not being
 * RUNNING and surfaces {@link StoreNotReadyException} so the API can answer 503
 * during startup/rebalance instead of throwing.
 */
@Service
public class AnalyticsQueryService {

    private final StreamsBuilderFactoryBean factoryBean;

    public AnalyticsQueryService(StreamsBuilderFactoryBean factoryBean) {
        this.factoryBean = factoryBean;
    }

    /** Per-window page-view counts for one user over the last {@code minutes}. */
    public List<WindowCount> userPageViews(String userId, int minutes) {
        ReadOnlyWindowStore<String, Long> store =
                windowStore(AnalyticsTopology.PAGEVIEWS_PER_USER_STORE);

        Instant to = Instant.now();
        Instant from = to.minus(Duration.ofMinutes(minutes));

        List<WindowCount> result = new ArrayList<>();
        try (WindowStoreIterator<Long> it = store.fetch(userId, from, to)) {
            while (it.hasNext()) {
                KeyValue<Long, Long> entry = it.next();
                result.add(new WindowCount(Instant.ofEpochMilli(entry.key), entry.value));
            }
        }
        return result;
    }

    /** Per-window totals across the whole site over the last {@code minutes}. */
    public List<WindowCount> traffic(int minutes) {
        ReadOnlyWindowStore<String, Long> store =
                windowStore(AnalyticsTopology.TRAFFIC_STORE);

        Instant to = Instant.now();
        Instant from = to.minus(Duration.ofMinutes(minutes));

        List<WindowCount> result = new ArrayList<>();
        try (WindowStoreIterator<Long> it = store.fetch(AnalyticsTopology.TRAFFIC_KEY, from, to)) {
            while (it.hasNext()) {
                KeyValue<Long, Long> entry = it.next();
                result.add(new WindowCount(Instant.ofEpochMilli(entry.key), entry.value));
            }
        }
        result.sort(Comparator.comparing(WindowCount::windowStart));
        return result;
    }

    /**
     * Top-N products by total interactions over the last {@code minutes}: counts
     * from every window in range are summed per product, then ranked.
     */
    public List<ProductCount> trendingProducts(int minutes, int topN) {
        ReadOnlyWindowStore<String, Long> store =
                windowStore(AnalyticsTopology.TRENDING_PRODUCTS_STORE);

        Instant to = Instant.now();
        Instant from = to.minus(Duration.ofMinutes(minutes));

        Map<String, Long> totals = new HashMap<>();
        try (KeyValueIterator<Windowed<String>, Long> it = store.fetchAll(from, to)) {
            while (it.hasNext()) {
                KeyValue<Windowed<String>, Long> entry = it.next();
                totals.merge(entry.key.key(), entry.value, Long::sum);
            }
        }

        return totals.entrySet().stream()
                .sorted(Map.Entry.<String, Long>comparingByValue().reversed())
                .limit(topN)
                .map(e -> new ProductCount(e.getKey(), e.getValue()))
                .toList();
    }

    // --- internals ---------------------------------------------------------

    private ReadOnlyWindowStore<String, Long> windowStore(String name) {
        return store(name, QueryableStoreTypes.windowStore());
    }

    private <T> T store(String name, QueryableStoreType<T> type) {
        KafkaStreams streams = factoryBean.getKafkaStreams();
        if (streams == null || streams.state() != KafkaStreams.State.RUNNING) {
            throw new StoreNotReadyException(
                    "Analytics stream is not ready yet (state: "
                            + (streams == null ? "NOT_STARTED" : streams.state()) + ")");
        }
        return streams.store(StoreQueryParameters.fromNameAndType(name, type));
    }
}
