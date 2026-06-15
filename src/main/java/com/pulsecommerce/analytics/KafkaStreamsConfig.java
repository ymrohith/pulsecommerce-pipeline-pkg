package com.pulsecommerce.analytics;

import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.pulsecommerce.model.ActivityEvent;
import org.apache.kafka.common.serialization.Serde;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;

/**
 * Enables Spring's Kafka Streams support and supplies the value Serde used
 * across the topology.
 *
 * <p>{@link EnableKafkaStreams} tells Spring Boot to build a
 * {@code StreamsBuilderFactoryBean} from {@code spring.kafka.streams.*} and to
 * start the streams once the context is ready. The {@code StreamsBuilder} it
 * creates is injected into {@link AnalyticsTopology#buildPipeline}.
 */
@Configuration
@EnableKafkaStreams
public class KafkaStreamsConfig {

    /**
     * A dedicated ObjectMapper for the Serde, reading/writing ISO-8601
     * timestamps to match the producer's {@code eventTime}. Built inline rather
     * than as a bean to avoid clashing with Spring Boot's primary web mapper.
     */
    @Bean
    public Serde<ActivityEvent> activityEventSerde() {
        JsonMapper mapper = JsonMapper.builder()
                .addModule(new JavaTimeModule())
                .configure(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS, false)
                .build();
        return JacksonSerde.forType(ActivityEvent.class, mapper);
    }
}
