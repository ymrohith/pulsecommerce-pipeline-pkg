package com.pulsecommerce.ingestion;

import com.pulsecommerce.Topics;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Declares the {@code activity-events} topic. Spring's KafkaAdmin creates it on
 * the broker at startup if it doesn't exist.
 *
 * <p>Six partitions is the ceiling on how many consumers in a single group can
 * process in parallel — relevant when you run multiple instances and watch the
 * analytics consumer group split the partitions between them.
 */
@Configuration
public class KafkaTopicConfig {

    @Bean
    public NewTopic activityEventsTopic() {
        return TopicBuilder.name(Topics.ACTIVITY_EVENTS)
                .partitions(6)
                .replicas(1)
                .build();
    }
}
