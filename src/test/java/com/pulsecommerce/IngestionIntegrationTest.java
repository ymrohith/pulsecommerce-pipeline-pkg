package com.pulsecommerce;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.pulsecommerce.model.ActivityEvent;
import com.pulsecommerce.model.EventType;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;

import java.time.Duration;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end test of the ingestion path: HTTP POST -> producer -> Kafka topic.
 *
 * <p>Uses an embedded in-memory broker (no Docker). {@code bootstrapServersProperty}
 * points the app's Kafka client at that broker. The Streams side is disabled
 * here ({@code spring.kafka.streams.auto-startup=false}) so this test stays
 * focused on ingestion and fast — the topology has its own dedicated test.
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = "spring.kafka.streams.auto-startup=false")
@EmbeddedKafka(
        partitions = 6,
        topics = {Topics.ACTIVITY_EVENTS},
        bootstrapServersProperty = "spring.kafka.bootstrap-servers")
class IngestionIntegrationTest {

    @Autowired
    private EmbeddedKafkaBroker embeddedKafka;

    @Autowired
    private TestRestTemplate rest;

    @Autowired
    private ObjectMapper objectMapper;

    @LocalServerPort
    private int port;

    private Consumer<String, String> consumer;

    @BeforeEach
    void setUp() {
        Map<String, Object> consumerProps =
                KafkaTestUtils.consumerProps("test-verifier", "true", embeddedKafka);
        consumer = new DefaultKafkaConsumerFactory<>(
                consumerProps, new StringDeserializer(), new StringDeserializer())
                .createConsumer();
        embeddedKafka.consumeFromAnEmbeddedTopic(consumer, Topics.ACTIVITY_EVENTS);
    }

    @AfterEach
    void tearDown() {
        if (consumer != null) {
            consumer.close();
        }
    }

    @Test
    void track_returns202_andPublishesEventKeyedByUserId() throws Exception {
        ActivityEvent event = new ActivityEvent(
                "user-42",
                EventType.ADD_TO_CART,
                "session-abc",
                "/products/widget",
                "prod-999",
                Map.of("source", "search"),
                null);

        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        HttpEntity<ActivityEvent> request = new HttpEntity<>(event, headers);

        ResponseEntity<String> response =
                rest.postForEntity(url("/api/v1/track"), request, String.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);

        ConsumerRecords<String, String> records =
                KafkaTestUtils.getRecords(consumer, Duration.ofSeconds(10));
        assertThat(records.count()).isEqualTo(1);

        ConsumerRecord<String, String> record = records.iterator().next();
        assertThat(record.key()).isEqualTo("user-42");

        ActivityEvent received = objectMapper.readValue(record.value(), ActivityEvent.class);
        assertThat(received.userId()).isEqualTo("user-42");
        assertThat(received.eventType()).isEqualTo(EventType.ADD_TO_CART);
        assertThat(received.productId()).isEqualTo("prod-999");
        assertThat(received.eventTime()).isNotNull(); // server-stamped
    }

    @Test
    void track_rejectsEventWithoutUserId_with400() {
        String badPayload = """
                { "eventType": "PAGE_VIEW", "page": "/home" }
                """;

        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        HttpEntity<String> request = new HttpEntity<>(badPayload, headers);

        ResponseEntity<String> response =
                rest.postForEntity(url("/api/v1/track"), request, String.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(response.getBody()).contains("validation failed");
    }

    private String url(String path) {
        return "http://localhost:" + port + path;
    }
}
