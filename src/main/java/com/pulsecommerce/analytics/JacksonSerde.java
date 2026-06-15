package com.pulsecommerce.analytics;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.Serializer;

/**
 * Builds a Kafka {@link Serde} for any type from a plain Jackson
 * {@link ObjectMapper}.
 *
 * <p>The producer side ships JSON with no type headers
 * ({@code spring.json.add.type.headers: false}); this serde reads the bytes
 * straight into the target type and ignores headers entirely, so producer and
 * stream agree only on the JSON shape.
 */
public final class JacksonSerde {

    private JacksonSerde() {
    }

    public static <T> Serde<T> forType(Class<T> type, ObjectMapper mapper) {
        Serializer<T> serializer = (topic, data) -> {
            if (data == null) {
                return null;
            }
            try {
                return mapper.writeValueAsBytes(data);
            } catch (Exception e) {
                throw new SerializationException("Failed to serialize " + type.getSimpleName(), e);
            }
        };

        Deserializer<T> deserializer = (topic, bytes) -> {
            if (bytes == null || bytes.length == 0) {
                return null;
            }
            try {
                return mapper.readValue(bytes, type);
            } catch (Exception e) {
                throw new SerializationException("Failed to deserialize " + type.getSimpleName(), e);
            }
        };

        return Serdes.serdeFrom(serializer, deserializer);
    }
}
