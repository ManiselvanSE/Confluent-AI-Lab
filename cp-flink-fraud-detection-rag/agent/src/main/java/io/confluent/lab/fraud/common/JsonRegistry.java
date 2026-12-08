package io.confluent.lab.fraud.common;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;

/**
 * Confluent json-registry wire format: magic byte 0x00, 4-byte big-endian schema id, UTF-8 JSON.
 *
 * <p>This is what Flink SQL's {@code 'value.format' = 'json-registry'} reads and writes, so the
 * Java stages exchange records with the SQL stage and stay queryable from SQL. Values are passed
 * around as JSON strings; parsing happens inside each stage.
 */
public final class JsonRegistry {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private JsonRegistry() {}

    /** Latest schema id for a subject (registered by flink/01-tables.sql). */
    public static int latestSchemaId(String srUrl, String subject) {
        try {
            HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
            HttpResponse<String> r =
                    http.send(
                            HttpRequest.newBuilder(
                                            URI.create(srUrl + "/subjects/" + subject + "/versions/latest"))
                                    .timeout(Duration.ofSeconds(10))
                                    .build(),
                            HttpResponse.BodyHandlers.ofString());
            if (r.statusCode() != 200) {
                throw new IllegalStateException(
                        "Schema Registry " + subject + ": HTTP " + r.statusCode() + " " + r.body());
            }
            return MAPPER.readTree(r.body()).get("id").asInt();
        } catch (Exception e) {
            throw new IllegalStateException("cannot resolve schema id for " + subject, e);
        }
    }

    /** Reads json-registry values as JSON strings. */
    public static final class Deserializer implements DeserializationSchema<String> {
        @Override
        public String deserialize(byte[] message) {
            if (message == null) return null;
            byte[] json =
                    message.length > 5 && message[0] == 0
                            ? Arrays.copyOfRange(message, 5, message.length)
                            : message;
            return new String(json, StandardCharsets.UTF_8);
        }

        @Override
        public boolean isEndOfStream(String next) {
            return false;
        }

        @Override
        public TypeInformation<String> getProducedType() {
            return Types.STRING;
        }
    }

    /** Writes JSON strings as json-registry values for {@code <topic>-value}. */
    public static final class Serializer implements SerializationSchema<String> {
        private final String srUrl;
        private final String subject;
        private transient byte[] header;

        public Serializer(String srUrl, String topic) {
            this.srUrl = srUrl;
            this.subject = topic + "-value";
        }

        @Override
        public void open(InitializationContext context) {
            header = ByteBuffer.allocate(5).put((byte) 0).putInt(latestSchemaId(srUrl, subject)).array();
        }

        @Override
        public byte[] serialize(String json) {
            byte[] body = json.getBytes(StandardCharsets.UTF_8);
            return ByteBuffer.allocate(5 + body.length).put(header).put(body).array();
        }
    }
}
