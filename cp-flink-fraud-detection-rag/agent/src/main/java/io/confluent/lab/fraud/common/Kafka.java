package io.confluent.lab.fraud.common;

import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;

/** Kafka source/sink for json-registry topics, configured from the environment. */
public final class Kafka {
    public static final String BOOTSTRAP =
            env("KAFKA_BOOTSTRAP", "kafka.confluent.svc.cluster.local:9071");
    public static final String SR_URL =
            env("SR_URL", "http://schemaregistry.confluent.svc.cluster.local:8081");

    private Kafka() {}

    public static String env(String name, String fallback) {
        String v = System.getenv(name);
        return v == null || v.isBlank() ? fallback : v;
    }

    /**
     * Resumes from the group's committed offsets (committed on checkpoint). A brand-new group
     * starts at LATEST: redeploying a stage must not replay the whole topic, because in stage 3
     * every replayed record is a paid LLM call.
     */
    public static KafkaSource<String> source(String topic, String groupId) {
        return KafkaSource.<String>builder()
                .setBootstrapServers(BOOTSTRAP)
                .setTopics(topic)
                .setGroupId(groupId)
                .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.LATEST))
                .setValueOnlyDeserializer(new JsonRegistry.Deserializer())
                .build();
    }

    public static KafkaSink<String> sink(String topic) {
        return KafkaSink.<String>builder()
                .setBootstrapServers(BOOTSTRAP)
                .setRecordSerializer(
                        KafkaRecordSerializationSchema.builder()
                                .setTopic(topic)
                                .setValueSerializationSchema(new JsonRegistry.Serializer(SR_URL, topic))
                                .build())
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();
    }
}
