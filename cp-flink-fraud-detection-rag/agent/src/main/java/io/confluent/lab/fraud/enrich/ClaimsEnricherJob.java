package io.confluent.lab.fraud.enrich;

import io.confluent.lab.fraud.common.Kafka;
import java.util.concurrent.TimeUnit;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.AsyncDataStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * STAGE 2 -- RETRIEVE (RAG).
 *
 * <p>claims-flagged -> Async I/O: embed (agentgateway) + $vectorSearch (MongoDB
 * fema.policy_sections) -> claims-enriched (each claim plus the FEMA policy sections that apply).
 *
 * <p>Why a DataStream job and not the MongoDB SQL connector: CMF's artifact store only accepts
 * s3/gs/abfs URIs, so a SQL connector jar would drag in MinIO plus compile workers. Here the
 * Mongo driver simply ships inside the application image.
 */
public class ClaimsEnricherJob {
    public static void main(String[] args) throws Exception {
        String mongoUri =
                Kafka.env(
                        "MONGO_URI",
                        "mongodb://lab:labpass@mongodb.mongodb.svc.cluster.local:27017/?directConnection=true");
        String gateway = Kafka.env("GATEWAY_URL", "http://agentgateway.agentgateway-system.svc.cluster.local:3000");
        String identity = Kafka.env("AGENT_ID", "claims-enricher");
        int topK = Integer.parseInt(Kafka.env("TOP_K", "4"));

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        DataStream<String> flagged =
                env.fromSource(
                        Kafka.source("claims-flagged", "claims-enricher"),
                        WatermarkStrategy.noWatermarks(),
                        "claims-flagged");

        DataStream<String> enriched =
                AsyncDataStream.unorderedWait(
                                flagged, new PolicyLookup(mongoUri, gateway, identity, topK), 30, TimeUnit.SECONDS, 16)
                        .name("policy-rag");

        enriched.sinkTo(Kafka.sink("claims-enriched")).name("claims-enriched");
        env.execute("stage-2-policy-rag");
    }
}
