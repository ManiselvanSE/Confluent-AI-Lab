package io.confluent.lab.fraud.verdict;

import io.confluent.lab.fraud.common.Kafka;
import org.apache.flink.agents.api.AgentsExecutionEnvironment;
import org.apache.flink.agents.api.agents.AgentExecutionOptions;
import org.apache.flink.agents.api.resource.ResourceDescriptor;
import org.apache.flink.agents.api.resource.ResourceType;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * STAGE 3 -- DECIDE.
 *
 * <p>claims-enriched -> Apache Flink Agents (FraudVerdictAgent) -> claims-reviewed | claims-dlq.
 *
 * <p>The agent reaches its LLM only through agentgateway. Revoking the agent's access is a
 * gateway policy change: this job keeps running, claims-reviewed goes quiet, and the claims it
 * could not decide land in claims-dlq with reason POLICY_DENIED.
 */
public class FraudVerdictJob {
    public static void main(String[] args) throws Exception {
        String gateway = Kafka.env("GATEWAY_URL", "http://agentgateway.agentgateway-system.svc.cluster.local:3000");
        String agentId = Kafka.env("AGENT_ID", "fraud-verdict-agent");

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        AgentsExecutionEnvironment agents = AgentsExecutionEnvironment.getExecutionEnvironment(env);
        // Small, steady LLM concurrency: anomalies are rare and calls cost money.
        agents.getConfig().set(AgentExecutionOptions.NUM_ASYNC_THREADS, 2);

        agents.addResource(
                FraudVerdictAgent.CONNECTION,
                ResourceType.CHAT_MODEL_CONNECTION,
                ResourceDescriptor.Builder.newBuilder(GatewayChatModelConnection.class.getName())
                        .addInitialArgument("endpoint", gateway)
                        .addInitialArgument("agent_id", agentId)
                        // generous: a local model on CPU (OLLAMA_MODE=cluster) can take ~40 s
                        .addInitialArgument("timeout", 120)
                        .build());

        DataStream<String> enriched =
                env.fromSource(
                        Kafka.source("claims-enriched", "fraud-verdict-agent"),
                        WatermarkStrategy.noWatermarks(),
                        "claims-enriched");

        DataStream<String> results =
                agents.fromDataStream(enriched, Verdicts::claimId)
                        .apply(new FraudVerdictAgent())
                        .toDataStream()
                        .map(Object::toString)
                        .returns(Types.STRING)
                        .name("agent-output");

        // Verdicts to claims-reviewed; claims the agent could not decide (LLM access revoked,
        // LLM error, unparseable answer) to claims-dlq -- so on revoke, claims-reviewed goes quiet.
        results.filter(r -> "reviewed".equals(Verdicts.route(r))).name("verdicts")
                .map(Verdicts::stripRoute).returns(Types.STRING)
                .sinkTo(Kafka.sink("claims-reviewed")).name("claims-reviewed");
        results.filter(r -> "dlq".equals(Verdicts.route(r))).name("undecided")
                .map(Verdicts::stripRoute).returns(Types.STRING)
                .sinkTo(Kafka.sink("claims-dlq")).name("claims-dlq");
        agents.execute("stage-3-fraud-verdict-agent");
    }
}
