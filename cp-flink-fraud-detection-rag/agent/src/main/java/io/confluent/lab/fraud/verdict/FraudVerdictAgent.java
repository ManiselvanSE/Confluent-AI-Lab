package io.confluent.lab.fraud.verdict;

import java.util.List;
import org.apache.flink.agents.api.Event;
import org.apache.flink.agents.api.EventType;
import org.apache.flink.agents.api.InputEvent;
import org.apache.flink.agents.api.OutputEvent;
import org.apache.flink.agents.api.agents.Agent;
import org.apache.flink.agents.api.annotation.Action;
import org.apache.flink.agents.api.annotation.ChatModelSetup;
import org.apache.flink.agents.api.chat.messages.ChatMessage;
import org.apache.flink.agents.api.context.RunnerContext;
import org.apache.flink.agents.api.event.ChatRequestEvent;
import org.apache.flink.agents.api.event.ChatResponseEvent;
import org.apache.flink.agents.api.resource.ResourceDescriptor;

/**
 * The fraud-verdict agent. Event-driven, one claim per run (keyed by claim_id):
 *
 * <pre>
 *   InputEvent (enriched claim)  --onClaim-->     ChatRequestEvent  (investigator prompt)
 *   ChatResponseEvent            --onVerdict-->   OutputEvent       (fraud_verdicts record)
 * </pre>
 *
 * The chat model setup and connection are ours (GatewayChatModel*), so every call goes
 * through agentgateway and the agent stays independent of the LLM provider.
 */
public class FraudVerdictAgent extends Agent {
    static final String CONNECTION = "gatewayConnection";

    @ChatModelSetup
    public static ResourceDescriptor verdictModel() {
        return ResourceDescriptor.Builder.newBuilder(GatewayChatModelSetup.class.getName())
                .addInitialArgument("connection", CONNECTION)
                // A gateway alias, not a model id: the platform team decides in agentgateway
                // which LLM answers (local Ollama by default, or Claude).
                .addInitialArgument("model", "fraud-model")
                .addInitialArgument("max_tokens", 600)
                .addInitialArgument("temperature", 0.0)
                .addInitialArgument("json_mode", true)
                .build();
    }

    @Action(EventType.InputEvent)
    public static void onClaim(Event event, RunnerContext ctx) throws Exception {
        String claim = (String) ((InputEvent) event).getInput();
        ctx.getShortTermMemory().set("claim", claim);
        ctx.sendEvent(
                new ChatRequestEvent(
                        "verdictModel",
                        List.of(
                                ChatMessage.system(Verdicts.SYSTEM_PROMPT),
                                ChatMessage.user(Verdicts.userPrompt(claim)))));
    }

    @Action(EventType.ChatResponseEvent)
    public static void onVerdict(Event event, RunnerContext ctx) throws Exception {
        ChatResponseEvent response = (ChatResponseEvent) event;
        String claim = (String) ctx.getShortTermMemory().get("claim").getValue();
        String verdict =
                response.isSuccess()
                        ? Verdicts.fromModel(claim, response.getResponse().getText())
                        : Verdicts.fromFailure(claim, response.getError());
        ctx.sendEvent(new OutputEvent(verdict));
    }
}
