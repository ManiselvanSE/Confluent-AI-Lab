package io.confluent.lab.fraud.verdict;

import java.util.HashMap;
import java.util.Map;
import org.apache.flink.agents.api.chat.model.BaseChatModelSetup;
import org.apache.flink.agents.api.resource.ResourceContext;
import org.apache.flink.agents.api.resource.ResourceDescriptor;

/**
 * Model parameters for {@link GatewayChatModelConnection}: provider-neutral, because the agent
 * does not know (or care) which LLM is behind the gateway.
 *
 * <p>Arguments: {@code connection}, {@code model} (a gateway alias), {@code temperature},
 * {@code max_tokens}, {@code json_mode} (ask the backend for a JSON object -- small local
 * models need this to answer in a parseable shape reliably).
 */
public class GatewayChatModelSetup extends BaseChatModelSetup {
    private final Map<String, Object> params = new HashMap<>();

    public GatewayChatModelSetup(ResourceDescriptor descriptor, ResourceContext resourceContext) {
        super(descriptor, resourceContext);
        Object model = descriptor.getArgument("model");
        params.put("model", model == null ? "fraud-model" : model);
        Object t = descriptor.getArgument("temperature");
        params.put("temperature", t == null ? 0.0 : t);
        Object m = descriptor.getArgument("max_tokens");
        params.put("max_tokens", m == null ? 600 : m);
        Object j = descriptor.getArgument("json_mode");
        params.put("json_mode", j == null ? Boolean.TRUE : j);
    }

    @Override
    public Map<String, Object> getParameters() {
        return params;
    }
}
