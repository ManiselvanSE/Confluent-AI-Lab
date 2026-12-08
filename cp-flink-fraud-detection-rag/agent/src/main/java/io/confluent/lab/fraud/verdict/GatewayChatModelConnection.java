package io.confluent.lab.fraud.verdict;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.apache.flink.agents.api.chat.messages.ChatMessage;
import org.apache.flink.agents.api.chat.messages.ChatResult;
import org.apache.flink.agents.api.chat.messages.MessageRole;
import org.apache.flink.agents.api.chat.model.BaseChatModelConnection;
import org.apache.flink.agents.api.resource.ResourceContext;
import org.apache.flink.agents.api.resource.ResourceDescriptor;
import org.apache.flink.agents.api.tools.Tool;

/**
 * Chat model connection that sends OpenAI-compatible chat completions through agentgateway.
 *
 * <p>Why not one of Flink Agents' own connections: in 0.4.0 the Anthropic one always talks to
 * api.anthropic.com and accepts no base URL or extra headers, which would bypass the gateway --
 * and the gateway is the whole governance story. The OpenAI-compatible wire format means the
 * same agent works whatever the gateway routes "fraud-model" to: local Ollama (the default)
 * or Claude. This connection:
 *
 * <ul>
 *   <li>holds NO API key -- agentgateway attaches any credential on the way out;
 *   <li>asserts the agent's identity with {@code x-agent-id}, which the gateway's policy checks;
 *   <li>turns a gateway denial (HTTP 403) into a {@link PolicyDeniedException}, which Flink Agents
 *       does not retry and delivers to the agent as a failed ChatResponseEvent.
 * </ul>
 *
 * <p>Arguments: {@code endpoint} (gateway base URL), {@code agent_id}, {@code timeout} (s).
 */
public class GatewayChatModelConnection extends BaseChatModelConnection {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final String endpoint;
    private final String agentId;
    private final Duration timeout;
    private final HttpClient http;

    public GatewayChatModelConnection(ResourceDescriptor descriptor, ResourceContext resourceContext) {
        super(descriptor, resourceContext);
        this.endpoint = stripSlash(require(descriptor.getArgument("endpoint"), "endpoint"));
        this.agentId = require(descriptor.getArgument("agent_id"), "agent_id");
        Number t = descriptor.getArgument("timeout");
        this.timeout = Duration.ofSeconds(t == null ? 60 : t.longValue());
        this.http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
    }

    @Override
    public ChatResult chat(List<ChatMessage> messages, List<Tool> tools, Map<String, Object> params) {
        ObjectNode body = MAPPER.createObjectNode();
        Object model = params == null ? null : params.get("model");
        body.put("model", model == null ? "fraud-model" : model.toString());
        body.put("max_tokens", number(params, "max_tokens", 600).intValue());
        body.put("temperature", number(params, "temperature", 0.0).doubleValue());
        if (params != null && Boolean.TRUE.equals(params.get("json_mode"))) {
            body.putObject("response_format").put("type", "json_object");
        }

        ArrayNode msgs = body.putArray("messages");
        for (ChatMessage m : messages) {
            String role =
                    m.getRole() == MessageRole.SYSTEM ? "system"
                            : m.getRole() == MessageRole.ASSISTANT ? "assistant" : "user";
            msgs.addObject().put("role", role).put("content", m.getText());
        }

        HttpResponse<String> r;
        try {
            r = http.send(
                    HttpRequest.newBuilder(URI.create(endpoint + "/v1/chat/completions"))
                            .timeout(timeout)
                            .header("content-type", "application/json")
                            .header("x-agent-id", agentId)
                            .POST(HttpRequest.BodyPublishers.ofString(body.toString()))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted calling agentgateway", e);
        } catch (Exception e) {
            // Rethrown as-is (not wrapped): Flink Agents' RetryExecutor recognises
            // ConnectException / SocketTimeoutException by type, so wrapping them in a
            // RuntimeException would silently disable retries for transient network errors.
            throw GatewayChatModelConnection.<RuntimeException>sneakyThrow(e);
        }

        if (r.statusCode() == 403) {
            throw new PolicyDeniedException(
                    "HTTP 403 POLICY_DENIED: agentgateway refused LLM access for agent '"
                            + agentId + "': " + truncate(r.body(), 200));
        }
        if (r.statusCode() == 422 && r.body().contains("pii_detected")) {
            // The gateway's PII guard rejected the prompt; retrying cannot help.
            throw new PolicyDeniedException("HTTP 422 PII_BLOCKED: " + truncate(r.body(), 200));
        }
        if (r.statusCode() != 200) {
            // "HTTP 429" (token budget exhausted) / "HTTP 503" in the message make these retryable.
            throw new IllegalStateException("HTTP " + r.statusCode() + " from agentgateway: " + truncate(r.body(), 300));
        }

        try {
            JsonNode resp = MAPPER.readTree(r.body());
            String text = resp.path("choices").path(0).path("message").path("content").asText("");
            return new ChatResult(ChatMessage.assistant(text));
        } catch (Exception e) {
            throw new IllegalStateException("unparseable gateway response: " + truncate(r.body(), 300), e);
        }
    }

    /** Denied by governance policy. Not retryable: retrying a revoked grant cannot succeed. */
    public static class PolicyDeniedException extends RuntimeException {
        public PolicyDeniedException(String message) {
            super(message);
        }
    }

    @SuppressWarnings("unchecked")
    private static <E extends Throwable> E sneakyThrow(Throwable t) throws E {
        throw (E) t;
    }

    private static Number number(Map<String, Object> params, String key, Number fallback) {
        Object v = params == null ? null : params.get(key);
        return v instanceof Number ? (Number) v : fallback;
    }

    private static String require(String v, String name) {
        if (v == null || v.isBlank()) throw new IllegalArgumentException(name + " is required");
        return v;
    }

    private static String stripSlash(String s) {
        return s.endsWith("/") ? s.substring(0, s.length() - 1) : s;
    }

    private static String truncate(String s, int n) {
        return s == null ? "" : s.length() <= n ? s : s.substring(0, n) + "...";
    }
}
