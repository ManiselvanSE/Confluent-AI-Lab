package io.confluent.lab.fraud.verdict;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.Locale;
import java.util.Set;

/**
 * The FEMA investigator prompt, and turning the model's answer into a claims-reviewed record --
 * or a claims-dlq record when no verdict could be obtained.
 *
 * <p>Every output carries {@code "route": "reviewed" | "dlq"}; FraudVerdictJob splits on it and
 * strips it. Denied LLM access goes to the DLQ, so claims-reviewed goes quiet on revoke (reference design).
 */
final class Verdicts {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    static final Set<String> VERDICTS =
            Set.of("APPROVE", "APPROVE_PARTIAL", "REQUEST_DOCS", "DENY_INELIGIBLE", "DENY_FRAUD");
    static final String AGENT_IDENTITY = io.confluent.lab.fraud.common.Kafka.env("AGENT_ID", "fraud-verdict-agent");

    // The checks and rules result come from PolicyChecks; the model applies one narrative
    // judgement and explains. Only TRIGGERED checks are shown: listing passed checks too
    // ("[ok] INELIGIBLE - ...") made a 3B model deny clean claims.
    static final String SYSTEM_PROMPT =
            "You are a FEMA disaster-assistance fraud investigator reviewing ONE claim from a city with an "
                    + "anomalous spike in claims. Most claims in a spike are still legitimate.\n\n"
                    + "The triggered checks and the RULES RESULT were computed from the claim's intake data by "
                    + "the eligibility system. Your verdict is the RULES RESULT, with one exception that needs "
                    + "your judgement:\n"
                    + "  if the RULES RESULT is APPROVE and the claim_narrative lists ineligible items (boats, "
                    + "jet skis, recreational or luxury items), the verdict is APPROVE_PARTIAL.\n"
                    + "Then explain the decision: list each triggered check with its dollar amounts, and cite "
                    + "the policy section ids.\n\n"
                    + "Respond with ONLY this JSON object:\n"
                    + "{\"verdict\": \"APPROVE\" | \"APPROVE_PARTIAL\" | \"REQUEST_DOCS\" | \"DENY_INELIGIBLE\" | \"DENY_FRAUD\",\n"
                    + " \"confidence\": <number 0.0-1.0>,\n"
                    + " \"issues_found\": \"<each triggered check with dollar amounts; 'none' if none>\",\n"
                    + " \"policy_basis\": \"<policy section ids, e.g. IAPPG-LAB 4.1>\",\n"
                    + " \"summary\": \"<one sentence>\"}";

    private Verdicts() {}

    static String userPrompt(String enrichedJson) {
        JsonNode c = parse(enrichedJson);
        StringBuilder sb = new StringBuilder("CLAIM\n");
        for (String f : new String[] {"claim_id", "city", "assistance_type", "claim_amount", "claim_narrative"}) {
            sb.append("  ").append(f).append(": ").append(c.path(f).asText()).append('\n');
        }
        java.util.List<PolicyChecks.Check> checks = PolicyChecks.triggered(c);
        sb.append("\nRULES RESULT: ").append(PolicyChecks.rulesResult(checks)).append('\n')
                .append("TRIGGERED CHECKS:\n");
        if (checks.isEmpty()) sb.append("  none\n");
        for (PolicyChecks.Check k : checks) {
            sb.append("  - ").append(k.name()).append(": ").append(k.detail())
                    .append(" (").append(k.section()).append(")\n");
        }
        sb.append("\nCITY ANOMALY (stage 1, ML_DETECT_ANOMALIES): ").append(c.path("city").asText())
                .append(" claimed $").append(money(c.path("window_total").asDouble())).append(" in ")
                .append(c.path("window_claim_count").asLong()).append(" claims this window; expected about $")
                .append(money(c.path("window_expected_total").asDouble())).append("\n\n")
                .append("RELEVANT FEMA POLICY (retrieved)\n");
        JsonNode ctx = c.path("policy_context");
        if (!ctx.isArray() || ctx.isEmpty()) sb.append("  (no policy sections retrieved)\n");
        for (JsonNode s : ctx) {
            sb.append("  [").append(s.path("section_id").asText()).append("] ")
                    .append(s.path("title").asText()).append(": ").append(s.path("text").asText()).append('\n');
        }
        return sb.toString();
    }

    /** Successful model answer -> claims-reviewed record (or DLQ if unparseable). */
    static String fromModel(String enrichedJson, String modelText) {
        JsonNode c = parse(enrichedJson);
        try {
            JsonNode v = MAPPER.readTree(modelText.substring(modelText.indexOf('{'), modelText.lastIndexOf('}') + 1));
            String verdict = v.path("verdict").asText("").trim().toUpperCase(Locale.ROOT);
            if (!VERDICTS.contains(verdict)) throw new IllegalArgumentException("unknown verdict " + verdict);
            // Guardrail: the model may not contradict the eligibility checks. If it does, the
            // rules result stands and the record says so; the model's explanation is kept.
            java.util.List<PolicyChecks.Check> checks = PolicyChecks.triggered(c);
            String rules = PolicyChecks.rulesResult(checks);
            String source = "MODEL";
            String modelVerdict = verdict;
            if (!PolicyChecks.consistent(rules, verdict)) {
                verdict = rules;
                source = "RULES_OVERRIDE";
            }
            ObjectNode out = MAPPER.createObjectNode();
            out.put("route", "reviewed");
            copy(c, out, "claim_id", "applicant_id", "city", "assistance_type");
            out.put("claim_amount", c.path("claim_amount").asDouble());
            out.put("verdict", verdict);
            out.put("confidence", Math.max(0, Math.min(1, v.path("confidence").asDouble())));
            if (source.equals("RULES_OVERRIDE")) {
                // The model's explanation argued for a verdict that was overruled, so it can
                // contradict the record (seen: a small model citing "boats and jet skis" that
                // are not in the claim). Explain from the checks and say what happened.
                out.put("issues_found", checksText(checks));
                out.put("summary", "Decided by the eligibility rules: " + verdict + " ("
                        + checkNames(checks) + "). The model proposed " + modelVerdict
                        + " and was overridden.");
            } else {
                out.put("issues_found", text(v.path("issues_found")));
                out.put("summary", text(v.path("summary")));
            }
            // Citations come from the checks, not the model: a small model tends to cite
            // whatever sections were retrieved (e.g. "4.2, 8.1" for a shared bank account).
            out.put("policy_basis", policyBasis(checks, verdict));
            out.put("verdict_source", source);
            out.put("agent_identity", AGENT_IDENTITY);
            out.put("decided_at", System.currentTimeMillis());
            return out.toString();
        } catch (Exception e) {
            return dlq(c, "UNPARSEABLE", truncate(modelText, 400));
        }
    }

    private static String checksText(java.util.List<PolicyChecks.Check> checks) {
        if (checks.isEmpty()) return "none";
        StringBuilder sb = new StringBuilder();
        for (PolicyChecks.Check k : checks) {
            if (sb.length() > 0) sb.append("; ");
            sb.append(k.name()).append(": ").append(k.detail());
        }
        return sb.toString();
    }

    private static String checkNames(java.util.List<PolicyChecks.Check> checks) {
        if (checks.isEmpty()) return "no check triggered";
        java.util.List<String> names = new java.util.ArrayList<>();
        for (PolicyChecks.Check k : checks) names.add(k.name());
        return String.join(", ", names);
    }

    /** The policy sections behind the verdict: the triggered checks', plus the narrative call. */
    static String policyBasis(java.util.List<PolicyChecks.Check> checks, String verdict) {
        java.util.LinkedHashSet<String> sections = new java.util.LinkedHashSet<>();
        String rules = PolicyChecks.rulesResult(checks);
        for (PolicyChecks.Check k : checks) sections.add(k.section());
        if (verdict.equals("APPROVE_PARTIAL") && rules.equals("APPROVE")) sections.add("IAPPG-LAB 7.1"); // ineligible items
        if (verdict.equals("APPROVE_PARTIAL")) sections.add("IAPPG-LAB 2.2");                              // partial approval
        if (sections.isEmpty()) sections.add("IAPPG-LAB 1.1");                                              // eligible claim
        return String.join(", ", sections);
    }

    /**
     * Failed chat request -> claims-dlq record, with the gateway's reason:
     * POLICY_DENIED (403, access revoked), PII_BLOCKED (422, prompt guard),
     * TOKEN_BUDGET (429 after retries, per-identity budget spent), else LLM_ERROR.
     */
    static String fromFailure(String enrichedJson, String error) {
        String e = error == null ? "" : error;
        String reason = e.contains("POLICY_DENIED") ? "POLICY_DENIED"
                : e.contains("PII_BLOCKED") ? "PII_BLOCKED"
                : e.contains("HTTP 429") ? "TOKEN_BUDGET"
                : "LLM_ERROR";
        return dlq(parse(enrichedJson), reason, truncate(e, 400));
    }

    static String claimId(String json) {
        return parse(json).path("claim_id").asText();
    }

    static String route(String json) {
        return parse(json).path("route").asText();
    }

    static String stripRoute(String json) {
        ObjectNode n = (ObjectNode) parse(json);
        n.remove("route");
        return n.toString();
    }

    private static String dlq(JsonNode c, String reason, String detail) {
        ObjectNode out = MAPPER.createObjectNode();
        out.put("route", "dlq");
        copy(c, out, "claim_id", "city");
        out.put("claim_amount", c.path("claim_amount").asDouble());
        out.put("reason", reason);
        out.put("detail", detail);
        out.put("agent_identity", AGENT_IDENTITY);
        out.put("failed_at", System.currentTimeMillis());
        return out.toString();
    }

    private static void copy(JsonNode from, ObjectNode to, String... fields) {
        for (String f : fields) to.put(f, from.path(f).asText());
    }

    /** Models sometimes return a list where a string was asked for; flatten it. */
    private static String text(JsonNode n) {
        if (n.isArray()) {
            StringBuilder sb = new StringBuilder();
            for (JsonNode x : n) sb.append(sb.length() > 0 ? "; " : "").append(x.asText());
            return sb.toString();
        }
        return n.asText("");
    }

    private static String money(double d) {
        return String.format(Locale.US, "%,.0f", d);
    }

    private static String truncate(String s, int n) {
        return s == null ? "" : s.length() <= n ? s : s.substring(0, n) + "...";
    }

    private static JsonNode parse(String json) {
        try {
            return MAPPER.readTree(json);
        } catch (Exception e) {
            throw new IllegalArgumentException("bad JSON: " + truncate(json, 200), e);
        }
    }
}
