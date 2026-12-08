package io.confluent.lab.fraud.verdict;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * The deterministic half of the review: the reference design's nine criteria checked against the claim's
 * structured intake fields, plus the verdict those checks imply (the "rules result").
 *
 * <p>Division of labour with the LLM. Code checks facts that are fields (bank-account sharing,
 * residence, insurance payout...). The LLM handles what only the narrative can tell (ineligible
 * items listed in free text), writes issues_found / policy_basis / summary with citations, and
 * must not contradict these checks -- Verdicts enforces that. Measured: with checks in the prompt
 * qwen2.5:3b went from 60% to 93% agreement; the guardrail covers the rest.
 */
final class PolicyChecks {
    static final double AWARD_CEILING = 42500;

    /** One triggered check: severity tier, criterion, detail, policy section. */
    record Check(String tier, String name, String detail, String section) {}

    private static final String[][] TIER_VERDICT = {
        {"FRAUD", "DENY_FRAUD"}, {"INELIGIBLE", "DENY_INELIGIBLE"},
        {"DOCUMENTATION", "REQUEST_DOCS"}, {"PARTIAL", "APPROVE_PARTIAL"}};

    private PolicyChecks() {}

    static List<Check> triggered(JsonNode c) {
        List<Check> out = new ArrayList<>();
        int shared = c.path("shared_bank_account_applicants").asInt(1);
        if (shared >= 3) out.add(new Check("FRAUD", "shared credentials",
                "payout account used by " + shared + " applicants", "IAPPG-LAB 10.1"));
        String dup = c.path("duplicate_of_claim_id").isNull() ? "" : c.path("duplicate_of_claim_id").asText("");
        if (!dup.isEmpty()) out.add(new Check("FRAUD", "explicit duplication", "duplicate of " + dup, "IAPPG-LAB 9.1"));
        if (!c.path("is_primary_residence").asBoolean(true)) out.add(new Check("INELIGIBLE", "primary residence",
                "not the applicant's primary residence", "IAPPG-LAB 4.1"));
        String use = c.path("property_use").asText();
        if (use.equals("VACATION_HOME") || use.equals("RENTAL_PROPERTY") || use.equals("BUSINESS")) {
            out.add(new Check("INELIGIBLE", "property use", use,
                    use.equals("VACATION_HOME") ? "IAPPG-LAB 4.1" : "IAPPG-LAB 6.1"));
        }
        if (c.path("damage_predates_disaster").asBoolean(false)) out.add(new Check("INELIGIBLE",
                "pre-existing damage", "damage predates the disaster", "IAPPG-LAB 8.1"));
        double ins = c.path("insurance_payout").asDouble(), amt = c.path("claim_amount").asDouble();
        if (ins > 0 && ins >= amt) out.add(new Check("INELIGIBLE", "duplication of benefits",
                "insurance paid " + money(ins) + " of " + money(amt), "IAPPG-LAB 3.1"));
        if (!c.path("assessment_source").asText().equals("FEMA_INSPECTION")) out.add(new Check("DOCUMENTATION",
                "assessment source", c.path("assessment_source").asText() + ", no FEMA inspection", "IAPPG-LAB 5.1"));
        if (amt > AWARD_CEILING) out.add(new Check("PARTIAL", "award ceiling",
                money(amt) + " exceeds the " + money(AWARD_CEILING) + " ceiling", "IAPPG-LAB 2.1"));
        if (ins > 0 && ins < amt) out.add(new Check("PARTIAL", "partial insurance",
                "insurance paid " + money(ins) + " of " + money(amt), "IAPPG-LAB 3.1"));
        return out;
    }

    /** The verdict of the most severe triggered tier; APPROVE if nothing triggered. */
    static String rulesResult(List<Check> checks) {
        for (String[] tv : TIER_VERDICT) {
            for (Check k : checks) if (k.tier().equals(tv[0])) return tv[1];
        }
        return "APPROVE";
    }

    /** The model may only add the narrative judgement APPROVE -> APPROVE_PARTIAL. */
    static boolean consistent(String rules, String model) {
        return model.equals(rules) || (rules.equals("APPROVE") && model.equals("APPROVE_PARTIAL"));
    }

    static String money(double d) {
        return String.format(Locale.US, "$%,.0f", d);
    }
}
