"""Rebuild what stages 2 and 3 compute for one claim, for scripts/explain-claim.sh.

A line-for-line Python mirror of the Java the pipeline runs, so the demo can SHOW the
intermediate artifacts the jobs never log:

  query <claim.json>             RAG query text       (PolicyLookup.queryText)
  prompt <enriched.json>         checks + LLM request (PolicyChecks + Verdicts.userPrompt
                                 + GatewayChatModelConnection request body), as JSON
  guardrail <enriched.json> <model-text-file>
                                 the guardrail's decision (Verdicts.fromModel)

Keep it in step with the Java if either changes.
"""
import json
import sys

AWARD_CEILING = 42500
TIERS = [("FRAUD", "DENY_FRAUD"), ("INELIGIBLE", "DENY_INELIGIBLE"),
         ("DOCUMENTATION", "REQUEST_DOCS"), ("PARTIAL", "APPROVE_PARTIAL")]

# Verdicts.SYSTEM_PROMPT, verbatim.
SYSTEM_PROMPT = (
    "You are a FEMA disaster-assistance fraud investigator reviewing ONE claim from a city with an "
    "anomalous spike in claims. Most claims in a spike are still legitimate.\n\n"
    "The triggered checks and the RULES RESULT were computed from the claim's intake data by "
    "the eligibility system. Your verdict is the RULES RESULT, with one exception that needs "
    "your judgement:\n"
    "  if the RULES RESULT is APPROVE and the claim_narrative lists ineligible items (boats, "
    "jet skis, recreational or luxury items), the verdict is APPROVE_PARTIAL.\n"
    "Then explain the decision: list each triggered check with its dollar amounts, and cite "
    "the policy section ids.\n\n"
    "Respond with ONLY this JSON object:\n"
    "{\"verdict\": \"APPROVE\" | \"APPROVE_PARTIAL\" | \"REQUEST_DOCS\" | \"DENY_INELIGIBLE\" | \"DENY_FRAUD\",\n"
    " \"confidence\": <number 0.0-1.0>,\n"
    " \"issues_found\": \"<each triggered check with dollar amounts; 'none' if none>\",\n"
    " \"policy_basis\": \"<policy section ids, e.g. IAPPG-LAB 4.1>\",\n"
    " \"summary\": \"<one sentence>\"}")


def text(v):
    """Jackson asText(): numbers as Java prints them, null as ''."""
    if v is None:
        return ""
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, float):
        return repr(v)
    return str(v)


def money(d):
    return f"{d:,.0f}"


def query_text(c):
    q = ("Disaster assistance claim for " + text(c.get("assistance_type")).lower().replace("_", " ")
         + ", $" + str(int(float(c.get("claim_amount") or 0) + 0.5)) + ". ")
    if not c.get("is_primary_residence", True):
        q += "Not the applicant's primary residence. "
    use = text(c.get("property_use"))
    if use in ("VACATION_HOME", "RENTAL_PROPERTY", "BUSINESS"):
        q += "Property use: " + use.lower().replace("_", " ") + ". "
    if text(c.get("assessment_source")) != "FEMA_INSPECTION":
        q += "No FEMA inspection; damage based on " + text(c.get("assessment_source")).lower().replace("_", " ") + ". "
    if float(c.get("insurance_payout") or 0) > 0:
        q += "Insurance has paid part or all of the loss. "
    if c.get("damage_predates_disaster"):
        q += "Damage existed before the disaster. "
    if int(c.get("shared_bank_account_applicants") or 1) > 1:
        q += "Payment bank account shared by several applicants. "
    if c.get("duplicate_of_claim_id"):
        q += "Possible duplicate of an earlier claim. "
    return q + text(c.get("claim_narrative"))


def checks(c):
    out = []
    shared = int(c.get("shared_bank_account_applicants") or 1)
    if shared >= 3:
        out.append(("FRAUD", "shared credentials", f"payout account used by {shared} applicants", "IAPPG-LAB 10.1"))
    dup = c.get("duplicate_of_claim_id") or ""
    if dup:
        out.append(("FRAUD", "explicit duplication", f"duplicate of {dup}", "IAPPG-LAB 9.1"))
    if not c.get("is_primary_residence", True):
        out.append(("INELIGIBLE", "primary residence", "not the applicant's primary residence", "IAPPG-LAB 4.1"))
    use = text(c.get("property_use"))
    if use in ("VACATION_HOME", "RENTAL_PROPERTY", "BUSINESS"):
        out.append(("INELIGIBLE", "property use", use, "IAPPG-LAB 4.1" if use == "VACATION_HOME" else "IAPPG-LAB 6.1"))
    if c.get("damage_predates_disaster"):
        out.append(("INELIGIBLE", "pre-existing damage", "damage predates the disaster", "IAPPG-LAB 8.1"))
    ins, amt = float(c.get("insurance_payout") or 0), float(c.get("claim_amount") or 0)
    if ins > 0 and ins >= amt:
        out.append(("INELIGIBLE", "duplication of benefits", f"insurance paid ${money(ins)} of ${money(amt)}", "IAPPG-LAB 3.1"))
    if text(c.get("assessment_source")) != "FEMA_INSPECTION":
        out.append(("DOCUMENTATION", "assessment source", text(c.get("assessment_source")) + ", no FEMA inspection", "IAPPG-LAB 5.1"))
    if amt > AWARD_CEILING:
        out.append(("PARTIAL", "award ceiling", f"${money(amt)} exceeds the ${money(AWARD_CEILING)} ceiling", "IAPPG-LAB 2.1"))
    if 0 < ins < amt:
        out.append(("PARTIAL", "partial insurance", f"insurance paid ${money(ins)} of ${money(amt)}", "IAPPG-LAB 3.1"))
    return out


def rules_result(ks):
    for tier, verdict in TIERS:
        if any(k[0] == tier for k in ks):
            return verdict
    return "APPROVE"


def user_prompt(c):
    ks = checks(c)
    sb = "CLAIM\n"
    for f in ("claim_id", "city", "assistance_type", "claim_amount", "claim_narrative"):
        sb += f"  {f}: {text(c.get(f))}\n"
    sb += f"\nRULES RESULT: {rules_result(ks)}\nTRIGGERED CHECKS:\n"
    if not ks:
        sb += "  none\n"
    for _, name, detail, section in ks:
        sb += f"  - {name}: {detail} ({section})\n"
    sb += (f"\nCITY ANOMALY (stage 1, ML_DETECT_ANOMALIES): {text(c.get('city'))} claimed "
           f"${money(float(c.get('window_total') or 0))} in {int(c.get('window_claim_count') or 0)} claims this "
           f"window; expected about ${money(float(c.get('window_expected_total') or 0))}\n\n"
           "RELEVANT FEMA POLICY (retrieved)\n")
    ctx = c.get("policy_context") or []
    if not ctx:
        sb += "  (no policy sections retrieved)\n"
    for s in ctx:
        sb += f"  [{s.get('section_id')}] {s.get('title')}: {s.get('text')}\n"
    return sb


def main():
    cmd, path = sys.argv[1], sys.argv[2]
    c = json.load(open(path))
    if cmd == "query":
        print(query_text(c))
    elif cmd == "prompt":
        ks = checks(c)
        print(json.dumps({
            "checks": [{"tier": t, "name": n, "detail": d, "section": s} for t, n, d, s in ks],
            "rules_result": rules_result(ks),
            # GatewayChatModelConnection's request body, with FraudVerdictAgent's settings.
            "request": {"model": "fraud-model", "max_tokens": 600, "temperature": 0.0,
                        "response_format": {"type": "json_object"},
                        "messages": [{"role": "system", "content": SYSTEM_PROMPT},
                                     {"role": "user", "content": user_prompt(c)}]},
        }))
    elif cmd == "guardrail":
        raw = open(sys.argv[3]).read()
        rules = rules_result(checks(c))
        try:
            model = json.loads(raw[raw.index("{"):raw.rindex("}") + 1]).get("verdict", "").strip().upper()
        except Exception:
            print(json.dumps({"model": None, "rules": rules, "final": "DLQ:UNPARSEABLE", "source": "-"}))
            return
        ok = model == rules or (rules == "APPROVE" and model == "APPROVE_PARTIAL")
        print(json.dumps({"model": model, "rules": rules,
                          "final": model if ok else rules, "source": "MODEL" if ok else "RULES_OVERRIDE"}))


if __name__ == "__main__":
    main()
