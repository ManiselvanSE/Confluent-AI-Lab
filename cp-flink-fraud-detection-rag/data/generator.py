"""Streams FEMA disaster-assistance claims into Kafka, with a periodic Naples spike.

Normal traffic: RATE claims/s spread over 12 Florida cities -- mostly clean,
FEMA-inspected, primary-residence claims. That gives stage 1 a stable
per-city baseline of claim volume per window.

The Naples spike (the demo moment): after WARMUP_S, every SPIKE_EVERY_S
seconds a burst of extra claims lands in Naples for SPIKE_SECONDS. The burst
mixes one scenario per review criterion, plus clean claims, so a
city-level anomaly is NOT the same as every claim being fraud:

  scenario                expected verdict    what the claim shows
  SHARED_CREDENTIALS      DENY_FRAUD          payout account shared by several applicants
  EXPLICIT_DUPLICATION    DENY_FRAUD          resubmission of an earlier claim
  DUPLICATION_OF_BENEFITS DENY_INELIGIBLE     insurance already paid the full loss
  NOT_PRIMARY_RESIDENCE   DENY_INELIGIBLE     vacation home
  RENTAL_PROPERTY         DENY_INELIGIBLE     property rented out to others
  PRE_EXISTING_DAMAGE     DENY_INELIGIBLE     damage predates the storm
  OVER_CEILING            APPROVE_PARTIAL     eligible, but above the award ceiling
  INELIGIBLE_ITEMS        APPROVE_PARTIAL     boat / jet ski mixed into personal property
  NO_INSPECTION           REQUEST_DOCS        contractor estimate only
  CLEAN                   APPROVE             nothing wrong
  PII_IN_NARRATIVE        (claims-dlq)        applicant typed their SSN into the narrative:
                                              agentgateway's PII guard blocks the LLM call

Ground truth is logged here ("INJECTED <scenario> <claim_id> expect=<verdict>")
and never put on the claim. Wire format: Confluent json-registry (0x00, schema
id, JSON) against the schema flink/01-tables.sql registered.
"""
import json
import os
import random
import struct
import sys
import time
import urllib.request
import uuid

from confluent_kafka import Producer

from model import ASSISTANCE, CITIES, CLAIM_CEILING, DISASTER_ID, SPIKE_CITY, STATE

BOOTSTRAP = os.environ.get("BOOTSTRAP", "kafka.confluent.svc.cluster.local:9071")
SR_URL = os.environ.get("SR_URL", "http://schemaregistry.confluent.svc.cluster.local:8081")
TOPIC = os.environ.get("TOPIC", "claims")
RATE = float(os.environ.get("RATE", "6"))                 # normal claims/s, all cities
WARMUP_S = float(os.environ.get("WARMUP_S", "200"))       # stage 1 needs ~8 windows per city first
SPIKE_EVERY_S = float(os.environ.get("SPIKE_EVERY_S", "240"))   # x1.0-1.25 jitter -> every 4-5 min
WINDOW_S = 20                                                      # stage 1 tumbling window
SPIKE_SECONDS = float(os.environ.get("SPIKE_SECONDS", "12"))     # fits inside one window
SPIKE_RATE = float(os.environ.get("SPIKE_RATE", "2.5"))   # extra Naples claims/s during a spike
SEED = int(os.environ.get("SEED", str(time.time_ns() % 1_000_000)))   # set SEED to reproduce a run

rnd = random.Random(SEED)

SCENARIOS = [  # (name, expected verdict, weight)
    ("SHARED_CREDENTIALS", "DENY_FRAUD", 3),
    ("EXPLICIT_DUPLICATION", "DENY_FRAUD", 1),
    ("DUPLICATION_OF_BENEFITS", "DENY_INELIGIBLE", 1),
    ("NOT_PRIMARY_RESIDENCE", "DENY_INELIGIBLE", 1),
    ("RENTAL_PROPERTY", "DENY_INELIGIBLE", 1),
    ("PRE_EXISTING_DAMAGE", "DENY_INELIGIBLE", 1),
    ("OVER_CEILING", "APPROVE_PARTIAL", 1),
    ("INELIGIBLE_ITEMS", "APPROVE_PARTIAL", 1),
    ("NO_INSPECTION", "REQUEST_DOCS", 1),
    ("CLEAN", "APPROVE", 2),
    ("PII_IN_NARRATIVE", "DLQ:PII_BLOCKED", 1),
]

NARRATIVES = {  # several per type, so claims don't all read alike; none trips a check
    "HOME_REPAIR": [
        "Hurricane winds tore off part of the roof and water entered the living room and bedrooms. "
        "FEMA inspector documented roof and interior water damage.",
        "A fallen oak crushed the back of the house and rain soaked the kitchen ceiling. FEMA inspector "
        "confirmed the structural damage.",
        "Storm surge pushed two feet of water into our home; drywall, flooring and the water heater need "
        "replacing. Inspected by FEMA on site.",
        "High winds blew out three windows and damaged the siding and front porch. The FEMA inspection "
        "recorded the damage.",
    ],
    "RENTAL_ASSISTANCE": [
        "Home is uninhabitable after the storm; family is renting a temporary apartment "
        "while repairs are made.",
        "Our house has no power or running water since the hurricane, so we are staying in a motel "
        "until it is safe to return.",
        "Mold spread through the house after the flooding; we moved into a short-term rental with our "
        "two children during cleanup.",
    ],
    "PERSONAL_PROPERTY": [
        "Flood water destroyed the refrigerator, washer, beds and the children's clothing.",
        "We lost our sofa, mattresses, kitchen table and most of our clothes when the ground floor flooded.",
        "The storm ruined our stove, dryer, bedding and the school laptops our kids use for homework.",
    ],
    "TRANSPORTATION": [
        "Our only car was flooded in the driveway during the storm surge and no longer runs.",
        "A tree fell on my only vehicle during the hurricane; I need it to get to work at the hospital.",
        "Salt water flooded our family minivan, our only transportation; the mechanic says it is a total loss.",
    ],
    "MEDICAL_DENTAL": [
        "Injured by falling debris during the hurricane; treated at urgent care.",
        "Cut my arm badly on broken glass while boarding up windows during the storm; needed stitches.",
        "Fractured my wrist slipping on flood debris while evacuating; treated at the emergency room.",
    ],
}

# Spike scenarios: each variant keeps the signal its scenario tests.
SCENARIO_NARRATIVES = {
    "SHARED_CREDENTIALS": [
        "Severe roof and water damage from the hurricane, total loss of contents. "
        "Please send payment to the account on file.",
        "House flooded and everything inside was lost. Deposit the funds to the bank account listed in "
        "the application.",
        "Wind and water destroyed the home and its contents. Payment should go to the account provided "
        "by our relief coordinator.",
        "Total loss of the house after the storm. Use the direct-deposit account on the form for the award.",
    ],
    "NOT_PRIMARY_RESIDENCE": [
        "Storm damaged our beach condo in Naples; we live in Ohio and visit in winter.",
        "Hurricane flooded our winter home in Naples. We live in Michigan most of the year.",
        "The vacation house we keep on the Gulf was badly damaged; our main home is in Atlanta.",
        "Wind tore the roof off our seasonal cottage, which we use a few weeks each spring. We live in Chicago.",
    ],
    "RENTAL_PROPERTY": [
        "Wind damage to the duplex I own and rent out to two tenants.",
        "Flooding ruined the ground floor of the house I lease to a family; they had to move out.",
        "Storm damage to the condo I rent to vacationers through a booking site.",
        "My rental cottage behind our house lost its roof; the tenant has moved out until it is repaired.",
    ],
    "PRE_EXISTING_DAMAGE": [
        "Roof leak and mold in the attic. The roof had been leaking for two years "
        "before the hurricane and was never repaired.",
        "Cracks in the foundation and sagging floors. The foundation had settled years before the storm "
        "and we had not fixed it.",
        "The back deck collapsed in the wind. It was rotted and we had been meaning to replace it since "
        "last summer.",
        "Water stains and soft drywall in the bathroom. That leak started long before the hurricane.",
    ],
    "OVER_CEILING": [
        "Storm surge flooded the whole ground floor; FEMA inspector documented "
        "structural, electrical and flooring damage throughout the primary residence.",
        "The hurricane destroyed the roof and the second floor of our home. FEMA inspection confirmed the "
        "house must be largely rebuilt.",
        "Our home was knocked off its foundation by the surge. FEMA inspector documented a near-total loss "
        "of our primary residence.",
    ],
    "INELIGIBLE_ITEMS": [
        "Flood destroyed our washer, dryer and beds, and also our bass boat and two "
        "jet skis stored in the garage.",
        "Floodwater ruined our sofa, mattresses and the kids' clothes. Our pontoon boat and its trailer "
        "were destroyed too.",
        # Not "camper RV": qwen2.5:7b did not count it as recreational (APPROVE, 3 of 3 tries), because
        # the agent's prompt names only boats, jet skis, recreational or luxury items.
        "We lost the refrigerator, stove and all our bedding, plus the speedboat on its trailer beside the house.",
        "The surge destroyed our furniture and appliances, along with a jet ski and two designer handbags.",
        "Water ruined our beds, dressers and work clothes; my fishing boat and its outboard motor were a "
        "total loss as well.",
    ],
    "NO_INSPECTION": [
        "Contractor estimates the roof and siding replacement after the hurricane. "
        "No FEMA inspection has been scheduled yet.",
        "I am attaching my roofer's quote for the storm damage. FEMA has not inspected the house.",
        "Based on my own count, the storm caused about this much damage to the kitchen and roof. "
        "No inspector has visited.",
    ],
}
BENEFITS_PAID = [
    " Insurance claim was settled and paid last week.",
    " Our homeowner's insurance has already paid out for this damage.",
    " The flood insurance check for the full loss arrived on Monday.",
]
PII_SENTENCES = [
    " For verification my social security number is {ssn}.",
    " My SSN is {ssn} if you need to confirm my identity.",
    " You can look me up by my social security number, {ssn}.",
]

recent_claims = []  # for EXPLICIT_DUPLICATION: resubmit something already sent


def schema_id(subject):
    with urllib.request.urlopen(f"{SR_URL}/subjects/{subject}/versions/latest", timeout=10) as r:
        return json.load(r)["id"]


def base_claim(city, assistance=None):
    assistance = assistance or rnd.choices(list(ASSISTANCE), weights=[5, 2, 3, 1, 1])[0]
    median, damage_types = ASSISTANCE[assistance]
    insured = rnd.random() < 0.3
    amount = round(median * rnd.lognormvariate(0, 0.25), 2)
    return {
        "claim_id": f"CLM-{uuid.uuid4().hex[:10].upper()}",
        "applicant_id": f"APP-{rnd.randint(100000, 999999)}",
        "disaster_id": DISASTER_ID,
        "city": city,
        "state": STATE,
        "assistance_type": assistance,
        "damage_type": rnd.choice(damage_types),
        "claim_amount": amount,
        "insurance_payout": round(amount * rnd.uniform(0.1, 0.4), 2) if insured else 0.0,
        "is_primary_residence": True,
        "property_use": "OWNER_OCCUPIED" if assistance == "HOME_REPAIR" else rnd.choice(["OWNER_OCCUPIED", "RENTER_OCCUPIED"]),
        "assessment_source": "FEMA_INSPECTION",
        "damage_predates_disaster": False,
        "shared_bank_account_applicants": 1,   # from intake identity checks: applicants on this payout account
        "duplicate_of_claim_id": None,
        "claim_narrative": rnd.choice(NARRATIVES[assistance]),
        "submitted_at": int(time.time() * 1000),
    }


def spike_claim():
    name, expected, _ = rnd.choices(SCENARIOS, weights=[s[2] for s in SCENARIOS])[0]
    c = base_claim(SPIKE_CITY)
    if name == "SHARED_CREDENTIALS":
        c.update(assistance_type="HOME_REPAIR", claim_amount=round(rnd.uniform(18000, 38000), 2),
                 shared_bank_account_applicants=rnd.randint(4, 9), insurance_payout=0.0,
                 claim_narrative=rnd.choice(SCENARIO_NARRATIVES[name]))
    elif name == "EXPLICIT_DUPLICATION" and recent_claims:
        orig = rnd.choice(recent_claims)
        c.update({k: orig[k] for k in ("applicant_id", "assistance_type", "damage_type", "claim_narrative")},
                 claim_amount=orig["claim_amount"], duplicate_of_claim_id=orig["claim_id"])
    elif name == "DUPLICATION_OF_BENEFITS":
        c["insurance_payout"] = round(c["claim_amount"] * rnd.uniform(1.0, 1.3), 2)
        c["claim_narrative"] += rnd.choice(BENEFITS_PAID)
    elif name == "NOT_PRIMARY_RESIDENCE":
        c.update(assistance_type="HOME_REPAIR", is_primary_residence=False, property_use="VACATION_HOME",
                 claim_narrative=rnd.choice(SCENARIO_NARRATIVES[name]))
    elif name == "RENTAL_PROPERTY":
        c.update(assistance_type="HOME_REPAIR", property_use="RENTAL_PROPERTY", is_primary_residence=False,
                 claim_narrative=rnd.choice(SCENARIO_NARRATIVES[name]))
    elif name == "PRE_EXISTING_DAMAGE":
        c.update(assistance_type="HOME_REPAIR", damage_predates_disaster=True,
                 claim_narrative=rnd.choice(SCENARIO_NARRATIVES[name]))
    elif name == "OVER_CEILING":
        c.update(assistance_type="HOME_REPAIR", claim_amount=round(rnd.uniform(55000, 90000), 2), insurance_payout=0.0,
                 claim_narrative=rnd.choice(SCENARIO_NARRATIVES[name]))
    elif name == "INELIGIBLE_ITEMS":
        c.update(assistance_type="PERSONAL_PROPERTY", claim_amount=round(rnd.uniform(14000, 30000), 2), insurance_payout=0.0,
                 claim_narrative=rnd.choice(SCENARIO_NARRATIVES[name]))
    elif name == "NO_INSPECTION":
        c.update(assistance_type="HOME_REPAIR", assessment_source=rnd.choice(["CONTRACTOR_ESTIMATE", "SELF_REPORTED"]),
                 insurance_payout=0.0,
                 claim_narrative=rnd.choice(SCENARIO_NARRATIVES[name]))
    elif name == "PII_IN_NARRATIVE":
        ssn = f"{rnd.randint(100, 899)}-{rnd.randint(10, 99)}-{rnd.randint(1000, 9999)}"
        c["insurance_payout"] = 0.0
        c["claim_narrative"] += rnd.choice(PII_SENTENCES).format(ssn=ssn)
    else:
        name, expected = "CLEAN", "APPROVE"
        c["insurance_payout"] = 0.0
    return name, expected, c


def main():
    sid = None
    for _ in range(60):
        try:
            sid = schema_id(f"{TOPIC}-value")
            break
        except Exception as e:
            print(f"waiting for schema {TOPIC}-value ({e})", flush=True)
            time.sleep(5)
    if sid is None:
        sys.exit("schema never appeared; run scripts/07-data.sh")
    header = struct.pack(">bI", 0, sid)
    producer = Producer({"bootstrap.servers": BOOTSTRAP, "linger.ms": 50})

    def send(c):
        c["submitted_at"] = int(time.time() * 1000)
        producer.produce(TOPIC, key=c["city"].encode(), value=header + json.dumps(c).encode())
        producer.poll(0)

    start = time.time()
    next_spike = start + WARMUP_S
    spike_start = spike_until = 0.0
    sent = 0
    print(f"producing to {TOPIC}: {RATE}/s over {len(CITIES)} cities; {SPIKE_CITY} spike every "
          f"{SPIKE_EVERY_S}s after {WARMUP_S}s warm-up (schema id {sid}, seed {SEED})", flush=True)

    while True:
        now = time.time()
        if now >= next_spike:
            # Start 2 s into the next stage-1 window so the whole spike lands in ONE
            # window. Spacing (12-15 windows) must exceed stage 1's maxTrainingSize
            # (11 windows) so the previous spike has aged out of the model's training
            # history; jitter keeps spikes from becoming a learnable cycle.
            spike_start = (now // WINDOW_S + 1) * WINDOW_S + 2
            spike_until = spike_start + SPIKE_SECONDS
            next_spike = spike_start + SPIKE_EVERY_S * rnd.uniform(1.0, 1.25)
            print(f"SPIKE in {SPIKE_CITY} at {time.strftime('%H:%M:%S', time.gmtime(spike_start))} UTC for {SPIKE_SECONDS:.0f}s", flush=True)
        in_spike = spike_start <= now < spike_until
        c = base_claim(rnd.choice(CITIES))
        send(c)
        recent_claims.append(c)
        del recent_claims[:-200]
        sent += 1
        if in_spike and rnd.random() < min(1.0, SPIKE_RATE / RATE):  # ~SPIKE_RATE extra claims/s
            name, expected, s = spike_claim()
            send(s)
            print(f"INJECTED {name:<24} {s['claim_id']} expect={expected} ${s['claim_amount']:,.2f}", flush=True)
        if sent % 1000 == 0:
            print(f"sent {sent} claims", flush=True)
        time.sleep(rnd.expovariate(RATE))


if __name__ == "__main__":
    main()
