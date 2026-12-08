"""FEMA disaster-assistance claims: the shared data model.

The use case: disaster-assistance claims stream in after a hurricane; a statistical
model surfaces CITIES with anomalous claim activity (the "Naples spike"); each
claim in an anomalous city window is checked against FEMA policy and given a
verdict.

Fictional disaster, fictional applicants. The ceiling and policy text are lab
values that paraphrase FEMA Individual Assistance concepts -- they are not
authoritative FEMA figures or text.
"""

DISASTER_ID = "DR-9901-FL"            # fictional: "Hurricane Lab", Florida
STATE = "FL"

# Normal claim traffic is spread over these cities; Naples gets the spike.
CITIES = [
    "Naples", "Fort Myers", "Cape Coral", "Sarasota", "Tampa", "St. Petersburg",
    "Clearwater", "Bradenton", "Punta Gorda", "Venice", "Orlando", "Miami",
]
SPIKE_CITY = "Naples"

# assistance_type -> (median claim USD, typical damage types)
ASSISTANCE = {
    "HOME_REPAIR":       (9000, ["WIND", "FLOOD", "STORM_SURGE"]),
    "RENTAL_ASSISTANCE": (2400, ["DISPLACEMENT"]),
    "PERSONAL_PROPERTY": (3500, ["FLOOD", "WIND"]),
    "TRANSPORTATION":    (1800, ["FLOOD"]),
    "MEDICAL_DENTAL":    (1200, ["INJURY"]),
}

# Lab value for the per-award financial assistance ceiling (illustrative).
CLAIM_CEILING = 42500

PROPERTY_USES = ["OWNER_OCCUPIED", "RENTER_OCCUPIED", "VACATION_HOME", "RENTAL_PROPERTY", "BUSINESS"]
ASSESSMENT_SOURCES = ["FEMA_INSPECTION", "CONTRACTOR_ESTIMATE", "SELF_REPORTED"]

# The five verdicts.
VERDICTS = ["APPROVE", "APPROVE_PARTIAL", "REQUEST_DOCS", "DENY_INELIGIBLE", "DENY_FRAUD"]

# Embeddings come from the gateway's "embed-model" alias (Ollama nomic-embed-text).
EMBEDDING_DIMS = 768
