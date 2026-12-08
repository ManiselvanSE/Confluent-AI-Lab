-- The pipeline's topics, declared as Flink tables in fraud-catalog.claims-db.
-- CREATE TABLE creates the Kafka topic and registers the JSON schema in Schema
-- Registry; the Python generator and the two Java applications read/write that
-- same json-registry wire format, so every stage is queryable from Flink SQL.
--
--   claims           -> STAGE 1 (ML_DETECT_ANOMALIES per city) -> claims-flagged
--   claims-flagged   -> STAGE 2 (policy RAG, Async I/O)        -> claims-enriched
--   claims-enriched  -> STAGE 3 (Flink Agents verdict)         -> claims-reviewed
--                                                       or     -> claims-dlq
--
-- claims and claims-reviewed are the reference design's topics. claims-dlq is where claims go
-- when the agent cannot get a verdict -- including when the platform team has
-- revoked its LLM access, which is why claims-reviewed "goes quiet" in the demo.
--
-- Timestamps are TIMESTAMP_LTZ(3): epoch milliseconds on the wire.
-- One statement per ';' -- scripts/07-data.sh submits them one at a time.

CREATE TABLE IF NOT EXISTS claims (
  claim_id                        STRING,
  applicant_id                    STRING,
  disaster_id                     STRING,
  city                            STRING,
  state                           STRING,
  assistance_type                 STRING,
  damage_type                     STRING,
  claim_amount                    DOUBLE,
  insurance_payout                DOUBLE,
  is_primary_residence            BOOLEAN,
  property_use                    STRING,
  assessment_source               STRING,
  damage_predates_disaster        BOOLEAN,
  shared_bank_account_applicants  INT,
  duplicate_of_claim_id           STRING,
  claim_narrative                 STRING,
  submitted_at                    TIMESTAMP_LTZ(3),
  WATERMARK FOR submitted_at AS submitted_at - INTERVAL '2' SECOND
) DISTRIBUTED INTO 6 BUCKETS WITH (
  'value.format' = 'json-registry',
  'kafka.retention.time' = '1 d'
);

-- Stage 1 starts from the LATEST offset. Its position lives only in Flink checkpoints
-- (pod-local in this lab); after a laptop restart the statement starts fresh, and with
-- the default earliest-offset it re-read the whole topic and re-flagged every old spike
-- (hundreds of duplicate LLM verdicts). CMF's connector has no consumer-group option.
-- Cost: stage 1 learns each city's normal from live traffic (~8 windows) before flagging.
ALTER TABLE claims SET ('scan.startup.mode' = 'latest-offset');

-- Stage 1 output: every claim that landed in an anomalous city window.
CREATE TABLE IF NOT EXISTS `claims-flagged` (
  claim_id                        STRING,
  applicant_id                    STRING,
  disaster_id                     STRING,
  city                            STRING,
  state                           STRING,
  assistance_type                 STRING,
  damage_type                     STRING,
  claim_amount                    DOUBLE,
  insurance_payout                DOUBLE,
  is_primary_residence            BOOLEAN,
  property_use                    STRING,
  assessment_source               STRING,
  damage_predates_disaster        BOOLEAN,
  shared_bank_account_applicants  INT,
  duplicate_of_claim_id           STRING,
  claim_narrative                 STRING,
  submitted_at                    TIMESTAMP_LTZ(3),
  window_start                    TIMESTAMP_LTZ(3),
  window_claim_count              BIGINT,
  window_total                    DOUBLE,
  window_expected_total           DOUBLE,
  window_upper_bound              DOUBLE
) DISTRIBUTED INTO 1 BUCKETS WITH (
  'value.format' = 'json-registry',
  'kafka.retention.time' = '1 d'
);

-- Stage 2 output: each flagged claim plus the FEMA policy sections retrieved for it.
CREATE TABLE IF NOT EXISTS `claims-enriched` (
  claim_id                        STRING,
  applicant_id                    STRING,
  disaster_id                     STRING,
  city                            STRING,
  state                           STRING,
  assistance_type                 STRING,
  damage_type                     STRING,
  claim_amount                    DOUBLE,
  insurance_payout                DOUBLE,
  is_primary_residence            BOOLEAN,
  property_use                    STRING,
  assessment_source               STRING,
  damage_predates_disaster        BOOLEAN,
  shared_bank_account_applicants  INT,
  duplicate_of_claim_id           STRING,
  claim_narrative                 STRING,
  submitted_at                    TIMESTAMP_LTZ(3),
  window_start                    TIMESTAMP_LTZ(3),
  window_claim_count              BIGINT,
  window_total                    DOUBLE,
  window_expected_total           DOUBLE,
  window_upper_bound              DOUBLE,
  policy_context                  ARRAY<ROW<section_id STRING, title STRING, text STRING, score DOUBLE>>,
  enriched_at                     TIMESTAMP_LTZ(3)
) DISTRIBUTED INTO 1 BUCKETS WITH (
  'value.format' = 'json-registry',
  'kafka.retention.time' = '1 d'
);

-- Stage 3 output (reference schema): verdict + issues_found + policy_basis + summary.
CREATE TABLE IF NOT EXISTS `claims-reviewed` (
  claim_id          STRING,
  applicant_id      STRING,
  city              STRING,
  assistance_type   STRING,
  claim_amount      DOUBLE,
  verdict           STRING,
  confidence        DOUBLE,
  issues_found      STRING,
  policy_basis      STRING,
  summary           STRING,
  verdict_source    STRING,           -- MODEL | RULES_OVERRIDE (guardrail, see PolicyChecks)
  agent_identity    STRING,
  decided_at        TIMESTAMP_LTZ(3)
) DISTRIBUTED INTO 1 BUCKETS WITH (
  'value.format' = 'json-registry',
  'kafka.retention.time' = '1 d'
);

-- Claims the agent could not decide. reason = POLICY_DENIED (access revoked) |
-- PII_BLOCKED (gateway prompt guard) | TOKEN_BUDGET | LLM_ERROR | UNPARSEABLE.
CREATE TABLE IF NOT EXISTS `claims-dlq` (
  claim_id          STRING,
  city              STRING,
  claim_amount      DOUBLE,
  reason            STRING,
  detail            STRING,
  agent_identity    STRING,
  failed_at         TIMESTAMP_LTZ(3)
) DISTRIBUTED INTO 1 BUCKETS WITH (
  'value.format' = 'json-registry',
  'kafka.retention.time' = '1 d'
);
