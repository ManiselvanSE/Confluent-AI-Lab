-- STAGE 1 -- DETECT: which CITIES show anomalous claim activity right now?
--
-- 1. city_windows  total claimed amount per city per 20 s tumbling window
--                  (the reference design's 6-hour windows, compressed to demo time)
-- 2. scored        ML_DETECT_ANOMALIES -- a BUILT-IN CP Flink function -- fits
--                  an ARIMA model to each city's series of window totals and
--                  returns ROW<timestamp, actual_value, forecast_value,
--                  lower_bound, upper_bound, is_anomaly, rmse, aic>.
--                  No model server, no artifact, no training job.
--                  Configured as a fixed AR(1): auto-ARIMA re-picked its order
--                  from past spikes and stopped flagging by the third one.
--                  (ARIMA(0,0,0) -- a plain mean +/- z*sigma -- crashes the
--                  function on CP Flink 2.3, so AR(1) is the simplest order.)
--                  maxTrainingSize 11 (~3.7 min) is deliberately SHORTER than the
--                  gap between spikes (generator: 4-5 min): every past spike
--                  stays in the training history otherwise, inflates the
--                  baseline and the band, and later spikes stop being flagged
--                  (measured: the band crept from $127k to $697k over 9 spikes).
-- 3. anomalous     windows above the band AND >= 3x the city's running average
--                  (materiality: the band alone flags ordinary noise now and
--                  then, and every flagged claim costs an LLM call downstream)
-- 4. the join      every claim of an anomalous city window goes to stage 2.
--                  A city-level anomaly does not mean each claim is fraud --
--                  deciding that, claim by claim, is the agent's job.
--
-- Design note: the reference design planned a hand-written rolling z-score ("ARIMA not
-- feasible in streaming"). On CP Flink 2.3, ML_DETECT_ANOMALIES runs ARIMA
-- natively in SQL, so no stage-1 code is needed at all.

INSERT INTO `claims-flagged`
WITH city_windows AS (
  SELECT city, window_start, window_end, window_time,
         COUNT(*)          AS claim_count,
         SUM(claim_amount) AS total_amount
  FROM TABLE(TUMBLE(TABLE claims, DESCRIPTOR(submitted_at), INTERVAL '20' SECOND))
  GROUP BY city, window_start, window_end, window_time
),
scored AS (
  SELECT city, window_start, window_time, claim_count, total_amount,
    ML_DETECT_ANOMALIES(
      total_amount, window_time,
      JSON_OBJECT(
        'p' VALUE 1, 'd' VALUE 0, 'q' VALUE 0,
        'minTrainingSize'      VALUE 8,
        'maxTrainingSize'      VALUE 11,
        'confidencePercentage' VALUE 99.9)
    ) OVER (
      PARTITION BY city ORDER BY window_time
      RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS a,
    AVG(total_amount) OVER (
      PARTITION BY city ORDER BY window_time
      RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS city_avg
  FROM city_windows
),
anomalous AS (
  SELECT city, window_start, window_time, claim_count, total_amount,
         a.forecast_value AS expected_total, a.upper_bound AS upper_bound
  FROM scored
  WHERE a.is_anomaly AND total_amount > a.upper_bound AND total_amount >= 3 * city_avg
)
SELECT
  c.claim_id, c.applicant_id, c.disaster_id, c.city, c.state, c.assistance_type,
  c.damage_type, c.claim_amount, c.insurance_payout, c.is_primary_residence,
  c.property_use, c.assessment_source, c.damage_predates_disaster,
  c.shared_bank_account_applicants, c.duplicate_of_claim_id, c.claim_narrative,
  c.submitted_at,
  w.window_start,
  w.claim_count                AS window_claim_count,
  ROUND(w.total_amount, 2)     AS window_total,
  ROUND(w.expected_total, 2)   AS window_expected_total,
  ROUND(w.upper_bound, 2)      AS window_upper_bound
FROM claims c
JOIN anomalous w
  ON c.city = w.city
 AND c.submitted_at >= w.window_time - INTERVAL '20' SECOND
 AND c.submitted_at <  w.window_time
