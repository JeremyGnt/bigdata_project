-- Missing observations lower coverage and do not enter the mute-rate denominator.
CREATE TABLE gold AS
WITH counts AS (
    SELECT beacon_id, sector, peak,
           count(*) AS expected_slots,
           count_if(acoustic_test <> 'missing')::BIGINT AS observed_slots,
           count_if(acoustic_test = 'missing')::BIGINT AS missing_slots,
           count_if(acoustic_test = 'mute')::BIGINT AS mute_slots
    FROM silver
    WHERE peak IN ('morning', 'evening')
    GROUP BY beacon_id, sector, peak
)
SELECT *,
       round(100.0 * observed_slots / expected_slots, 2) AS coverage_pct,
       round(100.0 * mute_slots / nullif(observed_slots, 0), 2) AS mute_pct,
       CASE
           WHEN 100 * observed_slots < 95 * expected_slots THEN 'telemetry_gap'
           WHEN 100 * mute_slots >= 15 * observed_slots THEN 'inspect_beacon'
           ELSE 'routine'
       END AS priority
FROM counts
ORDER BY beacon_id, peak;

