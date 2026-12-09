-- Reject invalid observations, then resolve retransmissions before building coverage.
CREATE TABLE distinct_events AS SELECT DISTINCT * FROM raw_events;

CREATE TABLE classified AS
WITH typed AS (
    SELECT *,
           try_strptime(slot_utc, '%Y-%m-%dT%H:%M:%SZ') AS slot_time,
           try_strptime(received_utc, '%Y-%m-%dT%H:%M:%SZ') AS receipt_time
    FROM distinct_events
)
SELECT typed.*,
       CASE
           WHEN sites.beacon_id IS NULL THEN 'unknown_beacon'
           WHEN slot_time IS NULL OR slot_time < getvariable('start_time')
                OR slot_time >= getvariable('end_time')
                OR date_part('minute', slot_time) NOT IN (0, 30)
                OR date_part('second', slot_time) <> 0 THEN 'invalid_slot'
           WHEN acoustic_test IS NULL OR acoustic_test NOT IN ('ok', 'mute') THEN 'invalid_acoustic_test'
           WHEN receipt_time IS NULL OR receipt_time < slot_time
                OR receipt_time >= slot_time + INTERVAL '30 minutes' THEN 'invalid_receipt'
           WHEN gateway IS NULL OR NOT regexp_full_match(gateway, 'gw-[0-9]{2}') THEN 'invalid_gateway'
       END AS issue
FROM typed LEFT JOIN sites USING (beacon_id);

CREATE TABLE valid_candidates AS
SELECT *, count(*) OVER (PARTITION BY beacon_id, slot_time) AS candidates
FROM classified
WHERE issue IS NULL;

CREATE TABLE quarantine AS
SELECT beacon_id, slot_utc, acoustic_test, received_utc, gateway, issue
FROM classified WHERE issue IS NOT NULL
UNION ALL
SELECT beacon_id, slot_utc, acoustic_test, received_utc, gateway, 'conflicting_slot'
FROM valid_candidates WHERE candidates > 1;

CREATE TABLE silver AS
SELECT sites.beacon_id, sites.sector, schedule.slot_time AS slot_utc,
       CASE
           WHEN date_part('hour', schedule.slot_time) BETWEEN 6 AND 9 THEN 'morning'
           WHEN date_part('hour', schedule.slot_time) BETWEEN 17 AND 20 THEN 'evening'
           ELSE 'off_peak'
       END AS peak,
       CASE
           WHEN event.acoustic_test IS NOT NULL THEN event.acoustic_test
           ELSE 'missing'
       END AS acoustic_test
FROM sites
CROSS JOIN generate_series(
    getvariable('start_time'),
    getvariable('end_time') - INTERVAL '30 minutes',
    INTERVAL '30 minutes'
) AS schedule(slot_time)
LEFT JOIN valid_candidates AS event
    ON event.beacon_id = sites.beacon_id AND event.slot_time = schedule.slot_time AND event.candidates = 1;

