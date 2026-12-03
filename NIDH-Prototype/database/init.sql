CREATE DATABASE IF NOT EXISTS nidh;

CREATE TABLE IF NOT EXISTS nidh.schema_migrations (
    migration_id STRING PRIMARY KEY,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS nidh.vaccination_records (
    record_id UUID PRIMARY KEY,
    child_id STRING NOT NULL,
    district STRING NOT NULL,
    district_id STRING,
    facility_id STRING NOT NULL,
    vaccine_code STRING NOT NULL,
    dose_no INT NOT NULL,
    vaccination_date DATE NOT NULL,
    batch_no STRING,
    device_id STRING,
    administered_at TIMESTAMPTZ,
    device_ts TIMESTAMPTZ,
    payload STRING,
    record_hash STRING NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS nidh.rejected_records (
    rejection_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    record_data JSONB NOT NULL,
    rejection_reason STRING NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS nidh.temperature_records (
    record_id UUID PRIMARY KEY,
    sensor_id STRING NOT NULL DEFAULT 'SYN-UNKNOWN',
    facility_id STRING NOT NULL,
    temperature FLOAT8 NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL,
    temp_c FLOAT8,
    ts TIMESTAMPTZ,
    status STRING NOT NULL CHECK (status IN ('NORMAL', 'ALERT')),
    record_hash STRING NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS nidh.temperature_sensor_summary (
    sensor_id STRING PRIMARY KEY,
    total_readings INT8 NOT NULL DEFAULT 0,
    alert_readings INT8 NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS nidh.child_id_allocator (
    allocator_id INT PRIMARY KEY CHECK (allocator_id = 1),
    next_child_number INT NOT NULL
        CHECK (next_child_number >= 100000 AND next_child_number <= 1000000)
);

CREATE TABLE IF NOT EXISTS nidh.ingestion_batches (
    idempotency_key STRING PRIMARY KEY,
    payload_hash STRING NOT NULL,
    record_count INT NOT NULL,
    status STRING NOT NULL CHECK (status IN ('publishing', 'accepted')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS nidh.ingestion_batch_records (
    idempotency_key STRING NOT NULL REFERENCES nidh.ingestion_batches (idempotency_key),
    record_index INT NOT NULL,
    record_id UUID NOT NULL,
    record_hash STRING NOT NULL,
    status STRING NOT NULL CHECK (status IN ('pending', 'published', 'stored', 'rejected')),
    PRIMARY KEY (idempotency_key, record_index)
);

CREATE TABLE IF NOT EXISTS nidh.read_audit_log (
    audit_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    username STRING NOT NULL,
    role STRING,
    endpoint STRING NOT NULL,
    outcome STRING NOT NULL CHECK (outcome IN ('allowed', 'denied')),
    occurred_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

ALTER TABLE nidh.vaccination_records
    ADD COLUMN IF NOT EXISTS record_hash STRING;
UPDATE nidh.vaccination_records SET record_hash = ''
    WHERE record_hash IS NULL;
ALTER TABLE nidh.vaccination_records
    ALTER COLUMN record_hash SET NOT NULL;
ALTER TABLE nidh.vaccination_records
    ADD COLUMN IF NOT EXISTS district_id STRING;
ALTER TABLE nidh.vaccination_records
    ADD COLUMN IF NOT EXISTS batch_no STRING;
ALTER TABLE nidh.vaccination_records
    ADD COLUMN IF NOT EXISTS device_id STRING;
ALTER TABLE nidh.vaccination_records
    ADD COLUMN IF NOT EXISTS administered_at TIMESTAMPTZ;
ALTER TABLE nidh.vaccination_records
    ADD COLUMN IF NOT EXISTS device_ts TIMESTAMPTZ;
ALTER TABLE nidh.vaccination_records
    ADD COLUMN IF NOT EXISTS payload STRING;

WITH legacy_districts AS (
    SELECT district,
           'D' || LPAD(ROW_NUMBER() OVER (ORDER BY district)::STRING, 3, '0')
               AS district_id
    FROM (
        SELECT DISTINCT district
        FROM nidh.vaccination_records
        WHERE district_id IS NULL
    ) AS distinct_districts
)
UPDATE nidh.vaccination_records AS vaccination
SET district_id = legacy_districts.district_id
FROM legacy_districts
WHERE vaccination.district_id IS NULL
  AND vaccination.district = legacy_districts.district;

WITH numbered_children AS (
    SELECT child_id AS legacy_child_id,
           ROW_NUMBER() OVER (ORDER BY child_id) - 1 AS child_number
    FROM (
        SELECT DISTINCT child_id
        FROM nidh.vaccination_records
        WHERE child_id NOT LIKE 'NIDH-LEGACY-SYN-%'
    ) AS distinct_children
)
UPDATE nidh.vaccination_records AS vaccination
SET child_id = 'NIDH-LEGACY-SYN-' || LPAD(
    numbered_children.child_number::STRING, 10, '0'
)
FROM numbered_children
WHERE vaccination.child_id = numbered_children.legacy_child_id
  AND NOT EXISTS (
      SELECT 1
      FROM nidh.schema_migrations
      WHERE migration_id = 'annex_b_child_ids'
  );
UPDATE nidh.vaccination_records AS vaccination
SET child_id = SUBSTRING(child_id, 13)
WHERE child_id LIKE 'NIDH-LEGACY-SYN-%'
  AND NOT EXISTS (
      SELECT 1
      FROM nidh.schema_migrations
      WHERE migration_id = 'annex_b_child_ids'
  );
INSERT INTO nidh.schema_migrations (migration_id)
VALUES ('annex_b_child_ids')
ON CONFLICT (migration_id) DO NOTHING;

UPDATE nidh.vaccination_records
SET facility_id = 'F0001'
WHERE LENGTH(facility_id) != 5 OR LEFT(facility_id, 1) != 'F';
UPDATE nidh.vaccination_records
SET batch_no = 'SYN-BATCH-000000'
WHERE batch_no IS NULL;
UPDATE nidh.vaccination_records
SET device_id = 'SYN-DEVICE-0001'
WHERE device_id IS NULL;
UPDATE nidh.vaccination_records
SET administered_at = vaccination_date::TIMESTAMP AT TIME ZONE 'UTC'
WHERE administered_at IS NULL;
UPDATE nidh.vaccination_records
SET device_ts = administered_at
WHERE device_ts IS NULL;
UPDATE nidh.vaccination_records
SET payload = REPEAT('x', 900)
WHERE payload IS NULL;
UPDATE nidh.vaccination_records
SET payload = REPEAT(
    'x',
    1024 - LENGTH(
        '{"record_id":"' || record_id::STRING ||
        '","child_id":"' || child_id ||
        '","district_id":"' || district_id ||
        '","facility_id":"' || facility_id ||
        '","vaccine_code":"' || vaccine_code ||
        '","dose_no":' || dose_no::STRING ||
        ',"batch_no":"' || batch_no ||
        '","device_id":"' || device_id ||
        '","administered_at":"' ||
        CASE WHEN EXTRACT(MICROSECONDS FROM administered_at) % 1000000 = 0
             THEN TO_CHAR(
                 administered_at AT TIME ZONE 'UTC',
                 'YYYY-MM-DD"T"HH24:MI:SS"Z"'
             )
             ELSE TO_CHAR(
                 administered_at AT TIME ZONE 'UTC',
                 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'
             )
        END ||
        '","device_ts":"' ||
        CASE WHEN EXTRACT(MICROSECONDS FROM device_ts) % 1000000 = 0
             THEN TO_CHAR(
                 device_ts AT TIME ZONE 'UTC',
                 'YYYY-MM-DD"T"HH24:MI:SS"Z"'
             )
             ELSE TO_CHAR(
                 device_ts AT TIME ZONE 'UTC',
                 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'
             )
        END ||
        '","payload":""}'
    )
)
WHERE NOT EXISTS (
    SELECT 1
    FROM nidh.schema_migrations
    WHERE migration_id = 'annex_b_payloads_1k'
);
INSERT INTO nidh.schema_migrations (migration_id)
VALUES ('annex_b_payloads_1k')
ON CONFLICT (migration_id) DO NOTHING;
ALTER TABLE nidh.vaccination_records
    ALTER COLUMN district_id SET NOT NULL;
ALTER TABLE nidh.vaccination_records
    ALTER COLUMN batch_no SET NOT NULL;
ALTER TABLE nidh.vaccination_records
    ALTER COLUMN device_id SET NOT NULL;
ALTER TABLE nidh.vaccination_records
    ALTER COLUMN administered_at SET NOT NULL;
ALTER TABLE nidh.vaccination_records
    ALTER COLUMN device_ts SET NOT NULL;
ALTER TABLE nidh.vaccination_records
    ALTER COLUMN payload SET NOT NULL;

INSERT INTO nidh.child_id_allocator (allocator_id, next_child_number)
SELECT 1, GREATEST(
    100000,
    COALESCE(
        MAX(CAST(CAST(SUBSTRING(child_id, 5) AS DECIMAL) AS INT)) + 1,
        100000
    )
)
FROM nidh.vaccination_records
WHERE child_id LIKE 'SYN-%' AND LENGTH(child_id) = 14
ON CONFLICT (allocator_id) DO NOTHING;

ALTER TABLE nidh.temperature_records
    ADD COLUMN IF NOT EXISTS record_hash STRING;
UPDATE nidh.temperature_records SET record_hash = ''
    WHERE record_hash IS NULL;
ALTER TABLE nidh.temperature_records
    ALTER COLUMN record_hash SET NOT NULL;
ALTER TABLE nidh.temperature_records
    ADD COLUMN IF NOT EXISTS sensor_id STRING DEFAULT 'SYN-UNKNOWN';
UPDATE nidh.temperature_records SET sensor_id = 'SYN-UNKNOWN'
    WHERE sensor_id IS NULL;
ALTER TABLE nidh.temperature_records
    ALTER COLUMN sensor_id SET NOT NULL;
ALTER TABLE nidh.temperature_records
    ADD COLUMN IF NOT EXISTS temp_c FLOAT8;
ALTER TABLE nidh.temperature_records
    ADD COLUMN IF NOT EXISTS ts TIMESTAMPTZ;
UPDATE nidh.temperature_records
SET temp_c = temperature
WHERE temp_c IS NULL;
UPDATE nidh.temperature_records
SET ts = recorded_at
WHERE ts IS NULL;
ALTER TABLE nidh.temperature_records
    ALTER COLUMN temp_c SET NOT NULL;
ALTER TABLE nidh.temperature_records
    ALTER COLUMN ts SET NOT NULL;

INSERT INTO nidh.temperature_sensor_summary
    (sensor_id, total_readings, alert_readings)
SELECT sensor_id, COUNT(*), SUM(CASE WHEN status = 'ALERT' THEN 1 ELSE 0 END)
FROM nidh.temperature_records
GROUP BY sensor_id
ON CONFLICT (sensor_id) DO NOTHING;

CREATE INDEX IF NOT EXISTS vaccination_district_idx
    ON nidh.vaccination_records (district);
CREATE INDEX IF NOT EXISTS vaccination_district_id_idx
    ON nidh.vaccination_records (district_id);
CREATE INDEX IF NOT EXISTS vaccination_child_idx
    ON nidh.vaccination_records (child_id);
CREATE INDEX IF NOT EXISTS vaccination_district_child_idx
    ON nidh.vaccination_records (district_id, child_id);
CREATE INDEX IF NOT EXISTS idx_vaccination_facility_district
    ON nidh.vaccination_records (facility_id, district_id);
CREATE INDEX IF NOT EXISTS temperature_recorded_at_idx
    ON nidh.temperature_records (recorded_at DESC);
CREATE INDEX IF NOT EXISTS temperature_ts_idx
    ON nidh.temperature_records (ts DESC);
CREATE INDEX IF NOT EXISTS temperature_alerts_ts_idx
    ON nidh.temperature_records (status, ts DESC);
CREATE INDEX IF NOT EXISTS temperature_alert_facility_ts_idx
    ON nidh.temperature_records (status, facility_id, ts DESC);
CREATE INDEX IF NOT EXISTS temperature_sensor_ts_idx
    ON nidh.temperature_records (sensor_id, ts DESC);
CREATE INDEX IF NOT EXISTS read_audit_time_idx
    ON nidh.read_audit_log (occurred_at DESC);
