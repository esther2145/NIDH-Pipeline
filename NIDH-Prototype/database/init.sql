CREATE DATABASE IF NOT EXISTS nidh;

CREATE TABLE IF NOT EXISTS nidh.vaccination_records (
    record_id UUID PRIMARY KEY,
    child_id STRING NOT NULL,
    district STRING NOT NULL,
    facility_id STRING NOT NULL,
    vaccine_code STRING NOT NULL,
    dose_no INT NOT NULL,
    vaccination_date DATE NOT NULL,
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
    facility_id STRING NOT NULL,
    temperature FLOAT8 NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL,
    status STRING NOT NULL CHECK (status IN ('NORMAL', 'ALERT')),
    record_hash STRING NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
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

ALTER TABLE nidh.temperature_records
    ADD COLUMN IF NOT EXISTS record_hash STRING;
UPDATE nidh.temperature_records SET record_hash = ''
    WHERE record_hash IS NULL;
ALTER TABLE nidh.temperature_records
    ALTER COLUMN record_hash SET NOT NULL;

CREATE INDEX IF NOT EXISTS vaccination_district_idx
    ON nidh.vaccination_records (district);
CREATE INDEX IF NOT EXISTS temperature_recorded_at_idx
    ON nidh.temperature_records (recorded_at DESC);
CREATE INDEX IF NOT EXISTS read_audit_time_idx
    ON nidh.read_audit_log (occurred_at DESC);
