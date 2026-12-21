-- Application schema only. No journal tables or migration history.
CREATE TABLE IF NOT EXISTS qc_starts (
    namespace TEXT NOT NULL,
    tenant TEXT NOT NULL,
    workflow TEXT NOT NULL,
    request_key TEXT NOT NULL,
    request JSONB NOT NULL,
    created TIMESTAMP WITH TIME ZONE DEFAULT statement_timestamp() NOT NULL,
    deadline TIMESTAMP WITH TIME ZONE DEFAULT statement_timestamp() + interval '24 hours' NOT NULL,
    due TIMESTAMP WITH TIME ZONE DEFAULT statement_timestamp() NOT NULL,
    attempts BIGINT DEFAULT 0 NOT NULL,
    accepted UUID,
    review BOOLEAN DEFAULT false NOT NULL,
    last_error TEXT,
    PRIMARY KEY (namespace, tenant, workflow, request_key)
);

CREATE INDEX IF NOT EXISTS qc_starts_due ON qc_starts (due) WHERE accepted IS NULL AND NOT review;

-- Best-effort wakeup hint: one notification per statement, coalesced across
-- overlapping transactions so business inserts do not serialize on NOTIFY.
CREATE OR REPLACE FUNCTION qc_starts_notify() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF pg_try_advisory_xact_lock(17439005) THEN
        PERFORM pg_notify('qc_starts_ready', '');
    END IF;
    RETURN NULL;
END$$;

DROP TRIGGER IF EXISTS qc_starts_ready ON qc_starts;
CREATE TRIGGER qc_starts_ready
    AFTER INSERT ON qc_starts
    FOR EACH STATEMENT
    EXECUTE FUNCTION qc_starts_notify();
