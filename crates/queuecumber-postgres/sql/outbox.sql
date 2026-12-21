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
