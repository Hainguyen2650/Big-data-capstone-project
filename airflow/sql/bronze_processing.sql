-- Created automatically by the Spark Bronze job as well. Apply this file to
-- inspect or prepare the processing ledger before the first run.
CREATE TABLE IF NOT EXISTS pdf_page_extraction_status (
    disclosure_id CHAR(64) NOT NULL,
    object_uri TEXT NOT NULL,
    file_sha256 TEXT,
    status TEXT NOT NULL CHECK (status IN ('running', 'partial', 'succeeded', 'failed')),
    page_selection TEXT NOT NULL DEFAULT '*',
    page_count INTEGER,
    attempt_count INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    run_id TEXT,
    started_at TIMESTAMPTZ,
    processed_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (disclosure_id, object_uri)
);

CREATE INDEX IF NOT EXISTS idx_pdf_page_extraction_status_status
    ON pdf_page_extraction_status (status, updated_at DESC);

ALTER TABLE pdf_page_extraction_status
    ADD COLUMN IF NOT EXISTS page_selection TEXT NOT NULL DEFAULT '*';

ALTER TABLE pdf_page_extraction_status
    DROP CONSTRAINT IF EXISTS pdf_page_extraction_status_status_check;

ALTER TABLE pdf_page_extraction_status
    ADD CONSTRAINT pdf_page_extraction_status_status_check
    CHECK (status IN ('running', 'partial', 'succeeded', 'failed'));
