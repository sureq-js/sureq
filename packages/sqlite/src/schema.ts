/** The schema version this release creates and reads. */
export const SCHEMA_VERSION = 1;

const total = (row: 'NEW' | 'OLD', by: 1 | -1): string =>
  `INSERT INTO sureq_totals VALUES (${row}.namespace, ${row}.queue, ${row}.state, ${by})
    ON CONFLICT (namespace, queue, state) DO UPDATE SET n = n + (${by});`;

/** Every statement is IF NOT EXISTS: open runs this in one write transaction, so processes that start together agree. */
export const SCHEMA = `
CREATE TABLE IF NOT EXISTS sureq_schema (version INTEGER NOT NULL);
INSERT INTO sureq_schema SELECT ${SCHEMA_VERSION} WHERE NOT EXISTS (SELECT 1 FROM sureq_schema);

CREATE TABLE IF NOT EXISTS sureq_jobs (
  namespace TEXT NOT NULL, queue TEXT NOT NULL, id TEXT NOT NULL,
  state TEXT NOT NULL, name TEXT, priority INTEGER NOT NULL, seq INTEGER NOT NULL,
  run_at INTEGER NOT NULL, started_at INTEGER, finished_at INTEGER,
  token INTEGER NOT NULL, lease_expires_at INTEGER, lease_owner TEXT, claim_id TEXT,
  singleton_key TEXT, singleton_held INTEGER NOT NULL, format_version INTEGER NOT NULL,
  dead_letter_at INTEGER, dead_letter_reason TEXT,
  -- for retention: counted is finished, no dead letter and not 'retained'; own_keep is a job with its own keep
  retain_until INTEGER, counted INTEGER NOT NULL, own_keep INTEGER NOT NULL,
  body TEXT NOT NULL,
  PRIMARY KEY (namespace, queue, id)
);
-- run_at is last so that a claim during a backlog of due delayed jobs passes the ones not due yet without reading them
CREATE INDEX IF NOT EXISTS sureq_jobs_claim ON sureq_jobs (namespace, queue, state, priority DESC, seq, run_at);
CREATE INDEX IF NOT EXISTS sureq_jobs_claim_lifo ON sureq_jobs (namespace, queue, state, priority DESC, seq DESC, run_at);
CREATE INDEX IF NOT EXISTS sureq_jobs_due ON sureq_jobs (namespace, queue, state, run_at, seq);
CREATE INDEX IF NOT EXISTS sureq_jobs_lease ON sureq_jobs (namespace, queue, lease_expires_at) WHERE lease_expires_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS sureq_jobs_singleton ON sureq_jobs (namespace, queue, singleton_key) WHERE singleton_held = 1;
CREATE INDEX IF NOT EXISTS sureq_jobs_dead ON sureq_jobs (namespace, queue, dead_letter_at, dead_letter_reason, state) WHERE dead_letter_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS sureq_jobs_expiry ON sureq_jobs (namespace, queue, state, retain_until, seq) WHERE retain_until IS NOT NULL;
CREATE INDEX IF NOT EXISTS sureq_jobs_counted ON sureq_jobs (namespace, queue, state, finished_at, seq) WHERE counted = 1;

-- Jobs per state, kept by triggers: core asks for counts after every finished job.
CREATE TABLE IF NOT EXISTS sureq_totals (
  namespace TEXT NOT NULL, queue TEXT NOT NULL, state TEXT NOT NULL, n INTEGER NOT NULL,
  PRIMARY KEY (namespace, queue, state)
) WITHOUT ROWID;
CREATE TRIGGER IF NOT EXISTS sureq_jobs_added AFTER INSERT ON sureq_jobs BEGIN ${total('NEW', 1)} END;
CREATE TRIGGER IF NOT EXISTS sureq_jobs_deleted AFTER DELETE ON sureq_jobs BEGIN ${total('OLD', -1)} END;
CREATE TRIGGER IF NOT EXISTS sureq_jobs_moved AFTER UPDATE OF state ON sureq_jobs WHEN OLD.state <> NEW.state
  BEGIN ${total('OLD', -1)} ${total('NEW', 1)} END;

-- Everything that is not a job. queue is '' for a namespace-wide record.
CREATE TABLE IF NOT EXISTS sureq_records (
  kind TEXT NOT NULL, namespace TEXT NOT NULL, queue TEXT NOT NULL, key TEXT NOT NULL, sort INTEGER NOT NULL, body TEXT NOT NULL,
  PRIMARY KEY (kind, namespace, queue, key)
);
CREATE INDEX IF NOT EXISTS sureq_records_sort ON sureq_records (kind, namespace, queue, sort, key);

CREATE TABLE IF NOT EXISTS sureq_counters (
  namespace TEXT NOT NULL, queue TEXT NOT NULL, name TEXT NOT NULL, value INTEGER NOT NULL,
  PRIMARY KEY (namespace, queue, name)
) WITHOUT ROWID;
`;
