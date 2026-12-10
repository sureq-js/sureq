-- sureq:additive
-- The initial schema. Objects are unqualified: the runner sets search_path to the target schema.
-- Store time is always written by the statement that changes a row, so no column defaults to now().

-- Token and order sources. Global to the schema, CACHE 1, never reset and never lowered.
CREATE SEQUENCE token_seq AS bigint START WITH 1 INCREMENT BY 1 CACHE 1 NO CYCLE;
CREATE SEQUENCE seq_next AS bigint START WITH 1 INCREMENT BY 1 CACHE 1 NO CYCLE;
-- Jobs added with first: true take seq from here: 0, -1, -2, ..., below every value seq_next has issued.
CREATE SEQUENCE seq_low AS bigint START WITH 0 INCREMENT BY -1 MINVALUE -9223372036854775808 MAXVALUE 0 CACHE 1 NO CYCLE;

-- An id is at most 255 bytes; a superseded record moves to `id#<seq>`, up to 21 bytes longer.
CREATE TABLE jobs (
  seq bigint NOT NULL DEFAULT nextval('seq_next') PRIMARY KEY,
  namespace text NOT NULL,
  queue text NOT NULL,
  id text NOT NULL CHECK (octet_length(id) <= 276),
  format_version int NOT NULL,
  name text NULL,
  data bytea NOT NULL,
  data_version int NULL,
  state text NOT NULL CHECK (state IN ('waiting', 'delayed', 'active', 'completed', 'failed', 'cancelled')),
  priority int NOT NULL DEFAULT 0,
  run_at timestamptz NOT NULL,
  attempt int NOT NULL DEFAULT 0,
  max_attempts int NOT NULL,
  crash_count int NOT NULL DEFAULT 0,
  token bigint NOT NULL DEFAULT 0,
  lease_owner text NULL,
  lease_expires_at timestamptz NULL,
  lease_claim_id text NULL,
  lease_held boolean NOT NULL DEFAULT false,
  final_token bigint NULL,
  final_kind text NULL,
  final_state text NULL,
  final_run_at timestamptz NULL,
  result bytea NULL,
  error bytea NULL,
  backoff bytea NULL,
  timeout bytea NULL,
  idempotency_key text NULL,
  worker_id text NULL,
  unique_while text NOT NULL DEFAULT 'pending' CHECK (unique_while IN ('pending', 'retained')),
  singleton_key text NULL,
  singleton_held boolean NOT NULL DEFAULT false,
  rev bigint NOT NULL DEFAULT 1,
  created_at timestamptz NOT NULL,
  started_at timestamptz NULL,
  first_run_at timestamptz NULL,
  finished_at timestamptz NULL,
  dead_letter_at timestamptz NULL,
  dead_letter_reason text NULL,
  redrive_count int NOT NULL DEFAULT 0,
  last_error bytea NULL,
  retain_until timestamptz NULL,
  keep bytea NULL,
  progress bytea NULL,
  progress_at timestamptz NULL,
  batch_progress bytea NULL,
  batch_progress_at timestamptz NULL,
  attempts_truncated int NOT NULL DEFAULT 0,
  schedule_key text NULL,
  scheduled_for timestamptz NULL,
  cancel_reason text NULL,
  -- Reserved for later features: kept as given, never read by the store.
  tags text[] NULL,
  context bytea NULL,
  codec text[] NULL,
  meta bytea NULL,
  ext jsonb NULL,
  missed_ticks int NULL,
  snooze_count int NOT NULL DEFAULT 0,
  -- A finished record whose id a new job took: it lives on under `id#<seq>` (history, dead letter), but is no longer
  -- the job of that id, so no read of live jobs sees it.
  superseded boolean NOT NULL DEFAULT false,
  -- State changes only; renew and progress writes leave it alone.
  updated_at timestamptz NOT NULL
) WITH (fillfactor = 80, autovacuum_vacuum_scale_factor = 0.02, autovacuum_analyze_scale_factor = 0.02);

-- Each index serves a named operation; partial indexes keep a row in as few of them as possible. A superseded row is
-- always finished, so it is never in the claim, delayed, waiting or sweep indexes; it stays in jobs_dead (it is still
-- a dead letter) and leaves the indexes of live reads.
CREATE UNIQUE INDEX jobs_id_holding ON jobs (namespace, queue, id)
  WHERE state IN ('waiting', 'delayed', 'active') OR unique_while = 'retained';
CREATE INDEX jobs_id_lookup ON jobs (namespace, queue, id, seq DESC) WHERE NOT superseded;
CREATE INDEX jobs_claim_fifo ON jobs (namespace, queue, priority DESC, seq) WHERE state = 'waiting';
CREATE INDEX jobs_claim_lifo ON jobs (namespace, queue, priority DESC, seq DESC) WHERE state = 'waiting';
CREATE INDEX jobs_delayed ON jobs (namespace, queue, run_at) WHERE state = 'delayed';
CREATE INDEX jobs_waiting_runat ON jobs (namespace, queue, run_at) WHERE state = 'waiting';
CREATE INDEX jobs_sweep ON jobs (namespace, queue, lease_expires_at) WHERE state = 'active';
CREATE UNIQUE INDEX jobs_singleton ON jobs (namespace, queue, singleton_key) WHERE singleton_held;
CREATE INDEX jobs_state ON jobs (namespace, queue, state, seq) WHERE NOT superseded;
CREATE INDEX jobs_finished ON jobs (namespace, queue, state, finished_at, seq)
  WHERE state IN ('completed', 'failed', 'cancelled') AND NOT superseded;
CREATE INDEX jobs_retain ON jobs (namespace, queue, retain_until) WHERE retain_until IS NOT NULL AND NOT superseded;
CREATE INDEX jobs_dead ON jobs (namespace, queue, dead_letter_at, seq) WHERE dead_letter_at IS NOT NULL;
-- Superseded rows by the id they had before the move to `id#<seq>`: clean deletes those of a job it deletes, and
-- retention finds the queue's superseded rows here.
CREATE INDEX jobs_superseded ON jobs (namespace, queue, (left(id, -(length(seq::text) + 1)))) WHERE superseded;
CREATE INDEX jobs_changed ON jobs (namespace, queue, updated_at, id);

-- Attempt history. Keyed by token, which never repeats; deleting a job deletes its history.
CREATE TABLE attempts (
  job_seq bigint NOT NULL REFERENCES jobs (seq) ON DELETE CASCADE,
  token bigint NOT NULL,
  namespace text NOT NULL,
  queue text NOT NULL,
  job_id text NOT NULL,
  format_version int NOT NULL,
  attempt int NOT NULL,
  cycle int NOT NULL,
  worker_id text NOT NULL,
  host text NULL,
  started_at timestamptz NOT NULL,
  finished_at timestamptz NULL,
  duration_ms bigint NULL,
  wait_ms bigint NOT NULL,
  batch_id text NULL,
  held_ms bigint NULL,
  outcome text NOT NULL,
  ended_by text NULL,
  error bytea NULL,
  reason text NULL,
  paused_ms bigint NULL,
  last_renew_at timestamptz NOT NULL,
  PRIMARY KEY (job_seq, token)
) WITH (autovacuum_vacuum_scale_factor = 0.02, autovacuum_analyze_scale_factor = 0.02);

-- One row per queue that has had a job: the pause flag and the obliterate marker. Tokens and seq are not kept here.
CREATE TABLE queues (
  namespace text NOT NULL,
  queue text NOT NULL,
  paused boolean NOT NULL DEFAULT false,
  obliterating boolean NOT NULL DEFAULT false,
  settings jsonb NULL,
  rev bigint NOT NULL DEFAULT 1,
  updated_at timestamptz NOT NULL,
  PRIMARY KEY (namespace, queue)
);

-- Repeatable jobs. Ticks are epoch milliseconds; the template's data is opaque bytes.
CREATE TABLE schedules (
  namespace text NOT NULL,
  queue text NOT NULL,
  key text NOT NULL,
  format_version int NOT NULL,
  rev bigint NOT NULL DEFAULT 1,
  kind text NOT NULL CHECK (kind IN ('cron', 'every')),
  cron text NULL,
  tz text NULL,
  every_ms bigint NULL,
  anchor_at timestamptz NULL,
  template_name text NULL,
  template_data bytea NOT NULL,
  template_opts jsonb NOT NULL,
  overlap text NOT NULL,
  max_queued int NOT NULL,
  paused boolean NOT NULL DEFAULT false,
  next_run_at timestamptz NOT NULL,
  last_fired_for timestamptz NULL,
  last_job_id text NULL,
  queued_ticks bigint[] NOT NULL DEFAULT '{}',
  run_count bigint NOT NULL DEFAULT 0,
  definition_hash text NOT NULL,
  definition_version bigint NOT NULL DEFAULT 0,
  created_at timestamptz NOT NULL,
  updated_at timestamptz NOT NULL,
  -- Reserved for later features: kept as given.
  missed text NULL,
  tolerance_ms bigint NULL,
  catch_up jsonb NULL,
  start_at timestamptz NULL,
  end_at timestamptz NULL,
  "limit" int NULL,
  ended_reason text NULL,
  ext jsonb NULL,
  PRIMARY KEY (namespace, queue, key)
);
-- A paused or ended schedule is never due.
CREATE INDEX schedules_due ON schedules (namespace, queue, next_run_at) WHERE NOT paused AND ended_reason IS NULL;

-- Worker registry: one row per worker, hundreds at most, so queue filters scan.
CREATE TABLE workers (
  namespace text NOT NULL,
  worker_id text NOT NULL,
  queues text[] NOT NULL,
  names text[] NULL,
  concurrency int NOT NULL,
  active_jobs int NOT NULL DEFAULT 0,
  status text NOT NULL,
  sureq_version text NOT NULL,
  format_version int NOT NULL,
  host text NOT NULL,
  pid int NULL,
  labels jsonb NOT NULL,
  scheduler boolean NOT NULL DEFAULT false,
  started_at timestamptz NOT NULL,
  last_heartbeat_at timestamptz NOT NULL,
  heartbeat_interval_ms bigint NOT NULL,
  PRIMARY KEY (namespace, worker_id)
);
CREATE INDEX workers_heartbeat ON workers (namespace, last_heartbeat_at);

-- Tombstones of finishing writes whose job record was deleted, so a repeat of the write answers the same.
CREATE TABLE finals (
  namespace text NOT NULL,
  queue text NOT NULL,
  id text NOT NULL,
  token bigint NOT NULL,
  kind text NOT NULL,
  seq bigint NOT NULL,
  outcome jsonb NOT NULL,
  expires_at timestamptz NOT NULL,
  PRIMARY KEY (namespace, queue, id, token)
);
CREATE INDEX finals_expiry ON finals (expires_at);

-- The record format of each namespace.
CREATE TABLE namespace_meta (
  namespace text NOT NULL PRIMARY KEY,
  format_version int NOT NULL,
  min_readable int NOT NULL,
  max_readable int NOT NULL,
  created_by text NOT NULL,
  last_raised_by text NOT NULL,
  created_at timestamptz NOT NULL,
  updated_at timestamptz NOT NULL
);
