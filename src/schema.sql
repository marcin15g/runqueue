CREATE TABLE IF NOT EXISTS jobs (
  id uuid PRIMARY KEY,
  idempotency_key text NOT NULL UNIQUE,
  payload_hash text NOT NULL,
  payload jsonb NOT NULL,
  state text NOT NULL DEFAULT 'queued' CHECK (state IN ('queued','running','succeeded','failed')),
  cycle integer NOT NULL DEFAULT 1,
  attempts integer NOT NULL DEFAULT 0,
  max_attempts integer NOT NULL DEFAULT 3 CHECK (max_attempts BETWEEN 1 AND 10),
  run_after timestamptz NOT NULL DEFAULT now(),
  lease_until timestamptz,
  claim_token uuid,
  result jsonb,
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now(),
  CHECK ((state = 'running') = (lease_until IS NOT NULL AND claim_token IS NOT NULL)),
  CHECK ((state = 'succeeded') = (result IS NOT NULL))
);
CREATE TABLE IF NOT EXISTS job_attempts (
  job_id uuid NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
  cycle integer NOT NULL,
  attempt integer NOT NULL,
  state text NOT NULL CHECK (state IN ('running','succeeded','failed','expired')),
  started_at timestamptz NOT NULL DEFAULT now(),
  ended_at timestamptz,
  detail text,
  PRIMARY KEY (job_id, cycle, attempt)
);
CREATE INDEX IF NOT EXISTS queued_jobs ON jobs (run_after, created_at, id) WHERE state='queued';
CREATE INDEX IF NOT EXISTS leased_jobs ON jobs (lease_until) WHERE state='running';
