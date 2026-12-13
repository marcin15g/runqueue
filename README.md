# RunQueue

A small PostgreSQL-backed job runner with a React dashboard. It processes sample text and shows what happens when two requests arrive with the same key, a worker exits before saving its result, or a job uses up its retry budget.

**Execution may repeat. A successful job stores one result.** The app makes both facts visible in the attempt history.

![RunQueue dashboard showing a recovered worker crash, an expired first attempt, and one committed result](docs/dashboard.png)

## Run it

Requires Docker with Compose. No API keys, cloud account, or external services.

```sh
docker compose up --build
```

Open [localhost:3000](http://localhost:3000). The API and dashboard share the same local address. The database is not published to the host.

| Try this | What you should see |
| --- | --- |
| **Duplicate delivery** | Two simultaneous submissions resolve to the same job. The UI shows one creation and one replay. |
| **Worker crash** | The worker process exits after claiming the job. Compose restarts it, the eight-second lease expires, and another attempt finishes the job. The first attempt remains visible as expired. |
| **Manual recovery** | The worker fails three times in cycle one. Click **Retry job** to start cycle two, which succeeds. All previous attempts stay visible. |

Stop with `docker compose down`. The demo stores sample jobs between restarts; `docker compose down -v` also deletes its database volume.

## Design

```text
React dashboard -> Express API -> PostgreSQL <- polling worker
                                  jobs + attempt history
```

- **Duplicate submissions:** a unique request key makes concurrent inserts safe. Replaying the key with a different payload yields HTTP 409 instead of silently reusing the wrong job.
- **Claims:** a short transaction selects a runnable row with `FOR UPDATE SKIP LOCKED`, sets an expiring lease and a fresh claim token, and records the attempt. Processing happens outside the transaction.
- **Fencing:** completion updates the job and attempt in one transaction, only while the current token and lease are valid. A slow worker cannot overwrite the result after another worker has taken over.
- **Recovery:** errors use increasing retry delays; expired leases also count toward the budget. Manual retry starts a new cycle on the same job without deleting old attempts.

**Why PostgreSQL?** Job state, results, and attempt history fit in one transactional store, with no second service to reconcile. The tradeoffs are polling, write amplification, and contention with unrelated traffic if the database is shared. At higher throughput or across regions, I'd measure queue age and lock contention before choosing a broker. A broker would not remove the need for idempotent side effects.

This is a local engineering demo with no authentication, unbounded historical storage, and a fixed lease for short tasks. Before running arbitrary workloads, add job timeouts and lease renewal. Do not expose this unauthenticated API to the internet. This design does not guarantee exactly-once execution or exactly-once writes to external systems.

## Tests

GitHub Actions uses Node 24 and PostgreSQL 17. To run locally with a disposable Postgres database named `runqueue_test`:

```sh
npm ci
TEST_DATABASE_URL=postgres://USER:PASSWORD@localhost:5432/runqueue_test npm run check
```

Tests truncate their test tables and reject a non-test database name. They cover concurrent request replay, concurrent claims, crash recovery, stale-worker fencing, manual retry, and HTTP behavior. Tests move the lease timestamp directly rather than waiting on an eight-second clock.

## Code map

- `src/queue.ts`: transaction boundaries and state transitions
- `src/schema.sql`: persisted jobs and attempt history
- `src/api.ts`, `src/worker.ts`: web interface and worker loop
- `web/`: React dashboard
- `test/`: PostgreSQL integration tests
