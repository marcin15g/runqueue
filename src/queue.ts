import { createHash, randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import pg from "pg";
import type { PoolClient } from "pg";

export type Scenario = "normal" | "crash" | "fail";
export type Payload = { text: string; scenario: Scenario };
export type Claim = { id: string; payload: Payload; cycle: number; attempts: number; claim_token: string };
export type Result = { characters: number; words: number; checksum: string };
export type Job = { id: string; idempotency_key: string; payload: Payload; state: "queued"|"running"|"succeeded"|"failed"; cycle: number; attempts: number; max_attempts: number; result: Result | null; created_at: string; updated_at: string };
export type Attempt = { cycle: number; attempt: number; state: "running"|"succeeded"|"failed"|"expired"; started_at: string; ended_at: string|null; detail: string|null };
export class KeyConflict extends Error {}

const fields = "id,idempotency_key,payload,state,cycle,attempts,max_attempts,result,created_at,updated_at";
const hash = (value: string) => createHash("sha256").update(value).digest("hex");
export function processDocument(text: string): Result {
  return { characters: [...text].length, words: text.trim().split(/\s+/u).filter(Boolean).length, checksum: hash(text) };
}
export function parsePayload(body: unknown): Payload | null {
  if (!body || typeof body !== "object") return null;
  const { text, scenario } = body as Partial<Payload>;
  if (typeof text !== "string" || !text.trim() || text.length > 2000) return null;
  if (scenario !== "normal" && scenario !== "crash" && scenario !== "fail") return null;
  return { text, scenario };
}

export class Queue {
  private pool: pg.Pool;
  constructor(connectionString: string) { this.pool = new pg.Pool({ connectionString }); }
  close() { return this.pool.end(); }
  private async transaction<T>(fn: (db: PoolClient) => Promise<T>): Promise<T> {
    const db = await this.pool.connect();
    try {
      await db.query("BEGIN");
      const result = await fn(db);
      await db.query("COMMIT");
      return result;
    } catch (error) {
      await db.query("ROLLBACK");
      throw error;
    } finally { db.release(); }
  }
  async migrate() {
    const sql = await readFile(new URL("./schema.sql", import.meta.url), "utf8");
    await this.transaction(async db => {
      await db.query("SELECT pg_advisory_xact_lock(82131709)");
      await db.query(sql);
    });
  }
  async submit(key: string, input: Payload) {
    const payload = JSON.stringify({ text: input.text, scenario: input.scenario });
    const digest = hash(payload);
    return this.transaction(async db => {
      const insert = await db.query<Job>(
        "INSERT INTO jobs(id,idempotency_key,payload_hash,payload) VALUES ($1,$2,$3,$4) ON CONFLICT (idempotency_key) DO NOTHING RETURNING "+fields,
        [randomUUID(), key, digest, payload]
      );
      if (insert.rows[0]) return { job: insert.rows[0], replayed: false };
      const { rows } = await db.query<Job & {payload_hash:string}>("SELECT "+fields+",payload_hash FROM jobs WHERE idempotency_key=$1", [key]);
      const row = rows[0];
      if (!row || row.payload_hash !== digest) throw new KeyConflict("That key already belongs to a different request.");
      const { payload_hash: _, ...job } = row;
      return {job, replayed: true};
    });
  }
  async list() { return (await this.pool.query<Job>("SELECT "+fields+" FROM jobs ORDER BY created_at DESC,id LIMIT 50")).rows; }
  async details(id: string) {
    return this.transaction(async db => {
      await db.query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY");
      const {rows:[job]} = await db.query<Job>("SELECT "+fields+" FROM jobs WHERE id=$1",[id]);
      if (!job) return null;
      const {rows: history} = await db.query<Attempt>(
        "SELECT cycle,attempt,state,started_at,ended_at,detail FROM job_attempts WHERE job_id=$1 ORDER BY cycle DESC,attempt DESC LIMIT 100",[id]
      );
      return {job, history};
    });
  }
  async retry(id: string) {
    const { rows } = await this.pool.query<Job>(
      "UPDATE jobs SET state='queued',cycle=cycle+1,attempts=0,run_after=clock_timestamp(),updated_at=clock_timestamp() WHERE id=$1 AND state='failed' RETURNING "+fields,[id]
    );
    return rows[0] ?? null;
  }
  async claim(leaseMs = 8000): Promise<Claim | null> {
    return this.transaction(async db => {
      await db.query(`
        WITH expired AS (
          SELECT id FROM jobs WHERE state='running' AND lease_until <= clock_timestamp()
          ORDER BY lease_until,id LIMIT 100 FOR UPDATE SKIP LOCKED
        ), recovered AS (
          UPDATE jobs j SET state=CASE WHEN attempts >= max_attempts THEN 'failed' ELSE 'queued' END,
            claim_token=NULL,lease_until=NULL,run_after=clock_timestamp(),updated_at=clock_timestamp()
          FROM expired WHERE j.id=expired.id RETURNING j.id,j.cycle,j.attempts
        )
        UPDATE job_attempts a SET state='expired',ended_at=clock_timestamp(),detail='Worker lease expired'
        FROM recovered r WHERE a.job_id=r.id AND a.cycle=r.cycle AND a.attempt=r.attempts`);
      const { rows:[claim] } = await db.query<Claim>(`
        WITH ready AS (
          SELECT id FROM jobs WHERE state='queued' AND run_after <= clock_timestamp()
          ORDER BY run_after,created_at,id LIMIT 1 FOR UPDATE SKIP LOCKED
        )
        UPDATE jobs j SET state='running',attempts=attempts+1,claim_token=$1,
          lease_until=clock_timestamp()+($2::integer * interval '1 millisecond'), updated_at=clock_timestamp()
        FROM ready WHERE j.id=ready.id
        RETURNING j.id,j.payload,j.cycle,j.attempts,j.claim_token`,[randomUUID(),leaseMs]);
      if (!claim) return null;
      await db.query("INSERT INTO job_attempts(job_id,cycle,attempt,state) VALUES($1,$2,$3,'running')",[claim.id,claim.cycle,claim.attempts]);
      return claim;
    });
  }
  async finish(claim: Claim, outcome: { result: Result } | { error: string }, backoffMs = 500 * 2 ** (claim.attempts - 1)) {
    return this.transaction(async db => {
      const success = "result" in outcome;
      const {rowCount} = await db.query(`
        UPDATE jobs SET state=CASE WHEN $3::boolean THEN 'succeeded' WHEN attempts >= max_attempts THEN 'failed' ELSE 'queued' END,
          result=$4,claim_token=NULL,lease_until=NULL,
          run_after=clock_timestamp()+($5::integer * interval '1 millisecond'),updated_at=clock_timestamp()
        WHERE id=$1 AND claim_token=$2 AND state='running' AND lease_until > clock_timestamp()
      `,[claim.id,claim.claim_token,success,success ? JSON.stringify(outcome.result) : null,success ? 0 : backoffMs]);
      if (!rowCount) return false;
      await db.query("UPDATE job_attempts SET state=$4, detail=$5, ended_at=clock_timestamp() WHERE job_id=$1 AND cycle=$2 AND attempt=$3",
        [claim.id,claim.cycle,claim.attempts,success ? "succeeded" : "failed",success ? null : outcome.error]);
      return true;
    });
  }
}
