import { setTimeout as sleep } from "node:timers/promises";
import { Queue, processDocument } from "./queue.ts";
const db = process.env.DATABASE_URL;
if (!db) throw new Error("DATABASE_URL is required.");
const queue = new Queue(db);
await queue.migrate();
let stopping = false;
for (const signal of ["SIGTERM","SIGINT"] as const) process.once(signal, () => { stopping = true; });
try {
  while (!stopping) {
    const job = await queue.claim();
    if (!job) { await sleep(350); continue; }
    console.log("Claimed",job.id,"cycle",job.cycle,"attempt",job.attempts);
    await sleep(850);
    if (job.payload.scenario === "crash" && job.cycle === 1 && job.attempts === 1) {
      console.log("Demo: exiting before writing an outcome; a restarted worker will recover the lease.");
      process.exit(70);
    }
    if (job.payload.scenario === "fail" && job.cycle === 1) {
      await queue.finish(job,{error:"Demo: temporary processor failure"});
    } else {
      await queue.finish(job,{result:processDocument(job.payload.text)});
    }
  }
} finally { await queue.close(); }
