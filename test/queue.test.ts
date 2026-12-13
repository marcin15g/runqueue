import assert from "node:assert/strict";
import { after, before, beforeEach, test } from "node:test";
import { once } from "node:events";
import pg from "pg";
import { Queue, KeyConflict, processDocument } from "../src/queue.ts";
import { createApp } from "../src/api.ts";

const url = process.env.TEST_DATABASE_URL;
if (!url || !new URL(url).pathname.endsWith("_test")) {
  throw new Error("Set TEST_DATABASE_URL to a disposable database whose name ends with _test.");
}
const queue = new Queue(url);
const admin = new pg.Pool({connectionString:url});
const payload = {text:"Good work takes good tests.", scenario:"normal"} as const;
const result = processDocument(payload.text);
async function expire(id:string) {
  await admin.query("UPDATE jobs SET lease_until=clock_timestamp()-interval '1 second' WHERE id=$1",[id]);
}
before(() => queue.migrate());
beforeEach(() => admin.query("TRUNCATE jobs,job_attempts"));
after(async () => { await Promise.all([queue.close(),admin.end()]); });

test("concurrent duplicate submissions return one job and reject a changed payload", async () => {
  const replays = await Promise.all(Array.from({length:8},() => queue.submit("delivery:1",payload)));
  assert.equal(new Set(replays.map(x=>x.job.id)).size,1);
  assert.equal(replays.filter(x=>!x.replayed).length,1);
  assert.equal((await queue.list()).length,1);
  await assert.rejects(queue.submit("delivery:1",{...payload,text:"changed"}),KeyConflict);
});
test("concurrent workers cannot claim the same available job", async () => {
  const {job} = await queue.submit("job:1",payload);
  const claims = (await Promise.all(Array.from({length:4},()=>queue.claim()))).filter(x=>x!==null);
  assert.equal(claims.length,1);
  assert.equal(claims[0].id,job.id);
});
test("expired lease can be reclaimed and produces one committed result", async () => {
  const {job} = await queue.submit("crash:1",payload);
  const first = await queue.claim();
  assert.ok(first); await expire(first.id);
  const second = await queue.claim();
  assert.ok(second);
  assert.equal(second.id,job.id);
  assert.notEqual(first.claim_token,second.claim_token);
  assert.equal(await queue.finish(second,{result}),true);
  const info = await queue.details(job.id);
  assert.deepEqual(info?.job.result,result);
  assert.deepEqual(info?.history.map(a=>a.state),["succeeded","expired"]);
});
test("stale worker cannot commit before or after a replacement finishes", async () => {
  const {job} = await queue.submit("fence:1",payload);
  const first = await queue.claim();
  assert.ok(first); await expire(job.id);
  assert.equal(await queue.finish(first,{result:{...result,words:0}}),false);
  const second = await queue.claim();
  assert.ok(second);
  assert.equal(await queue.finish(first,{result:{...result,words:0}}),false);
  assert.equal(await queue.finish(second,{result}),true);
  assert.equal(await queue.finish(first,{result:{...result,words:0}}),false);
  assert.deepEqual((await queue.details(job.id))?.job.result,result);
});
test("retry budget applies to errors and expired leases; manual retry retains prior history", async () => {
  const {job} = await queue.submit("budget:1",payload);
  for (let i=1;i<=2;i++) {
    const claim=await queue.claim(); assert.ok(claim);
    assert.equal(claim.attempts,i);
    assert.equal(await queue.finish(claim,{error:"temporary"},0),true);
  }
  const last=await queue.claim(); assert.ok(last); await expire(job.id);
  assert.equal(await queue.claim(),null);
  const failed=await queue.details(job.id);
  assert.equal(failed?.job.state,"failed");
  assert.deepEqual(failed?.history.map(a=>a.state),["expired","failed","failed"]);
  const retries=await Promise.all([queue.retry(job.id),queue.retry(job.id)]);
  assert.equal(retries.filter(Boolean).length,1);
  assert.equal(retries.find(Boolean)?.cycle,2);
  const next=await queue.claim(); assert.ok(next);
  assert.equal(next.cycle,2); assert.equal(next.attempts,1);
  assert.equal(await queue.finish(next,{result}),true);
  assert.deepEqual((await queue.details(job.id))?.history.map(a=>a.cycle),[2,1,1,1]);
});
test("HTTP entry point returns 201/200 for create/replay and 409 for conflicting keys", async () => {
  const server=createApp(queue).listen(0,"127.0.0.1");
  try {
    await once(server,"listening");
    const addr=server.address(); assert.ok(addr && typeof addr==="object");
    const url="http://127.0.0.1:"+addr.port;
    const init={method:"POST",headers:{"Content-Type":"application/json","Idempotency-Key":"api:1"}};
    const post=(body:unknown)=>fetch(url+"/api/jobs",{...init,body:JSON.stringify(body)});
    const first=await post(payload); assert.equal(first.status,201);
    const location=first.headers.get("location"); assert.ok(location);
    const firstData=await first.json();
    const again=await post(payload); assert.equal(again.status,200);
    assert.equal((await again.json()).job.id,firstData.job.id);
    assert.equal((await post({...payload,text:"other"})).status,409);
    assert.equal((await post({...payload,scenario:"unknown"})).status,400);
    assert.equal((await fetch(url+location+"/retry",{method:"POST"})).status,409);
    assert.equal((await (await fetch(url+location)).json()).job.id,firstData.job.id);
  } finally { await new Promise<void>((resolve,reject)=>server.close(e=>e?reject(e):resolve())); }
});
