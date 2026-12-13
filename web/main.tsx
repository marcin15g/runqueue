import { useEffect, useRef, useState } from "react";
import { createRoot } from "react-dom/client";
import type { Attempt, Job, Scenario } from "../src/queue.ts";
import "./style.css";

const demoText = "The same document can be processed more than once. Only one result should be stored.";
const scenarios = [
  { title:"Duplicate delivery", label:"01", scenario:"normal", detail:"Send two identical requests. Both resolve to one job." },
  { title:"Worker crash", label:"02", scenario:"crash", detail:"Stop the worker mid-job. A new worker picks it up after the lease expires." },
  { title:"Manual recovery", label:"03", scenario:"fail", detail:"Use up the retry budget. Then start a new cycle from the job detail." },
] as const;
type Detail = {job:Job; history:Attempt[]};
async function request<T>(path:string, init?:RequestInit):Promise<T> {
  const res = await fetch(path,init);
  if (!res.ok) {
    const data = await res.json().catch(() => null);
    throw new Error(data?.error ?? "Request failed ("+res.status+").");
  }
  return res.json() as Promise<T>;
}
function sendJob(key:string,scenario:Scenario) {
  return request<{job:Job;replayed:boolean}>("/api/jobs",{method:"POST",
    headers:{"Content-Type":"application/json","Idempotency-Key":key},
    body:JSON.stringify({text:demoText,scenario})});
}
const time = (d:string) => new Date(d).toLocaleTimeString([], {hour:"2-digit",minute:"2-digit",second:"2-digit"});
function Status({state}:{state:string}) { return <span className={"pill "+state}>{state}</span>; }
function App() {
  const [jobs,setJobs] = useState<Job[]>([]);
  const [selected,setSelected] = useState<string|null>(null);
  const [detail,setDetail] = useState<Detail|null>(null);
  const [online,setOnline] = useState(false);
  const [ready,setReady] = useState(false);
  const [busy,setBusy] = useState(false);
  const [notice,setNotice] = useState("");
  const [error,setError] = useState("");
  const generation = useRef(0);

  useEffect(() => {
    let dispose = false;
    let timer:ReturnType<typeof setTimeout>;
    async function poll() {
      const current = generation.current;
      try {
        const [rows, active] = await Promise.all([request<Job[]>("/api/jobs"),
          selected ? request<Detail>("/api/jobs/"+selected) : Promise.resolve(null)]);
        if (!dispose && current === generation.current) {
          setJobs(rows); setDetail(active); setOnline(true); setReady(true);
        }
      } catch {
        if (!dispose && current === generation.current) { setOnline(false); setReady(true); }
      } finally { if (!dispose) timer = setTimeout(poll, 750); }
    }
    void poll();
    return () => { dispose=true; clearTimeout(timer); };
  },[selected]);

  async function run(scenario:Scenario) {
    setBusy(true); setError(""); setNotice("");
    try {
      const key = crypto.randomUUID();
      const outputs = await Promise.all(scenario === "normal" ? [sendJob(key,scenario),sendJob(key,scenario)] : [sendJob(key,scenario)]);
      const id = outputs[0].job.id;
      const report = scenario === "normal"
        ? outputs.every(x => x.job.id===id) && outputs.filter(x => x.replayed).length===1
          ? "Two requests accepted. One job created; one replayed." : "Unexpected duplicate response. Check the job list."
        : scenario === "crash" ? "Crash demo submitted. Watch the attempt history for an expired lease." : "Failure demo submitted. Retry becomes available after three failed attempts.";
      setNotice(report);
      const next = await request<Detail>("/api/jobs/"+id);
      setSelected(id); setDetail(next);
    } catch (e) { setError(e instanceof Error ? e.message : "Something went wrong."); }
    finally { setBusy(false); }
  }
  async function retry(id:string) {
    generation.current++;
    setBusy(true); setError(""); setNotice("");
    try {
      await request("/api/jobs/"+id+"/retry",{method:"POST"});
      setDetail(await request<Detail>("/api/jobs/"+id));
      setNotice("Retry queued. Previous attempts are still visible.");
    } catch (e) { setError(e instanceof Error ? e.message : "Could not retry job."); }
    finally { setBusy(false); }
  }
  const active = selected === detail?.job.id ? detail : null;
  return <main>
    <header className="top"><div className="brand"><span className="logo" aria-hidden="true">▰</span> RunQueue</div>
      <span className={"connection "+(online?"up":"")}><i/>{!ready?"Connecting":online?"API connected":"API unavailable"}</span>
    </header>
    <section className="hero"><p className="eyebrow">TYPESCRIPT · POSTGRESQL · REACT</p>
      <h1>Background jobs,<br/><em>with receipts.</em></h1>
      <p className="intro">A working demo of what happens when requests repeat, workers go away, and retries run out.</p>
    </section>
    <section aria-labelledby="scenario-heading">
      <div className="section-head"><h2 id="scenario-heading">Try a failure mode</h2><span>USES SAMPLE TEXT</span></div>
      <div className="scenarios">{scenarios.map(x=><button type="button" className="scenario" key={x.label} disabled={busy || !online} onClick={()=>void run(x.scenario)}>
        <span className="index">{x.label} <span aria-hidden="true">↗</span></span><strong>{x.title}</strong><span>{x.detail}</span>
      </button>)}</div>
      <p className={error?"feedback error":"feedback"} role={error?"alert":"status"}>{error||notice||"Choose a scenario to add a job to the queue."}</p>
    </section>
    <section className="workspace" aria-label="Queue inspector">
      <section className="panel" aria-labelledby="recent"><div className="panel-head"><h2 id="recent">Recent jobs</h2><span>{jobs.length} shown</span></div>
      {!jobs.length ? <p className="empty">No jobs yet. Run a scenario to see it here.</p> :
        <ul className="jobs">{jobs.map(job=><li key={job.id}><button type="button" className="job" aria-pressed={selected===job.id} disabled={busy} onClick={()=>{setNotice("");setError("");setSelected(job.id)}}>
          <span><strong>{scenarios.find(s=>s.scenario===job.payload.scenario)?.title}</strong><code>{job.id.slice(0,8)} · {time(job.created_at)}</code></span><Status state={job.state}/>
        </button></li>)}</ul>}</section>
      <section className="panel" aria-labelledby="inspect"><div className="panel-head"><h2 id="inspect">Attempt history</h2>{active && <Status state={active.job.state}/>}</div>
      {!active ? <p className="empty">{selected?"Loading job details…":"Select a job to see attempts, lease expiry, and its committed result."}</p> :
        <div className="details">
          <div className="detail-meta"><code>{active.job.id.slice(0,8)}</code><span>Cycle {active.job.cycle} · {active.job.attempts}/{active.job.max_attempts} attempts</span></div>
          {active.job.state==="failed" && <button className="retry" type="button" disabled={busy||!online} onClick={()=>void retry(active.job.id)}>Retry job</button>}
          {active.job.result && <div className="result"><p>Committed result</p><strong>{active.job.result.words} words · {active.job.result.characters} characters</strong><code title={active.job.result.checksum}>SHA-256 {active.job.result.checksum.slice(0,16)}…</code></div>}
          {!active.history.length ? <p className="empty">Waiting for the worker to claim the job.</p> :
          <ol className="history">{active.history.map(a=><li key={a.cycle+":"+a.attempt}><div><strong>Cycle {a.cycle} / Attempt {a.attempt}</strong><Status state={a.state}/></div><code>{time(a.started_at)}{a.ended_at?" → "+time(a.ended_at):""}</code>{a.detail && <p>{a.detail}</p>}</li>)}</ol>}
        </div>}</section>
    </section>
    <footer>LOCAL ENGINEERING DEMO <span>At-least-once execution · one committed result</span></footer>
  </main>;
}
createRoot(document.getElementById("root")!).render(<App/>);
