import express from "express";
import type { ErrorRequestHandler } from "express";
import { fileURLToPath } from "node:url";
import { KeyConflict, parsePayload, Queue } from "./queue.ts";

const uuid = /^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/i;
export function createApp(queue: Queue) {
  const app = express();
  app.disable("x-powered-by");
  app.use("/api", (_req, res, next) => { res.set("Cache-Control", "no-store"); next(); });
  app.use(express.json({limit:"16kb"}));
  app.get("/healthz", (_req, res) => res.json({ok:true}));
  app.get("/api/jobs", async (_req, res) => res.json(await queue.list()));
  app.post("/api/jobs", async (req, res) => {
    const key = req.get("Idempotency-Key") ?? "";
    const payload = parsePayload(req.body);
    if (!/^[\w.:-]{1,128}$/.test(key) || !payload) {
      res.status(400).json({error:"Provide an idempotency key and 1–2,000 characters of text with a valid demo scenario."}); return;
    }
    const result = await queue.submit(key,payload);
    res.location("/api/jobs/"+result.job.id).status(result.replayed ? 200 : 201).json(result);
  });
  app.get("/api/jobs/:id", async (req, res) => {
    const data = uuid.test(req.params.id) ? await queue.details(req.params.id) : null;
    if (!data) { res.status(404).json({error:"Job not found."}); return; }
    res.json(data);
  });
  app.post("/api/jobs/:id/retry", async (req, res) => {
    const data = uuid.test(req.params.id) ? await queue.retry(req.params.id) : null;
    if (!data) { res.status(409).json({error:"Only a failed job can be retried."}); return; }
    res.json(data);
  });
  app.use("/api", (_req,res) => res.status(404).json({error:"Not found."}));
  app.use(express.static(fileURLToPath(new URL("../dist/",import.meta.url))));
  const handleError: ErrorRequestHandler = (error,_req,res,_next) => {
    if (error instanceof KeyConflict) { res.status(409).json({error:error.message}); return; }
    if (error.status === 400 || error.status === 413) { res.status(error.status).json({error:"Invalid or oversized JSON body."}); return; }
    console.error(error);
    res.status(500).json({error:"The server could not complete that request."});
  };
  app.use(handleError);
  return app;
}
