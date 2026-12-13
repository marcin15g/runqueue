import { createApp } from "./api.ts";
import { Queue } from "./queue.ts";
const db = process.env.DATABASE_URL;
if (!db) throw new Error("DATABASE_URL is required.");
const queue = new Queue(db);
await queue.migrate();
const port = Number(process.env.PORT ?? 3000);
const server = createApp(queue).listen(port, () => console.log("RunQueue listening on port", port));
for (const signal of ["SIGTERM","SIGINT"] as const) {
  process.once(signal, () => server.close(() => void queue.close()));
}
