import { SyncHttpServer } from "./http.ts";

const port = Number(process.env.PORT ?? 8484);
const srv = new SyncHttpServer({ port, staticDir: "demo/kanban/dist" });
await srv.listen();
console.log(`syncd listening on http://localhost:${port}  (kanban demo at /)`);
