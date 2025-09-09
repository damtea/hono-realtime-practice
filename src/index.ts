import app from "./app";
import { websocket } from "hono/bun";
export const server = Bun.serve({
  fetch: app.fetch,
  port: 4000,
  websocket,
});
