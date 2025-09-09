import { Hono } from "hono";
import { cors } from "hono/cors";

import { JwtVariables } from "hono/jwt";

import { logger } from "hono/logger";
import { prettyJSON } from "hono/pretty-json";
import realtimeRoute from "./routes/realtime";

type Variables = JwtVariables;
const app = new Hono<{ Variables: Variables }>();

app.use(prettyJSON());
app.use("/api/*", logger());
app.use(cors());

app.basePath("/api").route("/realtime", realtimeRoute);

export default app;
