// Runs the gateway's real Redis subscription path against REDIS_URL and reports what happens.
// Kept in its own process because the bug it guards against kills the whole process.
import http from "node:http";

const { initWebSocketServer } = await import("../../src/config/websocket.ts");
const { subRedis } = await import("../../src/config/redis.ts");

initWebSocketServer(http.createServer());
subRedis.on("message", (channel, message) => console.log(`GOT_MESSAGE ${channel} ${message}`));
console.log("CHILD_READY");
// Keep the process running until the parent kills it.
setInterval(() => {}, 60_000);
