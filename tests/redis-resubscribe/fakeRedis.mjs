// A tiny fake Redis (RESP) that can mimic "restarted, TCP is up, but SUBSCRIBE is not answered".
import net from "node:net";

const bulk = (s) => `$${Buffer.byteLength(s)}\r\n${s}\r\n`;

function parse(buf) {
  // Returns [commands, rest]. Each command is an array of strings.
  const cmds = [];
  let i = 0;
  while (i < buf.length) {
    if (buf[i] !== 0x2a) break; // '*'
    const eol = buf.indexOf("\r\n", i);
    if (eol < 0) break;
    const n = Number(buf.toString("utf8", i + 1, eol));
    let p = eol + 2;
    const parts = [];
    let ok = true;
    for (let k = 0; k < n; k++) {
      const e2 = buf.indexOf("\r\n", p);
      if (e2 < 0 || buf[p] !== 0x24) { ok = false; break; }
      const len = Number(buf.toString("utf8", p + 1, e2));
      if (buf.length < e2 + 2 + len + 2) { ok = false; break; }
      parts.push(buf.toString("utf8", e2 + 2, e2 + 2 + len));
      p = e2 + 2 + len + 2;
    }
    if (!ok) break;
    cmds.push(parts);
    i = p;
  }
  return [cmds, buf.subarray(i)];
}

/**
 * mode "normal"          : answers everything.
 * mode "ignore-subscribe": answers everything except SUBSCRIBE (never replies).
 */
export function startFakeRedis() {
  const state = { mode: "normal", sockets: new Set(), subscribers: new Map(), subscribeCount: 0 };
  const server = net.createServer((sock) => {
    state.sockets.add(sock);
    let buf = Buffer.alloc(0);
    sock.on("close", () => {
      state.sockets.delete(sock);
      state.subscribers.delete(sock);
    });
    sock.on("error", () => {});
    sock.on("data", (d) => {
      const [cmds, rest] = parse(Buffer.concat([buf, d]));
      buf = rest;
      for (const [name, ...args] of cmds) {
        const cmd = name.toUpperCase();
        if (cmd === "SUBSCRIBE") {
          state.subscribeCount++;
          if (state.mode === "ignore-subscribe") continue;
          args.forEach((ch, idx) => {
            state.subscribers.set(sock, [...(state.subscribers.get(sock) ?? []), ch]);
            sock.write(`*3\r\n${bulk("subscribe")}${bulk(ch)}:${idx + 1}\r\n`);
          });
        } else if (cmd === "INFO") {
          sock.write(bulk("# Server\r\nredis_version:7.0.0\r\nloading:0\r\n"));
        } else if (cmd === "PING") {
          sock.write("+PONG\r\n");
        } else {
          sock.write("+OK\r\n");
        }
      }
    });
  });
  return new Promise((resolve) =>
    server.listen(0, "127.0.0.1", () =>
      resolve({
        port: server.address().port,
        state,
        /** Drop every connection, like a Redis restart. */
        dropConnections: () => state.sockets.forEach((s) => s.destroy()),
        publish: (channel, message) => {
          for (const [sock, chans] of state.subscribers) {
            if (chans.includes(channel)) sock.write(`*3\r\n${bulk("message")}${bulk(channel)}${bulk(message)}`);
          }
        },
        close: () => {
          state.sockets.forEach((s) => s.destroy());
          server.close();
        },
      })
    )
  );
}
