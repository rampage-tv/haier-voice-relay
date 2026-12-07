import http from "node:http";
import WebSocket, { WebSocketServer } from "ws";

const port = Number(process.env.PORT || 3000);
const upstreamHttp = (process.env.UPSTREAM_HTTP || "https://haier-voice.haier-skylloq-tv.workers.dev").replace(/\/$/, "");
const upstreamWs = (process.env.UPSTREAM_WS || "wss://haier-voice.haier-skylloq-tv.workers.dev").replace(/\/$/, "");
const keepaliveMs = Math.max(100, Number(process.env.KEEPALIVE_MS || 60000));
const maxBodyBytes = 64 * 1024;

function readBody(request) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let size = 0;
    request.on("data", chunk => {
      size += chunk.length;
      if (size > maxBodyBytes) {
        reject(new Error("Body too large"));
        request.destroy();
        return;
      }
      chunks.push(chunk);
    });
    request.on("end", () => resolve(Buffer.concat(chunks)));
    request.on("error", reject);
  });
}

async function proxyHttp(request, response) {
  try {
    const url = new URL(request.url, "http://localhost");
    const body = ["GET", "HEAD"].includes(request.method) ? undefined : await readBody(request);
    const headers = {};
    for (const name of ["accept", "authorization", "content-type", "user-agent"]) {
      if (request.headers[name]) headers[name] = request.headers[name];
    }
    const upstream = await fetch(`${upstreamHttp}${url.pathname}${url.search}`, {
      method: request.method,
      headers,
      body,
      redirect: "manual",
      signal: AbortSignal.timeout(12000)
    });
    const responseHeaders = {};
    upstream.headers.forEach((value, name) => {
      if (!["connection", "content-encoding", "content-length", "transfer-encoding"].includes(name.toLowerCase())) {
        responseHeaders[name] = value;
      }
    });
    response.writeHead(upstream.status, responseHeaders);
    if (request.method === "HEAD") response.end();
    else response.end(Buffer.from(await upstream.arrayBuffer()));
  } catch {
    if (!response.headersSent) response.writeHead(502, { "Content-Type": "application/json; charset=utf-8", "Cache-Control": "no-store" });
    response.end(JSON.stringify({ ok: false, error: "upstream_unavailable" }));
  }
}

const server = http.createServer(proxyHttp);
const clients = new WebSocketServer({ noServer: true, maxPayload: maxBodyBytes });

server.on("upgrade", (request, socket, head) => {
  let url;
  try {
    url = new URL(request.url, "http://localhost");
  } catch {
    socket.destroy();
    return;
  }
  if (url.pathname !== "/ws/device") {
    socket.write("HTTP/1.1 404 Not Found\r\nConnection: close\r\n\r\n");
    socket.destroy();
    return;
  }

  const headers = {};
  for (const name of ["authorization", "x-device-name", "x-device-model"]) {
    if (request.headers[name]) headers[name] = request.headers[name];
  }
  const upstream = new WebSocket(`${upstreamWs}${url.pathname}${url.search}`, {
    headers,
    handshakeTimeout: 12000,
    maxPayload: maxBodyBytes
  });
  let television;
  let keepalive;

  const closeBoth = (code = 1011, reason = "Relay closed") => {
    clearInterval(keepalive);
    if (television?.readyState === WebSocket.OPEN) television.close(code, reason);
    if (upstream.readyState === WebSocket.OPEN) upstream.close(code, reason);
  };

  upstream.once("open", () => {
    clients.handleUpgrade(request, socket, head, client => {
      television = client;
      client.on("message", (data, binary) => {
        if (upstream.readyState === WebSocket.OPEN) upstream.send(data, { binary });
      });
      client.on("close", () => closeBoth(1000, "Television disconnected"));
      client.on("error", () => closeBoth());
      upstream.on("message", (data, binary) => {
        if (client.readyState === WebSocket.OPEN) client.send(data, { binary });
      });
      keepalive = setInterval(() => {
        if (client.readyState === WebSocket.OPEN) {
          client.send(JSON.stringify({ type: "ping", timestamp: Date.now() }));
        }
      }, keepaliveMs);
    });
  });
  upstream.on("close", () => closeBoth(1000, "Upstream disconnected"));
  upstream.on("error", () => {
    if (television) closeBoth();
    else socket.destroy();
  });
  upstream.once("unexpected-response", (_request, response) => {
    socket.write(`HTTP/1.1 ${response.statusCode || 502} ${response.statusMessage || "Bad Gateway"}\r\nConnection: close\r\n\r\n`);
    socket.destroy();
  });
});

server.listen(port, "0.0.0.0", () => {
  console.log(`Haier Voice relay listening on port ${port}`);
});

function shutdown() {
  clearInterval(shutdown.timer);
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 5000).unref();
}
process.on("SIGTERM", shutdown);
process.on("SIGINT", shutdown);
