import { after, before, test } from "node:test";
import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import http from "node:http";
import path from "node:path";
import { fileURLToPath } from "node:url";
import WebSocket, { WebSocketServer } from "ws";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const base = "http://127.0.0.1:8790";
const upstreamBase = "http://127.0.0.1:8791";
const token = "test-device-token-0123456789abcdef0123456789abcdef";
let relay;
let upstream;
let upstreamWss;
let output = "";
let receivedPong = false;

before(async () => {
  upstream = http.createServer((request, response) => {
    if (request.url.startsWith("/redirect")) {
      response.writeHead(302, { Location: "https://social.yandex.net/broker/redirect?code=test" });
      response.end();
      return;
    }
    if (request.url.startsWith("/echo") && request.method === "POST") {
      let body = "";
      request.on("data", chunk => { body += chunk; });
      request.on("end", () => {
        response.writeHead(200, { "Content-Type": "application/json" });
        response.end(JSON.stringify({ authorization: request.headers.authorization, body }));
      });
      return;
    }
    response.writeHead(200, { "Content-Type": "application/json" });
    response.end(JSON.stringify({ ok: true, service: "upstream" }));
  });
  upstreamWss = new WebSocketServer({ noServer: true });
  upstream.on("upgrade", (request, socket, head) => {
    if (request.headers.authorization !== `Bearer ${token}`) {
      socket.write("HTTP/1.1 401 Unauthorized\r\nConnection: close\r\n\r\n");
      socket.destroy();
      return;
    }
    upstreamWss.handleUpgrade(request, socket, head, client => {
      client.on("message", raw => {
        const message = JSON.parse(raw.toString());
        if (message.type === "pong") receivedPong = true;
        if (message.type === "test_request") client.send(JSON.stringify({ type: "test_response" }));
      });
    });
  });
  await new Promise(resolve => upstream.listen(8791, "127.0.0.1", resolve));
  relay = spawn(process.execPath, [path.join(root, "src", "server.js")], {
    cwd: root,
    env: {
      ...process.env,
      PORT: "8790",
      UPSTREAM_HTTP: upstreamBase,
      UPSTREAM_WS: upstreamBase.replace("http", "ws"),
      KEEPALIVE_MS: "100"
    },
    stdio: ["ignore", "pipe", "pipe"]
  });
  relay.stdout.on("data", chunk => { output += chunk.toString(); });
  relay.stderr.on("data", chunk => { output += chunk.toString(); });
  const deadline = Date.now() + 10000;
  while (Date.now() < deadline) {
    try {
      if ((await fetch(`${base}/api/health`)).ok) return;
    } catch {}
    await new Promise(resolve => setTimeout(resolve, 100));
  }
  throw new Error(`Relay did not start:\n${output}`);
});

after(async () => {
  if (relay?.pid) {
    if (process.platform === "win32") spawnSync("taskkill", ["/pid", String(relay.pid), "/T", "/F"], { stdio: "ignore" });
    else relay.kill("SIGTERM");
  }
  upstreamWss?.close();
  if (upstream) await new Promise(resolve => upstream.close(resolve));
});

test("Render relay acceptance", async t => {
  await t.test("HTTP health is proxied", async () => {
    const response = await fetch(`${base}/api/health`);
    assert.equal(response.status, 200);
    assert.deepEqual(await response.json(), { ok: true, service: "upstream" });
  });

  await t.test("OAuth redirects are returned without following them", async () => {
    const response = await fetch(`${base}/oauth/authorize`, { redirect: "manual" });
    assert.equal(response.status, 200);
    const redirect = await fetch(`${base}/redirect`, { redirect: "manual" });
    assert.equal(redirect.status, 302);
    assert.equal(redirect.headers.get("location"), "https://social.yandex.net/broker/redirect?code=test");
  });

  await t.test("POST body and Authorization survive proxying", async () => {
    const response = await fetch(`${base}/echo`, {
      method: "POST",
      headers: { Authorization: "Bearer access-test", "Content-Type": "application/json" },
      body: JSON.stringify({ command: "пинг" })
    });
    const data = await response.json();
    assert.equal(data.authorization, "Bearer access-test");
    assert.deepEqual(JSON.parse(data.body), { command: "пинг" });
  });

  await t.test("WebSocket rejects a wrong token", async () => {
    const socket = new WebSocket(`${base.replace("http", "ws")}/ws/device`, { headers: { Authorization: "Bearer wrong" } });
    const status = await new Promise(resolve => {
      socket.on("unexpected-response", (_request, response) => resolve(response.statusCode));
      socket.on("open", () => resolve(101));
      socket.on("error", () => {});
    });
    assert.equal(status, 401);
  });

  await t.test("WebSocket relays traffic and application keepalive", async () => {
    const socket = new WebSocket(`${base.replace("http", "ws")}/ws/device`, { headers: { Authorization: `Bearer ${token}` } });
    socket.on("message", raw => {
      const message = JSON.parse(raw.toString());
      if (message.type === "ping") socket.send(JSON.stringify({ type: "pong", timestamp: Date.now() }));
    });
    await new Promise((resolve, reject) => {
      socket.once("open", resolve);
      socket.once("error", reject);
    });
    socket.send(JSON.stringify({ type: "test_request" }));
    const response = await new Promise(resolve => {
      socket.on("message", raw => {
        if (JSON.parse(raw.toString()).type === "test_response") resolve(true);
      });
    });
    assert.equal(response, true);
    const deadline = Date.now() + 2000;
    while (!receivedPong && Date.now() < deadline) await new Promise(resolve => setTimeout(resolve, 20));
    assert.equal(receivedPong, true);
    socket.close();
  });
});
