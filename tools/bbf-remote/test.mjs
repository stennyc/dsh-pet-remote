// Run with: node --test tools/bbf-remote/test.mjs
import test from "node:test";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import http from "node:http";
import crypto from "node:crypto";
import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

const here = path.dirname(fileURLToPath(import.meta.url));
const asset = path.join(here, "..", "bbf-remote.js");
const fakeCli = path.join(here, "fake-acp-cli.mjs");
const { createWsServer, FrameParser, encodeFrame } = await import(pathToFileURL(asset));

const children = [];
function track(child) { children.push(child); return child; }
const liveSockets = [];
test.after(() => {
  for (const s of liveSockets) { try { if (s.ws.readyState <= 1) s.ws.close(1000, "test over"); } catch { /* gone */ } }
  for (const c of children) { try { c.kill("SIGKILL"); } catch { /* gone */ } }
});
const sleep = ms => new Promise(r => setTimeout(r, ms));

async function startBridge(extraArgs = []) {
  const child = track(spawn(process.execPath, [asset, "acp-bridge", "--command", `${process.execPath} ${fakeCli}`, "--port", "0", "--bind", "127.0.0.1", "--token", "test-token", ...extraArgs]));
  const port = await new Promise((resolve, reject) => {
    let out = "";
    child.stdout.on("data", d => {
      out += d;
      const m = out.match(/listening on 127\.0\.0\.1:(\d+)/);
      if (m) resolve(Number(m[1]));
    });
    child.on("error", reject);
    child.on("exit", code => reject(new Error("bridge exited early (" + code + ")")));
  });
  return { child, port };
}

function openSocket(url) {
  const ws = new WebSocket(url);
  const queue = [];
  const waiters = [];
  const state = { closed: null };
  liveSockets.push({ ws });
  let openResolve;
  const open = new Promise(r => { openResolve = r; });
  ws.onopen = () => openResolve();
  ws.onclose = event => { state.closed = { code: event.code, reason: event.reason }; };
  ws.onmessage = event => {
    const item = JSON.parse(event.data);
    if (waiters.length) waiters.shift()(item); else queue.push(item);
  };
  async function next(timeoutMs = 5000) {
    if (queue.length) return queue.shift();
    return await new Promise((resolve, reject) => {
      const t = setTimeout(() => reject(new Error("timeout waiting for message; closed=" + JSON.stringify(state.closed))), timeoutMs);
      waiters.push(item => { clearTimeout(t); resolve(item); });
    });
  }
  function rpc(id, method, params) { ws.send(JSON.stringify({ jsonrpc: "2.0", id, method, params })); }
  return { ws, state, open, next, rpc, close: (code, reason) => ws.close(code, reason) };
}

function rawUpgrade(port, tokenHeader, expectedStatus) {
  return new Promise((resolve, reject) => {
    const key = crypto.randomBytes(16).toString("base64");
    const raw = http.request({
      host: "127.0.0.1", port, method: "GET", path: "/",
      headers: {
        Connection: "Upgrade", Upgrade: "websocket",
        "Sec-WebSocket-Version": "13", "Sec-WebSocket-Key": key,
        ...(tokenHeader ? { Authorization: "Bearer " + tokenHeader } : {})
      }
    });
    raw.on("upgrade", res => {
      assert.equal(res.statusCode, expectedStatus ?? 101);
      if (expectedStatus === 101) assert.equal(res.headers["sec-websocket-accept"],
        crypto.createHash("sha1").update(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").digest("base64"));
      res.socket.destroy(); resolve();
    });
    raw.on("response", res => {
      assert.equal(res.statusCode, expectedStatus);
      res.resume(); res.on("end", resolve);
    });
    raw.on("error", reject);
    raw.end();
  });
}

test("acp-bridge carries the full ACP v1 exchange (initialize / session/new + notification / prompt / agent exit)", async () => {
  const { port } = await startBridge();
  const c = openSocket(`ws://127.0.0.1:${port}/?token=test-token`);
  await Promise.race([c.open, sleep(5000)]);
  assert.ok(c.state.closed === null, "handshake accepted");

  c.rpc("1", "initialize", { protocolVersion: 1, clientInfo: { name: "bbf-test" } });
  const init = await c.next();
  assert.equal(init.id, "1");
  assert.equal(init.result.protocolVersion, 1);
  assert.equal(init.result.agentInfo.name, "fake-acp");

  c.rpc("2", "session/new", { cwd: ".", mcpServers: [] });
  const session = await c.next();
  assert.equal(session.id, "2");
  assert.equal(session.result.sessionId, "s-fake");
  const note = await c.next(); // agent->client notification
  assert.equal(note.method, "session/update");
  assert.equal(note.params.update.content.text, "hello from fake");

  c.rpc("3", "session/prompt", { sessionId: "s-fake", prompt: [{ type: "text", text: "hi" }] });
  const prompt = await c.next();
  assert.equal(prompt.id, "3");
  assert.equal(prompt.result.stopReason, "end_turn");

  c.rpc("9", "__close", {}); // fake CLI exits 0 -> bridge closes with 1000
  for (let i = 0; i < 100 && c.state.closed === null; i++) await sleep(50);
  assert.equal(c.state.closed?.code, 1000, "clean agent exit maps to close 1000");
  assert.match(c.state.closed.reason, /agent exit 0/);
}, { timeout: 20000 });

test("acp-bridge rejects a wrong token before the 101; Authorization header and query both work", async () => {
  const { port } = await startBridge();
  await rawUpgrade(port, "test-token", 101); // header path upgrades with correct accept
  const bad = openSocket(`ws://127.0.0.1:${port}/?token=wrong`);
  for (let i = 0; i < 100 && bad.state.closed === null; i++) await sleep(50);
  assert.ok(bad.state.closed, "wrong token never upgrades");
  assert.equal(bad.state.closed.code, 1006);
  const good = openSocket(`ws://127.0.0.1:${port}/?token=test-token`);
  await Promise.race([good.open, sleep(5000)]);
  assert.equal(good.state.closed, null, "query token upgrades");
  good.close(1000, "done");
}, { timeout: 20000 });

test("acp-bridge is single-client: a second handshake gets 409", async () => {
  const { port } = await startBridge();
  const first = openSocket(`ws://127.0.0.1:${port}/?token=test-token`);
  await Promise.race([first.open, sleep(5000)]);
  assert.equal(first.state.closed, null);
  await rawUpgrade(port, "test-token", 409);
  first.close(1000, "done");
}, { timeout: 20000 });

test("mcp-shim relays stdio MCP both directions against a fake fish endpoint", async () => {
  const endpoint = createWsServer({
    token: "fish-token",
    allowMultiple: true,
    onConnection: ws => {
      ws.onMessage(line => {
        const msg = JSON.parse(line);
        if (msg.method === "initialize") {
          ws.send(JSON.stringify({ jsonrpc: "2.0", id: msg.id, result: { protocolVersion: "2025-03-26", serverInfo: { name: "fakefish" } } }));
        } else if (msg.method === "ping") {
          ws.send(JSON.stringify({ jsonrpc: "2.0", id: msg.id, result: {} }));
          // server->client MCP notification must flow back through the shim to the agent's stdio:
          ws.send(JSON.stringify({ jsonrpc: "2.0", method: "notifications/message", params: { level: "info", data: { kind: "click" } } }));
        }
      });
    }
  });
  await new Promise(r => endpoint.server.listen(0, "127.0.0.1", r));
  const port = endpoint.server.address().port;

  const shim = track(spawn(process.execPath, [asset, "mcp-shim", "--url", `ws://127.0.0.1:${port}/mcp`, "--token", "fish-token"]));
  const shimLines = [];
  const shimWaiters = [];
  let shimStderr = "";
  const shimExit = new Promise(r => shim.on("exit", r));
  shim.stdout.on("data", d => {
    for (const line of String(d).split("\n")) if (line.trim()) {
      if (shimWaiters.length) shimWaiters.shift()(line); else shimLines.push(line);
    }
  });
  shim.stderr.on("data", d => { shimStderr += d; });
  const nextShimLine = timeoutMs => new Promise((resolve, reject) => {
    if (shimLines.length) return resolve(shimLines.shift());
    const t = setTimeout(() => reject(new Error("shim stdout timeout; stderr=" + shimStderr)), timeoutMs ?? 5000);
    shimWaiters.push(line => { clearTimeout(t); resolve(line); });
  });

  shim.stdin.write(JSON.stringify({ jsonrpc: "2.0", id: 1, method: "initialize", params: { protocolVersion: "2025-03-26" } }) + "\n");
  const init = JSON.parse(await nextShimLine());
  assert.equal(init.id, 1);
  assert.equal(init.result.protocolVersion, "2025-03-26");

  shim.stdin.write(JSON.stringify({ jsonrpc: "2.0", id: 2, method: "ping", params: {} }) + "\n");
  const pong = JSON.parse(await nextShimLine());
  assert.equal(pong.id, 2);
  const notice = JSON.parse(await nextShimLine());
  assert.equal(notice.method, "notifications/message");
  assert.equal(notice.params.data.kind, "click");

  await endpoint.close();
  shim.stdin.end();
  assert.equal(await shimExit, 0, "shim exits when the endpoint closes");
  assert.match(shimStderr, /mcp endpoint closed/);
}, { timeout: 20000 });

test("FrameParser: masked round-trip, close frames, and the oversize guard", () => {
  function maskedTextFrame(text) {
    const data = Buffer.from(text, "utf8");
    const mask = crypto.randomBytes(4);
    const body = Buffer.from(data);
    for (let i = 0; i < body.length; i++) body[i] ^= mask[i & 3];
    const head = Buffer.alloc(6);
    head[0] = 0x81; head[1] = 0x80 | Math.min(data.length, 125);
    mask.copy(head, 2);
    return Buffer.concat([head, body]);
  }
  const parser = new FrameParser(1024);
  assert.deepEqual(parser.push(maskedTextFrame("hello fish")), ["hello fish"]);

  // deterministic masked close frame: code 1000, mask [1,2,3,4] -> payload bytes 0x02, 0xEA
  const closeParser = new FrameParser(1024);
  closeParser.push(Buffer.from([0x88, 0x82, 1, 2, 3, 4, 0x02, 0xea]));
  assert.equal(closeParser.close.code, 1000);
  assert.equal(closeParser.close.reason, "");

  const tiny = new FrameParser(50);
  tiny.push(maskedTextFrame("x".repeat(51)));
  assert.equal(tiny.oversized, true, "frames beyond maxMessage are flagged, not buffered");
  void encodeFrame; // exported so platform-side tests can reuse the framing
}, { timeout: 5000 });
