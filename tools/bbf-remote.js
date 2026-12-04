#!/usr/bin/env node
"use strict";
// bbf-remote: zero-dependency Node.js (>= 22) helper for the BigBlueFish remote ACP link.
//   acp-bridge  serve a remote CLI agent (dsh/hermes) over WebSocket (bbf-remote/1)
//   mcp-shim    relay stdio MCP JSON-RPC to the fish's WSS control endpoint
// Protocol spec: docs/REMOTE-ACP-PROTOCOL.md

const crypto = require("node:crypto");
const http = require("node:http");
const fs = require("node:fs");
const { spawn } = require("node:child_process");

const WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
const MAX_MESSAGE = 8 * 1024 * 1024;
// Subprotocol name: no "/" — .NET's ClientWebSocketOptions.AddSubProtocol validator rejects it.
const SUBPROTOCOL = "bbf-acp-v1";

// ---------------------------------------------------------------------------
// Minimal RFC 6455 server side: text frames only, server sends unmasked.
// ---------------------------------------------------------------------------

function encodeFrame(opcode, payload) {
  const data = Buffer.isBuffer(payload) ? payload : Buffer.from(String(payload), "utf8");
  const len = data.length;
  let header;
  if (len < 126) header = Buffer.from([0x80 | opcode, len]);
  else if (len < 65536) {
    header = Buffer.alloc(4); header[0] = 0x80 | opcode; header[1] = 126; header.writeUInt16BE(len, 2);
  } else {
    header = Buffer.alloc(10); header[0] = 0x80 | opcode; header[1] = 127; header.writeBigUInt64BE(BigInt(len), 2);
  }
  return Buffer.concat([header, data]);
}

function closeFrame(code, reason) {
  const r = Buffer.from(String(reason ?? ""), "utf8");
  const payload = Buffer.alloc(2 + r.length);
  payload.writeUInt16BE(code, 0); r.copy(payload, 2);
  return encodeFrame(0x8, payload);
}

class FrameParser {
  constructor(maxMessage) {
    this.buf = Buffer.alloc(0);
    this.fragments = [];
    this.fragmentLen = 0;
    this.maxMessage = maxMessage;
    this.oversized = false;
    this.close = null; // { code, reason }
    this.pendingPong = false;
  }
  // Feed a socket chunk; returns an array of complete text messages.
  // Throws on frames this endpoint must reject (binary, unsupported opcode).
  push(chunk) {
    this.buf = Buffer.concat([this.buf, chunk]);
    const out = [];
    for (;;) {
      if (this.close) return out;
      if (this.buf.length < 2) return out;
      const fin = (this.buf[0] & 0x80) !== 0;
      const opcode = this.buf[0] & 0x0f;
      const masked = (this.buf[1] & 0x80) !== 0;
      const len7 = this.buf[1] & 0x7f;
      let payloadLen = 0, extra = 0;
      if (len7 < 126) payloadLen = len7;
      else if (len7 === 126) { extra = 2; if (this.buf.length < 4 + (masked ? 4 : 0)) return out; payloadLen = this.buf.readUInt16BE(2); }
      else { extra = 8; if (this.buf.length < 10 + (masked ? 4 : 0)) return out; payloadLen = Number(this.buf.readBigUInt64BE(2)); }
      const headerLen = 2 + extra + (masked ? 4 : 0);
      if (this.buf.length < headerLen + payloadLen) return out;
      const mask = masked ? this.buf.subarray(2 + extra, 2 + extra + 4) : null;
      const body = Buffer.from(this.buf.subarray(headerLen, headerLen + payloadLen));
      if (masked) for (let i = 0; i < body.length; i++) body[i] ^= mask[i & 3];
      this.buf = this.buf.subarray(headerLen + payloadLen);
      if (opcode === 0x8) {
        const code = body.length >= 2 ? body.readUInt16BE(0) : 1005;
        this.close = { code, reason: body.subarray(2).toString("utf8") };
        return out;
      }
      if (opcode === 0x9) { this.pendingPong = true; continue; }
      if (opcode === 0xa) continue;
      if (opcode === 0x2) throw new Error("binary frames are not accepted on this endpoint");
      if (opcode !== 0x0 && opcode !== 0x1) throw new Error("unsupported frame opcode " + opcode);
      if (opcode === 0x1) { this.fragments = [body]; this.fragmentLen = body.length; }
      else { this.fragments.push(body); this.fragmentLen += body.length; }
      if (this.fragmentLen > this.maxMessage) { this.oversized = true; return out; }
      if (fin) {
        out.push(Buffer.concat(this.fragments).toString("utf8"));
        this.fragments = []; this.fragmentLen = 0;
      }
    }
  }
}

// options: { token, subprotocol, allowMultiple, maxMessage, onConnection(ws), onReleased() }
// ws object: { send(text), close(code, reason), dispose(), onMessage(cb), onClose(cb) }
// The caller owns listening: use the returned .server.
function createWsServer(options) {
  const { token, subprotocol = SUBPROTOCOL, allowMultiple = false, maxMessage = MAX_MESSAGE } = options;
  const server = http.createServer();
  let active = null;
  function validToken(req) {
    if (!token) return true;
    let provided = null;
    const auth = req.headers["authorization"];
    if (typeof auth === "string" && auth.toLowerCase().startsWith("bearer ")) provided = auth.slice(7).trim();
    if (provided == null) {
      try { provided = new URL(req.url, "http://x").searchParams.get("token"); } catch { /* not a query */ }
    }
    if (provided == null) return false;
    const a = Buffer.from(provided, "utf8");
    const b = Buffer.from(token, "utf8");
    if (a.length !== b.length) return false;
    return crypto.timingSafeEqual(a, b);
  }
  server.on("upgrade", (req, socket) => {
    if (process.env.BBF_DEBUG) process.stderr.write(`[bbf-remote] upgrade ${req.url} active=${active ? "yes" : "no"}\n`);
    const key = req.headers["sec-websocket-key"];
    if (typeof key !== "string" || key.length < 10) { socket.destroy(); return; }
    if (!validToken(req)) { socket.write("HTTP/1.1 401 Unauthorized\r\nConnection: close\r\n\r\n"); socket.destroy(); return; }
    const wants = String(req.headers["sec-websocket-protocol"] ?? "").split(",").map(s => s.trim()).filter(Boolean);
    if (wants.length > 0 && !wants.includes(subprotocol)) { socket.write("HTTP/1.1 400 Bad Request\r\n\r\n"); socket.destroy(); return; }
    if (!allowMultiple && active) { socket.write("HTTP/1.1 409 Conflict\r\n\r\n"); socket.destroy(); return; }
    const accept = crypto.createHash("sha1").update(key + WS_GUID).digest("base64");
    let head = "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n";
    if (wants.includes(subprotocol)) head += "Sec-WebSocket-Protocol: " + subprotocol + "\r\n";
    head += "Sec-WebSocket-Accept: " + accept + "\r\n\r\n";
    socket.write(head);
    socket.resume(); // the http upgrade socket is paused until resumed; without this no frames flow.
    active = connectSocket(socket, options, maxMessage, () => { active = null; });
  });
  return {
    server,
    close: () => { if (active) active.dispose(); return new Promise(r => server.close(r)); }
  };
}

function connectSocket(socket, options, maxMessage, onRelease) {
  const parser = new FrameParser(maxMessage);
  let disposed = false;
  let lastActivity = Date.now();
  const listeners = { message: null, close: null };
  const ws = {
    send(text) { if (!disposed) try { socket.write(encodeFrame(0x1, String(text))); } catch { /* socket gone */ } },
    close(code, reason) {
      if (disposed) return;
      disposed = true;
      clearInterval(ticker); onRelease();
      try { socket.write(closeFrame(code || 1000, reason)); } catch { /* socket gone */ }
      try { socket.end(); } catch { /* ignore */ }
      listeners.close?.({ code: code || 1000, reason: String(reason ?? "") });
    },
    dispose() {
      if (disposed) return;
      disposed = true;
      clearInterval(ticker);
      try { socket.destroy(); } catch { /* ignore */ }
      onRelease();
      listeners.close?.({ code: 1006, reason: "abnormal closure" });
    },
    onMessage(cb) { listeners.message = cb; },
    onClose(cb) { listeners.close = cb; }
  };
  const ticker = setInterval(() => {
    if (disposed) return;
    if (Date.now() - lastActivity > 90_000) { ws.close(1011, "idle"); return; }
    lastActivity = Date.now();
    if (!disposed) try { socket.write(encodeFrame(0x9, Buffer.alloc(0))); } catch { /* ignore */ }
  }, 30_000);
  socket.on("data", chunk => {
    lastActivity = Date.now();
    let messages;
    try { messages = parser.push(chunk); }
    catch (error) { ws.close(1003, String(error.message).slice(0, 64)); return; }
    if (parser.oversized) { ws.close(1009, "message too large"); return; }
    if (parser.close) {
      disposed = true;
      clearInterval(ticker); onRelease();
      listeners.close?.({ code: parser.close.code, reason: parser.close.reason });
      try { socket.write(closeFrame(parser.close.code, parser.close.reason)); } catch { /* ignore */ }
      try { socket.end(); } catch { /* ignore */ }
      return;
    }
    if (parser.pendingPong) {
      parser.pendingPong = false;
      try { socket.write(encodeFrame(0xa, Buffer.alloc(0))); } catch { /* ignore */ }
    }
    for (const line of messages) listeners.message?.(line);
  });
  socket.on("end", () => { socket.destroy(); }); // a graceful client FIN half-closes; force the full close so the slot is released
  socket.on("close", () => {
    clearInterval(ticker);
    if (process.env.BBF_DEBUG) process.stderr.write("[bbf-remote] socket close; releasing slot\n");
    onRelease(); // always release the slot, even when a close frame was already exchanged
    if (!disposed) {
      disposed = true;
      listeners.close?.({ code: 1006, reason: "connection closed" });
    }
  });
  socket.on("error", () => { /* surfaced via close */ });
  options.onConnection(ws);
  return ws;
}

function splitCommand(command) {
  const parts = String(command ?? "").trim().split(/\s+/).filter(Boolean);
  if (parts.length === 0) return null;
  return { program: parts[0], args: parts.slice(1) };
}

function tokenValue(raw) {
  const value = String(raw ?? "").trim();
  if (value.startsWith("file:")) {
    const file = value.slice(5).trim();
    if (!file) return null;
    return fs.readFileSync(file, "utf8").trim();
  }
  return value || null;
}

function parseArgs(argv) {
  const out = {};
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a.startsWith("--")) out[a.slice(2)] = argv[i + 1] && !argv[i + 1].startsWith("--") ? argv[++i] : true;
  }
  return out;
}

// ---------------------------------------------------------------------------
// acp-bridge: WSS endpoint <-> remote CLI stdio (one JSON-RPC message per line/frame)
// ---------------------------------------------------------------------------

function runAcpBridge(argv) {
  const options = parseArgs(argv);
  if (options.generate) {
    console.log(crypto.randomBytes(32).toString("hex"));
    return;
  }
  const preset = options.agent === "dsh" ? "dsh --profile acp" : options.agent === "hermes" ? "hermes acp" : options.command;
  const command = splitCommand(preset);
  if (!command) {
    process.stderr.write('usage: bbf-remote.js acp-bridge --agent dsh|hermes | --command "…" --port 9742 --bind 127.0.0.1 --token <hex>\n');
    process.exit(2);
  }
  const token = options.token ? tokenValue(options.token) : null;
  const port = options.port === true ? 9742 : Number(options.port || 9742);
  const bind = options.bind || "127.0.0.1";
  let activeChild = null;
  let activeChildPid = null;
  const endpoint = createWsServer({
    token,
    allowMultiple: false,
    onConnection: ws => {
      const spawned = spawn(command.program, command.args, {
        stdio: ["pipe", "pipe", "pipe"],
        detached: process.platform !== "win32"
      });
      let rest = "";
      let stderrTail = "";
      let childClosed = false;
      activeChild = spawned;
      activeChildPid = spawned.pid;
      function killChild() {
        if (childClosed) return;
        childClosed = true;
        try { spawned.kill("SIGTERM"); } catch { /* already gone */ }
        if (process.platform !== "win32") { try { process.kill(-spawned.pid, "SIGTERM"); } catch { /* not a group leader */ } }
      }
      ws.onMessage(line => {
        if (!childClosed) spawned.stdin.write(line + "\n");
      });
      spawned.stdout.on("data", chunk => {
        rest += chunk.toString("utf8");
        if (rest.length > MAX_MESSAGE) {
          process.stderr.write("[bbf-remote] agent line exceeded 8 MiB; stopping\n");
          killChild();
          ws.close(1009, "agent line too large");
          return;
        }
        let index;
        while ((index = rest.indexOf("\n")) >= 0) {
          const line = rest.slice(0, index);
          rest = rest.slice(index + 1);
          ws.send(line);
        }
      });
      spawned.stderr.on("data", chunk => { stderrTail = (stderrTail + chunk.toString("utf8")).slice(-2048); });
      // The bridge outlives any single client: a disconnect drops its CLI, and the next
      // connection spawns a fresh one (the fish reconnects after network blips).
      spawned.on("exit", code => {
        if (childClosed) return;
        childClosed = true;
        process.stderr.write("[bbf-remote] agent exited (" + code + "); stderr tail:\n" + stderrTail);
        ws.close(code === 0 ? 1000 : 1011, "agent exit " + code);
      });
      spawned.on("error", error => {
        childClosed = true;
        process.stderr.write("[bbf-remote] agent start failed: " + error.message + "\n");
        ws.close(1011, "agent start failed");
      });
      ws.onClose(({ code }) => {
        process.stderr.write("[bbf-remote] client closed (" + code + "); stopping agent\n");
        killChild();
      });
    }
  });
  const stopBridge = () => {
    if (activeChild) {
      try { activeChild.kill("SIGTERM"); } catch { /* gone */ }
      if (process.platform !== "win32" && activeChildPid) { try { process.kill(-activeChildPid, "SIGTERM"); } catch { /* not a group leader */ } }
    }
    process.exit(0);
  };
  process.on("SIGINT", stopBridge);
  process.on("SIGTERM", stopBridge);
  endpoint.server.listen(port, bind, () => {
    const actual = endpoint.server.address();
    console.log("[bbf-remote] acp-bridge listening on " + bind + ":" + (typeof actual === "object" ? actual.port : actual) + " (" + command.program + " " + command.args.join(" ") + ")");
  });
}

// ---------------------------------------------------------------------------
// mcp-shim: stdio MCP <-> the fish's WSS control endpoint (transparent relay)
// stdout carries MCP JSON-RPC lines only; diagnostics go to stderr.
// ---------------------------------------------------------------------------

function runMcpShim(argv) {
  const options = parseArgs(argv);
  const url = (options.url !== true && options.url) ? String(options.url) : process.env.BBF_MCP_URL;
  const token = (options.token !== true && options.token) ? String(options.token) : process.env.BBF_MCP_TOKEN;
  if (!url) {
    process.stderr.write("usage: bbf-remote.js mcp-shim --url wss://fish-host:9743/mcp [--token <hex>]\n");
    process.exit(2);
  }
  if (typeof WebSocket === "undefined") {
    process.stderr.write("bbf-remote mcp-shim requires Node.js >= 22 (built-in WebSocket client)\n");
    process.exit(2);
  }
  let target = url;
  if (token) target += (target.includes("?") ? "&" : "?") + "token=" + encodeURIComponent(token);
  const ws = new WebSocket(target);
  const queued = [];
  ws.onopen = () => {
    for (const line of queued) ws.send(line);
    queued.length = 0;
  };
  ws.onmessage = event => {
    const text = typeof event.data === "string" ? event.data : Buffer.from(event.data).toString("utf8");
    process.stdout.write(text + "\n");
  };
  ws.onclose = event => {
    process.stderr.write("[bbf-remote] mcp endpoint closed (" + event.code + ")\n");
    process.exit(0);
  };
  ws.onerror = () => { process.stderr.write("[bbf-remote] mcp endpoint unreachable; the fish may not be running, or the URL/token is wrong\n"); };
  let rest = "";
  process.stdin.setEncoding("utf8");
  process.stdin.on("data", chunk => {
    rest += chunk;
    let index;
    while ((index = rest.indexOf("\n")) >= 0) {
      const line = rest.slice(0, index);
      rest = rest.slice(index + 1);
      if (line.trim() === "") continue;
      if (ws.readyState === 1) ws.send(line);
      else if (ws.readyState === 0) queued.push(line);
    }
  });
  process.stdin.on("close", () => {
    if (ws.readyState === 1) ws.close(1000, "stdio closed");
    else process.exit(0);
  });
}

if (require.main === module) {
  const [subcommand, ...rest] = process.argv.slice(2);
  if (subcommand === "acp-bridge") runAcpBridge(rest);
  else if (subcommand === "mcp-shim") runMcpShim(rest);
  else {
    process.stderr.write("usage: bbf-remote.js <acp-bridge|mcp-shim> …\n");
    process.exit(2);
  }
}

module.exports = { createWsServer, FrameParser, encodeFrame, closeFrame, splitCommand, MAX_MESSAGE, SUBPROTOCOL };
