// Test double: a minimal ACP v1 agent over stdio for bbf-remote tests.
let rest = "";
process.stdin.setEncoding("utf8");
process.stdin.on("data", chunk => {
  rest += chunk;
  let index;
  while ((index = rest.indexOf("\n")) >= 0) {
    handle(rest.slice(0, index));
    rest = rest.slice(index + 1);
  }
});
function handle(line) {
  let msg;
  try { msg = JSON.parse(line); } catch { return; }
  // __close is a test-harness control message without an id.
  if (msg.method === "__close") process.exit(0);
  if (typeof msg.id !== "string" && typeof msg.id !== "number") return;
  const id = msg.id;
  switch (msg.method) {
    case "initialize":
      write({ jsonrpc: "2.0", id, result: { protocolVersion: 1, agentCapabilities: {}, agentInfo: { name: "fake-acp", version: "0.1" }, promptCapabilities: { image: false } } });
      break;
    case "session/new":
      write({ jsonrpc: "2.0", id, result: { sessionId: "s-fake" } });
      // Agent->client notification to prove the reverse direction.
      write({ jsonrpc: "2.0", method: "session/update", params: { sessionId: "s-fake", update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "hello from fake" } } } });
      break;
    case "session/prompt":
      write({ jsonrpc: "2.0", id, result: { stopReason: "end_turn" } });
      break;
    case "__close":
      process.exit(0);
      break;
  }
}
function write(o) { process.stdout.write(JSON.stringify(o) + "\n"); }
