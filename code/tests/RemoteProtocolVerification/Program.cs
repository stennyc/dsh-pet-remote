using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using BigBlueFish.Agent;
using BigBlueFish.Control;

// Cross-language verification of docs/REMOTE-ACP-PROTOCOL.md against the zero-dependency Node
// asset (tools/bbf-remote.js) and the C# transports:
//   A. the fish's AcpWebSocketTransport -> bbf-remote acp-bridge -> fake ACP CLI (forward channel)
//   B. bbf-remote mcp-shim -> fish's McpWsListener/ControlServer (reverse channel)
//   C. handshake security: a wrong token gets 401 before the upgrade.
// Skips cleanly when node or the asset is absent.

DirectoryInfo? dir = new DirectoryInfo(Environment.CurrentDirectory).Parent;
string repoRoot = "";
while (dir != null)
{
    if (File.Exists(Path.Combine(dir.FullName, "tools", "bbf-remote.js"))) { repoRoot = dir.FullName; break; }
    dir = dir.Parent;
}
string asset = repoRoot.Length == 0 ? "" : Path.Combine(repoRoot, "tools", "bbf-remote.js");
string fakeCli = repoRoot.Length == 0 ? "" : Path.Combine(repoRoot, "tools", "bbf-remote", "fake-acp-cli.mjs");
string node = HarnessCatalog.FindExecutable("node") ?? "";
if (node.Length == 0 || !File.Exists(asset) || !File.Exists(fakeCli))
{
    Console.WriteLine("SKIP: node.js and tools/bbf-remote.js are required for the remote protocol verification.");
    return 0;
}

int checks = 0;
void Check(bool condition, string label)
{
    if (!condition) throw new Exception("CHECK FAILED: " + label);
    checks++;
    Console.WriteLine("ok " + label);
}

static string ListenPort(Process process, string pattern, int timeoutMs = 10000)
{
    var deadline = DateTime.UtcNow.AddMilliseconds(timeoutMs);
    while (DateTime.UtcNow < deadline)
    {
        string line = process.StandardOutput.ReadLine() ?? throw new IOException("bridge exited: " + process.StandardError.ReadToEnd());
        if (line.Contains(pattern))
        {
            int start = line.LastIndexOf(':') + 1;
            int end = line.IndexOf(' ', start) is int space and not -1 ? space : line.Length;
            return line[start..end];
        }
    }
    throw new TimeoutException("no listening line");
}

// ---------------------------------------------------------------------------
// A. forward channel: C# AcpWebSocketTransport <-> node acp-bridge <-> fake CLI
// ---------------------------------------------------------------------------
{
    var bridge = new Process
    {
        StartInfo = new ProcessStartInfo(node)
        {
            UseShellExecute = false, RedirectStandardOutput = true, RedirectStandardError = true, CreateNoWindow = true,
            ArgumentList = { asset, "acp-bridge", "--command", node + " " + fakeCli, "--port", "0", "--bind", "127.0.0.1", "--token", "test-token" }
        }
    };
    bridge.Start();
    string port = ListenPort(bridge, "listening on");
    await using (var client = await AcpConnection.ForRemote("ws://127.0.0.1:" + port + "/", "test-token", async (permission, _) =>
    {
        await Task.CompletedTask;
        return permission.Options.FirstOrDefault(o => o.Kind == "allow_once")?.Id;
    }))
    {
        await client.Initialize(CancellationToken.None);
        Check(client.AgentName == "fake-acp", "ACP initialize negotiates v1 across the wire (agentInfo surfaces)");
        JsonElement? notification = null;
        var notified = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        client.Notification += (method, data) =>
        {
            if (method == "session/update") { notification = data.Clone(); notified.TrySetResult(true); }
        };
        JsonElement session = await client.Request("session/new", new { cwd = ".", mcpServers = new object[0] }, CancellationToken.None);
        Check(session.GetProperty("sessionId").GetString() == "s-fake", "session/new result arrives");
        await notified.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Check(notification!.Value.GetProperty("update").GetProperty("sessionUpdate").GetString() == "agent_message_chunk", "agent->client notification crosses the wire");
        JsonElement prompt = await client.Request("session/prompt", new { sessionId = "s-fake", prompt = new[] { new { type = "text", text = "hi" } } }, CancellationToken.None);
        Check(prompt.GetProperty("stopReason").GetString() == "end_turn", "session/prompt round-trips");
        // Ask the fake CLI to exit 0; the bridge must close with 1000 and surface the reason.
        await client.Notify("__close", new { }, CancellationToken.None);
        var disconnected = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        client.Disconnected += reason => disconnected.TrySetResult(reason);
        await disconnected.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Check(disconnected.Task.Result.Contains("agent exit 0"), "clean CLI exit maps to a clean close reason");
    }
    try { bridge.Kill(entireProcessTree: true); } catch { }
}

// ---------------------------------------------------------------------------
// B. reverse channel: node mcp-shim <-> C# McpWsListener <-> ControlServer
// ---------------------------------------------------------------------------
{
    string pipe = "BigBlueFish.RemoteTest." + Guid.NewGuid().ToString("N");
    using var server = new ControlServer((name, args, _) => Task.FromResult<object>(name == "say"
        ? JsonSerializer.SerializeToElement(new { content = new[] { new { type = "text", text = "say:" + args.GetProperty("text").GetString() } } })
        : JsonSerializer.SerializeToElement(new { name })), pipe);
    server.StartMcpWebSocket(0, false, "test-token");
    int port = server.WsPort;
    Check(port > 0, "MCP WS endpoint listening on " + port);
    var shim = new Process
    {
        StartInfo = new ProcessStartInfo(node)
        {
            UseShellExecute = false, RedirectStandardInput = true, RedirectStandardOutput = true, RedirectStandardError = true, CreateNoWindow = true,
            ArgumentList = { asset, "mcp-shim", "--url", "ws://127.0.0.1:" + port + "/mcp", "--token", "test-token" }
        }
    };
    shim.Start();
    JsonElement ReadShimResponse(int id)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        while (!timeout.IsCancellationRequested)
        {
            string? line = shim.StandardOutput.ReadLine();
            if (line == null) throw new IOException("shim exited: " + shim.StandardError.ReadToEnd());
            using var doc = JsonDocument.Parse(line);
            var value = doc.RootElement.Clone();
            if (value.TryGetProperty("id", out var found) && found.ValueKind == JsonValueKind.Number && found.GetInt32() == id) return value;
        }
        throw new TimeoutException("shim response timeout");
    }
    async Task SendShim(string json) => await shim.StandardInput.WriteLineAsync(json);
    await SendShim(JsonSerializer.Serialize(new { jsonrpc = "2.0", id = 1, method = "initialize", @params = new { protocolVersion = "2025-11-25", clientInfo = new { name = "remote-verification" } } }));
    JsonElement handshake = ReadShimResponse(1);
    Check(handshake.GetProperty("result").GetProperty("protocolVersion").GetString() == "2025-11-25", "MCP initialize crosses the WS endpoint");
    await SendShim("{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}");
    await SendShim(JsonSerializer.Serialize(new { jsonrpc = "2.0", id = 2, method = "tools/call", @params = new { name = "say", arguments = new { text = "你好，远端" } } }));
    JsonElement call = ReadShimResponse(2);
    Check(call.GetProperty("result").GetProperty("content")[0].GetProperty("text").GetString()!.Contains("say:你好，远端"), "tool result flows back to the shim's stdio");
    await SendShim(JsonSerializer.Serialize(new { jsonrpc = "2.0", id = 3, method = "resources/subscribe", @params = new { uri = "bigbluefish://interactions" } }));
    ReadShimResponse(3);
    server.Publish("click", new { button = "left" });
    bool push = false;
    using var pushTimeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
    while (!pushTimeout.IsCancellationRequested)
    {
        string? line = shim.StandardOutput.ReadLine();
        if (line == null) break;
        using var doc = JsonDocument.Parse(line);
        if (doc.RootElement.TryGetProperty("method", out var m) && m.GetString() == "notifications/message"
            && doc.RootElement.GetProperty("params").GetProperty("data").GetProperty("kind").GetString() == "click")
        {
            push = true; break;
        }
    }
    Check(push, "interaction push arrives server->client across the wire");
    Check(server.WsConnections >= 1, "WS connection tracked while the shim is attached");
    shim.StandardInput.Close();
    shim.WaitForExit(5000);
    var released = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
    await Task.Run(async () =>
    {
        for (int i = 0; i < 50 && server.WsConnections > 0; i++) await Task.Delay(200);
        released.TrySetResult(server.WsConnections == 0);
    });
    Check(await released.Task, "WS connection released when the shim disconnects");
}

// ---------------------------------------------------------------------------
// C. security: a wrong token is rejected before the upgrade
// ---------------------------------------------------------------------------
{
    using var server = new ControlServer((_, _, _) => Task.FromResult<object>(new { }), "BigBlueFish.RemoteTest." + Guid.NewGuid().ToString("N"));
    server.StartMcpWebSocket(0, false, "right-token");
    int port = server.WsPort;
    using var socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
    socket.Connect(new IPEndPoint(IPAddress.Loopback, port));
    string request = "GET /mcp?token=wrong-token HTTP/1.1\r\nHost: 127.0.0.1:" + port + "\r\n" +
        "Upgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n";
    socket.Send(Encoding.ASCII.GetBytes(request));
    var buffer = new byte[512];
    int received = socket.Receive(buffer);
    string response = Encoding.ASCII.GetString(buffer, 0, received);
    Check(response.StartsWith("HTTP/1.1 401"), "wrong token gets 401 before the 101 upgrade");
}

Console.WriteLine("remote protocol verification: " + checks + " checks passed.");
return 0;
