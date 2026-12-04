using System.Diagnostics;
using System.Net;
using System.Net.WebSockets;
using System.Text;

namespace BigBlueFish.Agent;

/// <summary>
/// The pipe carrying ACP JSON-RPC between the fish and an agent: an owned UTF-8 stdio process,
/// an SSH-piped stdio process, or a WSS link to a bbf-remote bridge (docs/REMOTE-ACP-PROTOCOL.md).
/// Readers see a char stream terminated by '\n' per message, exactly like stdio.
/// </summary>
public interface IAcpTransport : IAsyncDisposable
{
    bool Alive { get; }
    /// <summary>Whether the terminal login helper may launch an attached process for this transport.</summary>
    bool TerminalAuthentication { get; }
    /// <summary>Diagnostics accumulated by the transport itself (close reasons, protocol faults).</summary>
    string DiagnosticTail { get; }
    Task WriteLine(string json, CancellationToken token);
    /// <summary>Delivers chars from the next JSON-RPC messages; 0 means the stream ended.</summary>
    Task<int> ReadChars(Memory<char> buffer, CancellationToken token);
}

/// <summary>The original owned-stdio transport; behavior unchanged from the pre-remote split.</summary>
public sealed class AcpProcessTransport : IAcpTransport
{
    private readonly Process process;
    private readonly ProcessOwnership ownership;
    public Process Process { get; }
    public bool Alive { get { try { return !process.HasExited; } catch { return false; } } }
    public bool TerminalAuthentication { get; }
    public string DiagnosticTail => ""; // the connection still drains stderr through its diagnostics task.

    public AcpProcessTransport(ProcessStartInfo start)
    {
        process = new Process { StartInfo = start };
        if (!process.Start()) throw new IOException("未能启动 Agent。");
        ownership = new ProcessOwnership(process);
        Process = process;
        TerminalAuthentication = AgentTerminalLogin.CanLaunch(start);
    }

    /// <summary>Option B fallback (docs/REMOTE-ACP-PROTOCOL.md §6): the stdio pipe runs through ssh.</summary>
    public static AcpProcessTransport Ssh(string host, string remoteCommand)
    {
        var start = new ProcessStartInfo
        {
            FileName = HarnessCatalog.FindExecutable("ssh") ?? "ssh",
            UseShellExecute = false,
            CreateNoWindow = true,
            RedirectStandardInput = true,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            StandardInputEncoding = new UTF8Encoding(false),
            StandardOutputEncoding = Encoding.UTF8,
            StandardErrorEncoding = Encoding.UTF8
        };
        foreach (var argument in new[] { "-T", "-o", "BatchMode=yes", host, remoteCommand }) start.ArgumentList.Add(argument);
        start.Environment["NO_COLOR"] = "1";
        return new AcpProcessTransport(start);
    }

    public async Task WriteLine(string json, CancellationToken token)
    {
        await process.StandardInput.WriteLineAsync(json.AsMemory(), token);
    }
    public async Task<int> ReadChars(Memory<char> buffer, CancellationToken token) => await process.StandardOutput.ReadAsync(buffer, token);
    public Task DrainStandardError(CancellationToken token, Action<string> remember)
    {
        async Task Drain()
        {
            try
            {
                var buffer = new char[2048]; int n;
                while ((n = await process.StandardError.ReadAsync(buffer.AsMemory(), token)) > 0) remember(new string(buffer, 0, n));
            }
            catch (OperationCanceledException) { }
            catch (IOException) { }
        }
        return Drain();
    }
    public async ValueTask DisposeAsync()
    {
        try { process.StandardInput.Close(); } catch { }
        try { if (!process.HasExited) process.Kill(entireProcessTree: true); } catch { }
        ownership.Dispose();
        process.Dispose();
        await Task.CompletedTask;
    }
}

/// <summary>
/// WSS link to a bbf-remote acp-bridge: one JSON-RPC message per text frame (bbf-remote/1),
/// Bearer token at the handshake, subprotocol bbf-acp-v1 (no "/" — .NET rejects it). The read side re-terminates each
/// message with '\n' so the stdio line-assembly loop runs unchanged.
/// </summary>
public sealed class AcpWebSocketTransport : IAcpTransport
{
    private const int MaxMessageChars = 8 * 1024 * 1024;
    private readonly ClientWebSocket socket;
    private readonly byte[] receive = new byte[65536];
    private char[] pending = Array.Empty<char>();
    private int pendingOffset;
    private int closed;
    private string errorTail = "";
    private readonly object errorGate = new();
    public bool Alive => socket.State == WebSocketState.Open && closed == 0;
    public bool TerminalAuthentication => false; // a remote CLI's login happens out-of-band on the host.
    public string DiagnosticTail { get { lock (errorGate) return errorTail; } }

    private AcpWebSocketTransport(ClientWebSocket socket)
    {
        this.socket = socket;
    }

    public static async Task<AcpWebSocketTransport> Connect(string endpoint, string? token)
    {
        var socket = new ClientWebSocket();
        socket.Options.AddSubProtocol("bbf-acp-v1");
        socket.Options.KeepAliveInterval = TimeSpan.FromSeconds(30);
        socket.Options.KeepAliveTimeout = TimeSpan.FromSeconds(90); // no pong within 90 s -> the runtime drops the link
        if (!string.IsNullOrEmpty(token)) socket.Options.SetRequestHeader("Authorization", "Bearer " + token);
        try
        {
            using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            await socket.ConnectAsync(new Uri(endpoint), deadline.Token);
        }
        catch (OperationCanceledException)
        {
            socket.Abort(); throw new IOException("远程端点连接超时。");
        }
        catch (Exception e)
        {
            socket.Abort(); throw new IOException("未能连接远程端点：" + e.Message);
        }
        return new AcpWebSocketTransport(socket);
    }

    public Task WriteLine(string json, CancellationToken token)
    {
        var bytes = Encoding.UTF8.GetBytes(json);
        return socket.SendAsync(new ArraySegment<byte>(bytes), WebSocketMessageType.Text, true, token);
    }

    public async Task<int> ReadChars(Memory<char> buffer, CancellationToken token)
    {
        int copied = 0;
        while (true)
        {
            if (pendingOffset < pending.Length)
            {
                int n = Math.Min(buffer.Length - copied, pending.Length - pendingOffset);
                if (n > 0)
                {
                    pending.AsSpan(pendingOffset, n).CopyTo(buffer.Span[copied..]);
                    pendingOffset += n;
                    copied += n;
                }
                if (pendingOffset == pending.Length)
                {
                    if (copied < buffer.Length) buffer.Span[copied++] = '\n';
                    pending = Array.Empty<char>();
                    pendingOffset = 0;
                    return copied;
                }
                if (copied == buffer.Length) return copied;
            }
            string? frame = await ReceiveFrameAsync(token);
            if (frame == null) return 0;
            pending = frame.ToCharArray();
            pendingOffset = 0;
        }
    }

    private async Task<string?> ReceiveFrameAsync(CancellationToken token)
    {
        var bytes = new MemoryStream();
        while (socket.State == WebSocketState.Open)
        {
            var result = await socket.ReceiveAsync(new ArraySegment<byte>(receive), token);
            if (result.MessageType == WebSocketMessageType.Close)
            {
                Remember("远程链路已关闭（" + (string.IsNullOrEmpty(result.CloseStatusDescription) ? "无状态码" : result.CloseStatusDescription) + "）。");
                try { await socket.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, "", CancellationToken.None); } catch { }
                Interlocked.Exchange(ref closed, 1);
                return null;
            }
            if (result.MessageType != WebSocketMessageType.Text)
            {
                Remember("远程链路收到非文本帧，已断开。");
                socket.Abort(); Interlocked.Exchange(ref closed, 1); return null;
            }
            bytes.Write(receive, 0, result.Count);
            if (bytes.Length > MaxMessageChars)
            {
                Remember("ACP 消息超过8MiB。");
                try { await socket.CloseAsync(WebSocketCloseStatus.MessageTooBig, "", CancellationToken.None); } catch { }
                Interlocked.Exchange(ref closed, 1); return null;
            }
            if (result.EndOfMessage) return Encoding.UTF8.GetString(bytes.GetBuffer(), 0, (int)bytes.Length);
        }
        Remember("远程链路已断开。");
        Interlocked.Exchange(ref closed, 1);
        return null;
    }

    private void Remember(string value)
    {
        lock (errorGate) { errorTail += value; if (errorTail.Length > 2048) errorTail = errorTail[^2048..]; }
    }

    public async ValueTask DisposeAsync()
    {
        try { if (socket.State == WebSocketState.Open) await socket.CloseAsync(WebSocketCloseStatus.NormalClosure, "fish stopped", CancellationToken.None); } catch { }
        try { socket.Abort(); } catch { }
    }
}
