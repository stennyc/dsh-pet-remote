using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Text;

namespace BigBlueFish.Control;

/// <summary>
/// The fish-side MCP endpoint of the remote ACP link (docs/REMOTE-ACP-PROTOCOL.md §4): a
/// WebSocket listener that attaches each accepted, token-authenticated connection to the same
/// <see cref="ControlServer"/> session machinery as the local named pipe. Frame semantics stay
/// "one JSON-RPC message per line": WsStream re-terminates each text frame with '\n' on read and
/// frames each complete line as one text frame on write, so the pipe and the wire are
/// interchangeable. RFC 6455 server side: masked client frames in, unmasked server frames out.
/// </summary>
internal sealed class McpWsListener : IDisposable
{
    private const int MaxMessage = 8 * 1024 * 1024;
    private const string WsGuid = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
    private readonly ControlServer server;
    private readonly string token;
    private readonly TcpListener listener;
    private readonly CancellationTokenSource lifetime = new();
    private readonly ConcurrentDictionary<Guid, WsSession> connections = new();
    private readonly Timer keepAlive;
    private int disposed;

    public int Connections => connections.Count;
    public int Port => ((IPEndPoint)listener.LocalEndpoint).Port; // the OS-assigned port when started on port 0
    public string? LastError { get; private set; }

    public McpWsListener(ControlServer server, int port, bool publicBind, string token)
    {
        this.server = server;
        this.token = token;
        listener = new TcpListener(new IPEndPoint(publicBind ? IPAddress.Any : IPAddress.Loopback, port));
        listener.Start();
        keepAlive = new Timer(OnKeepAlive, null, TimeSpan.FromSeconds(30), TimeSpan.FromSeconds(30));
        _ = AcceptLoop();
    }

    private void OnKeepAlive(object? state)
    {
        var now = DateTimeOffset.UtcNow;
        foreach (var session in connections.Values)
        {
            try
            {
                if (now - session.LastPongAt > TimeSpan.FromSeconds(90))
                {
                    LastError = "远程 MCP 链路 90 秒无应答。";
                    session.Close(1011, "idle");
                }
                else session.SendPing();
            }
            catch { }
        }
    }

    private async Task AcceptLoop()
    {
        while (!lifetime.IsCancellationRequested)
        {
            TcpClient client;
            try { client = await listener.AcceptTcpClientAsync(lifetime.Token); }
            catch { break; }
            _ = Handle(client);
        }
    }

    private async Task Handle(TcpClient client)
    {
        try
        {
            client.NoDelay = true;
            var stream = client.GetStream();
            // Read the HTTP upgrade request head (capped; oversized heads are client faults).
            var head = new byte[16384];
            int length = 0;
            bool headComplete = false;
            while (!headComplete && !lifetime.IsCancellationRequested)
            {
                int n = stream.Read(head, length, head.Length - length);
                if (n <= 0) return;
                length += n;
                headComplete = Encoding.ASCII.GetString(head, 0, length).Contains("\r\n\r\n");
                if (length >= head.Length) { WriteRejection(stream, "400 Bad Request", "请求头过大。"); return; }
                if (!headComplete) await Task.Delay(10, lifetime.Token);
            }
            string text = Encoding.ASCII.GetString(head, 0, length);
            string[] allLines = text.Split("\r\n");
            string[] fields = allLines[0].Split(' ', StringSplitOptions.RemoveEmptyEntries);
            // An upgrade request line is "GET /path HTTP/1.1" — reject anything else outright.
            if (fields.Length < 3 || fields[0] != "GET" || !fields[2].StartsWith("HTTP", StringComparison.OrdinalIgnoreCase))
            { WriteRejection(stream, "400 Bad Request", "不是 WebSocket 升级请求。"); return; }
            string path = fields[1];
            string? key = null, authorization = null, protocol = null;
            for (int i = 1; i < allLines.Length; i++)
            {
                string line = allLines[i];
                if (line.Length == 0) continue;
                int colon = line.IndexOf(':');
                if (colon <= 0) continue;
                string name = line[..colon].Trim().ToLowerInvariant();
                string value = line[(colon + 1)..].Trim();
                if (name == "sec-websocket-key") key = value;
                else if (name == "authorization") authorization = value;
                else if (name == "sec-websocket-protocol") protocol = value;
            }
            if (string.IsNullOrEmpty(key)) { WriteRejection(stream, "400 Bad Request", "缺少 WebSocket 升级字段。"); return; }
            string? provided = !string.IsNullOrEmpty(authorization) && authorization.StartsWith("Bearer ", StringComparison.OrdinalIgnoreCase)
                ? authorization[7..].Trim() : QueryToken(path);
            if (!TokenEquals(provided)) { WriteRejection(stream, "401 Unauthorized", "远程 MCP 令牌无效。"); return; }
            if (protocol is { Length: > 0 } && !protocol.Split(',').Select(p => p.Trim()).Contains("bbf-acp-v1"))
            { WriteRejection(stream, "400 Bad Request", "子协议不匹配：需要 bbf-acp-v1。"); return; }
            string accept = Convert.ToBase64String(SHA1.HashData(Encoding.ASCII.GetBytes(key + WsGuid)));
            string response = "HTTP/1.1 101 Switching Protocols\r\n" +
                "Upgrade: websocket\r\nConnection: Upgrade\r\n" +
                (protocol is { Length: > 0 } ? "Sec-WebSocket-Protocol: bbf-acp-v1\r\n" : "") +
                "Sec-WebSocket-Accept: " + accept + "\r\n\r\n";
            var bytes = Encoding.ASCII.GetBytes(response);
            stream.Write(bytes, 0, bytes.Length);
            var session = new WsSession(client, id => connections.TryRemove(id, out _));
            connections[session.Id] = session;
            server.AttachStream(session);
        }
        catch (OperationCanceledException) { }
        catch (Exception e) { LastError = e.Message; }
    }

    private static string? QueryToken(string path)
    {
        int query = path.IndexOf('?');
        if (query < 0) return null;
        foreach (var pair in path[(query + 1)..].Split('&'))
        {
            var key = pair.Split('=', 2);
            if (key.Length == 2 && key[0] == "token") return Uri.UnescapeDataString(key[1]);
        }
        return null;
    }

    private bool TokenEquals(string? provided)
    {
        if (string.IsNullOrEmpty(provided)) return false;
        byte[] expected = Encoding.UTF8.GetBytes(token);
        byte[] actual = Encoding.UTF8.GetBytes(provided);
        return CryptographicOperations.FixedTimeEquals(actual, expected);
    }

    private static void WriteRejection(Stream stream, string status, string reason)
    {
        var body = Encoding.UTF8.GetBytes(reason);
        var head = Encoding.ASCII.GetBytes("HTTP/1.1 " + status + "\r\nContent-Length: " + body.Length + "\r\nConnection: close\r\n\r\n");
        stream.Write(head, 0, head.Length);
        stream.Write(body, 0, body.Length);
        stream.Flush();
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref disposed, 1) != 0) return;
        lifetime.Cancel();
        keepAlive.Dispose();
        listener.Stop();
        foreach (var session in connections.Values) session.Close(1000, "fish stopped");
    }

    /// <summary>
    /// One accepted WebSocket connection; exposes the JSON-RPC line stream to the control server.
    /// Socket I/O is fully asynchronous (ReadAsync/WriteAsync on the underlying NetworkStream), so a
    /// reader blocked awaiting the next frame never holds the socket's internal lock while a writer
    /// is mid-send — the blocking read/write on one NetworkStream is what intermittently deadlocked.
    /// </summary>
    private sealed class WsSession : Stream
    {
        private readonly Guid id = Guid.NewGuid();
        private readonly TcpClient client;
        private readonly Stream raw;
        private readonly SemaphoreSlim writeGate = new(1, 1); // serializes outbound frames (pump, ping, close)
        private readonly Func<Guid, bool> release;
        private byte[] pendingFrame = Array.Empty<byte>(); // complete text frame (+ one '\n'), awaiting delivery
        private int pendingOffset;
        private byte[] fragment = Array.Empty<byte>(); // bytes of an in-flight fragmented text frame
        private int closedFlag; // 0 open, 1 closing
        public Guid Id => id;
        public DateTimeOffset LastPongAt { get; private set; } = DateTimeOffset.UtcNow;

        public WsSession(TcpClient client, Func<Guid, bool> release)
        {
            this.client = client;
            raw = client.GetStream();
            this.release = release;
        }

        // Synchronous entry points: the control server's StreamReader/StreamWriter drive the async
        // overrides below; these exist only to satisfy the Stream contract and are not on the hot path.
        public override int Read(byte[] buffer, int offset, int count)
            => ReadAsync(buffer.AsMemory(offset, count), CancellationToken.None).AsTask().GetAwaiter().GetResult();
        public override void Write(byte[] buffer, int offset, int count)
            => WriteAsync(buffer.AsMemory(offset, count), CancellationToken.None).AsTask().GetAwaiter().GetResult();

        public override async ValueTask<int> ReadAsync(Memory<byte> destination, CancellationToken cancellationToken)
        {
            if (Volatile.Read(ref closedFlag) != 0) return 0;
            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (pendingOffset < pendingFrame.Length)
                {
                    int n = Math.Min(destination.Length, pendingFrame.Length - pendingOffset);
                    if (n == 0) return 0;
                    pendingFrame.AsSpan(pendingOffset, n).CopyTo(destination.Span);
                    pendingOffset += n;
                    return n;
                }
                int status = await NextFrameAsync(cancellationToken).ConfigureAwait(false);
                if (status == -1) return 0; // EOF or fatal frame error: stream ended
                // status 0 = control frame consumed; loop to the next data frame.
            }
        }

        public override ValueTask WriteAsync(ReadOnlyMemory<byte> source, CancellationToken cancellationToken)
            => new ValueTask(WriteAsyncCore(source, cancellationToken));

        private async Task WriteAsyncCore(ReadOnlyMemory<byte> source, CancellationToken cancellationToken)
        {
            // Each complete '\n'-terminated line becomes one text frame; held partial lines stay
            // across Writes. This is what makes the pipe and the wire interchangeable.
            byte[] chunk = source.ToArray();
            var held = new byte[writeHold.Length + chunk.Length];
            Buffer.BlockCopy(writeHold, 0, held, 0, writeHold.Length);
            Buffer.BlockCopy(chunk, 0, held, writeHold.Length, chunk.Length);
            int start = 0;
            for (int i = 0; i < held.Length; i++)
            {
                if (held[i] != (byte)'\n') continue;
                if (i - start + 1 > MaxMessage) { Close(1009, "line too large"); return; }
                await SendTextFrameAsync(held, start, i - start, cancellationToken).ConfigureAwait(false);
                start = i + 1;
            }
            int keep = held.Length - start;
            writeHold = keep == 0 ? Array.Empty<byte>() : held.AsSpan(keep).ToArray();
        }

        private byte[] writeHold = Array.Empty<byte>();

        // 1 = data bytes now in pendingFrame; 0 = control frame consumed, call again; -1 = stream ended.
        private async Task<int> NextFrameAsync(CancellationToken token)
        {
            var header = new byte[2];
            if (!await ReadExactlyAsync(header, 2, token).ConfigureAwait(false)) return -1;
            int opcode = header[0] & 0x0F;
            bool fin = (header[0] & 0x80) != 0;
            bool masked = (header[1] & 0x80) != 0;
            int length = header[1] & 0x7F;
            if (length == 126)
            {
                var ext = new byte[2];
                if (!await ReadExactlyAsync(ext, 2, token).ConfigureAwait(false)) return -1;
                length = (ext[0] << 8) | ext[1];
            }
            else if (length == 127)
            {
                var ext = new byte[8];
                if (!await ReadExactlyAsync(ext, 8, token).ConfigureAwait(false)) return -1;
                long big = 0;
                for (int i = 0; i < 8; i++) big = (big << 8) | ext[i];
                if (big > MaxMessage) { Close(1009, "message too large"); return -1; }
                length = (int)big;
            }
            var mask = new byte[4];
            if (masked && !await ReadExactlyAsync(mask, 4, token).ConfigureAwait(false)) return -1;
            if (length > MaxMessage) { Close(1009, "message too large"); return -1; }
            var payload = new byte[length];
            if (length > 0 && !await ReadExactlyAsync(payload, length, token).ConfigureAwait(false)) return -1;
            if (masked) for (int i = 0; i < length; i++) payload[i] ^= mask[i % 4];
            switch (opcode)
            {
                case 0x9: // ping -> pong (echo up to 125 payload bytes, per RFC)
                    {
                        var pong = new byte[2 + length];
                        pong[0] = 0x8A; pong[1] = (byte)length;
                        Array.Copy(payload, 0, pong, 2, length);
                        await WriteRawAsync(pong, token).ConfigureAwait(false);
                        return 0;
                    }
                case 0xA:
                    LastPongAt = DateTimeOffset.UtcNow;
                    return 0;
                case 0x8:
                    int closeCode = length >= 2 ? (payload[0] << 8) | payload[1] : 1005;
                    Close(closeCode is 1000 or 1001 ? 1000 : 1011, "connection closed");
                    return -1;
                case 0x2:
                    Close(1003, "binary frames are not accepted");
                    return -1;
                default:
                    if (length > 0)
                    {
                        var grown = new byte[fragment.Length + length];
                        Buffer.BlockCopy(fragment, 0, grown, 0, fragment.Length);
                        Buffer.BlockCopy(payload, 0, grown, fragment.Length, length);
                        fragment = grown;
                    }
                    if (fin)
                    {
                        if (fragment.Length + 1 > MaxMessage) { Close(1009, "message too large"); return -1; }
                        pendingFrame = new byte[fragment.Length + 1];
                        Buffer.BlockCopy(fragment, 0, pendingFrame, 0, fragment.Length);
                        pendingFrame[fragment.Length] = (byte)'\n';
                        pendingOffset = 0;
                        fragment = Array.Empty<byte>();
                        return 1;
                    }
                    return 0; // more fragments to come
            }
        }

        private async Task<bool> ReadExactlyAsync(byte[] target, int count, CancellationToken token)
        {
            int received = 0;
            while (received < count)
            {
                int n = await raw.ReadAsync(target.AsMemory(received, count - received), token).ConfigureAwait(false);
                if (n <= 0) return false;
                received += n;
            }
            return true;
        }

        private async Task SendTextFrameAsync(byte[] payload, int offset, int length, CancellationToken token)
        {
            int total = length;
            byte[] outBytes;
            int dataOffset;
            if (total < 126)
            {
                outBytes = new byte[2 + total];
                outBytes[0] = 0x81; outBytes[1] = (byte)total; dataOffset = 2;
            }
            else if (total < 65536)
            {
                outBytes = new byte[4 + total];
                outBytes[0] = 0x81; outBytes[1] = 126;
                outBytes[2] = (byte)(total >> 8); outBytes[3] = (byte)total; dataOffset = 4;
            }
            else
            {
                outBytes = new byte[10 + total];
                outBytes[0] = 0x81; outBytes[1] = 127;
                long remaining = total;
                for (int i = 9; i >= 2; i--) { outBytes[i] = (byte)(remaining & 0xFF); remaining >>= 8; }
                dataOffset = 10;
            }
            Buffer.BlockCopy(payload, offset, outBytes, dataOffset, total);
            await WriteRawAsync(outBytes, token).ConfigureAwait(false);
        }

        private async Task WriteRawAsync(byte[] frame, CancellationToken token)
        {
            await writeGate.WaitAsync(token).ConfigureAwait(false);
            try { await raw.WriteAsync(frame.AsMemory(), token).ConfigureAwait(false); }
            finally { writeGate.Release(); }
        }

        public void SendPing() => _ = SendPingCore();
        private async Task SendPingCore()
        {
            try { await WriteRawAsync(new byte[] { 0x89, 0 }, CancellationToken.None).ConfigureAwait(false); }
            catch { }
        }

        public void Close(int code, string reason)
        {
            if (Interlocked.Exchange(ref closedFlag, 1) != 0) return;
            _ = CloseCore(code, reason);
        }
        private async Task CloseCore(int code, string reason)
        {
            var payload = Encoding.UTF8.GetBytes(reason);
            var frame = new byte[4 + payload.Length]; // 2 header + 2 code + reason
            frame[0] = 0x88; frame[1] = (byte)(2 + payload.Length);
            frame[2] = (byte)(code >> 8); frame[3] = (byte)code;
            payload.CopyTo(frame, 4);
            try { await WriteRawAsync(frame, CancellationToken.None).ConfigureAwait(false); } catch { }
            try { client.Close(); } catch { }
        }

        public override bool CanRead => true;
        public override bool CanWrite => true;
        public override bool CanSeek => false;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => 0; set => throw new NotSupportedException(); }

        public override void Flush() { }
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();

        protected override void Dispose(bool disposing)
        {
            base.Dispose(disposing);
            if (disposing)
            {
                release(id);
                try { client.Close(); } catch { }
            }
        }
    }
}
