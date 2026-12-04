namespace BigBlueFish.Agent;

/// <summary>
/// Remote ACP link configuration (docs/REMOTE-ACP-PROTOCOL.md), read by the coordinator on every
/// connect so settings edits take effect on the next reconnect. A non-empty <see cref="SshHost"/>
/// selects the SSH stdio fallback (option B) over the WSS bridge (option A).
/// </summary>
public sealed record RemoteAgentSettings(string EndpointUrl, string SshHost, string Token, string Cwd, string McpUrl, string McpShimCommand, int McpPort, bool McpPublic)
{
    public bool SshMode => !string.IsNullOrWhiteSpace(SshHost);

    /// <summary>Splits the shim launch string ("node /path/bbf-remote.js mcp-shim") into command + args.</summary>
    public (string Command, string[] Args) SplitShim()
    {
        string[] parts = (McpShimCommand ?? "").Trim().Split(' ', StringSplitOptions.RemoveEmptyEntries);
        if (parts.Length == 0) throw new InvalidOperationException("远程 MCP 中继命令未配置。");
        return (parts[0], parts[1..]);
    }

    /// <summary>Stable identity stored with the session file so resume only replays matching endpoints.</summary>
    public string Identity(HarnessDefinition harness) => SshMode
        ? "ssh:" + SshHost.Trim() + " " + harness.RemoteCommand
        : EndpointUrl.Trim();
}
