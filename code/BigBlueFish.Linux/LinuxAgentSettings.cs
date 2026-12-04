#if !COMPANION_SAFE
using Avalonia.Controls;
using Avalonia.Layout;
using Avalonia.Threading;
using BigBlueFish.Agent;
using BigBlueFish.Control;

namespace BigBlueFish.Windows;

internal sealed partial class LinuxPetWindow
{
    void BuildAgentSettings(StackPanel body)
    {
        var enabled = new CheckBox { Content = "连接本机兼容的 CLI Harness", IsChecked = Preferences.AgentEnabled };
        body.Children.Add(enabled); body.Children.Add(Paragraph("通过已安装的 Agent 与鱼鱼对话，并控制鱼鱼的行为。"));
        var extra = new StackPanel { IsVisible = Preferences.AgentEnabled, Spacing = 8 }; body.Children.Add(extra);
        extra.Children.Add(new TextBlock { Text = "选择 Harness" });
        var select = new ComboBox { HorizontalAlignment = HorizontalAlignment.Stretch };
        var adapters = new AgentAdapterStore(Path.Combine(Environment.CurrentDirectory, "agent"));
        bool refreshing = false;
        void Detect()
        {
            refreshing = true;
            select.ItemsSource = HarnessCatalog.All.OrderByDescending(h => adapters.FindExecutable(h) != null)
                .Select(h => new ComboBoxItem { Content = h.Name + (h.IsRemote ? " · 远程" : adapters.FindExecutable(h) == null ? h.Id == "antigravity" ? " · 连接时准备官方组件" : " · 未检测到" : " · 已检测到"), Tag = h.Id }).ToArray();
            select.SelectedItem = select.Items.OfType<ComboBoxItem>().FirstOrDefault(x => (string?)x.Tag == Preferences.AgentHarnessId);
            refreshing = false;
        }
        Detect(); extra.Children.Add(select);
        var remoteBlock = new StackPanel { Spacing = 6, IsVisible = false }; extra.Children.Add(remoteBlock);
        void AddRemoteSettings()
        {
            remoteBlock.Children.Clear();
            bool remote = HarnessCatalog.Get(Preferences.AgentHarnessId).IsRemote;
            remoteBlock.IsVisible = remote;
            if (!remote) return;
            remoteBlock.Children.Add(new TextBlock { Text = "远程连接 · " + HarnessCatalog.Get(Preferences.AgentHarnessId).Name, FontWeight = Avalonia.Media.FontWeight.SemiBold });
            remoteBlock.Children.Add(Paragraph(ControlTools.RemotePrivacyWarning));
            TextBox Field(string label, string value, Action<string> commit, bool integer = false)
            {
                var box = new TextBox { Text = value };
                box.LostFocus += (_, _) =>
                {
                    string v = (box.Text ?? "").Trim();
                    if (integer) { int p; if (!int.TryParse(v, out p) || p is not (> 0 and < 65536)) { box.Text = value; return; } }
                    commit(v); Save(); ConfigureAgent();
                };
                remoteBlock.Children.Add(Paragraph(label));
                remoteBlock.Children.Add(box);
                return box;
            }
            Field("WSS 端点（远端 bbf-remote 桥，如 ws://127.0.0.1:9742 或 wss://host:9742）", Preferences.RemoteEndpointUrl, v => Preferences.RemoteEndpointUrl = v);
            Field("SSH 主机（非空则改走 SSH stdio 后备，如 user@host）", Preferences.RemoteSshHost, v => Preferences.RemoteSshHost = v);
            Field("共享令牌（两端一致的 256-bit 十六进制，可用 bbf-remote.js acp-bridge --generate 生成）", Preferences.RemoteToken, v => Preferences.RemoteToken = v);
            Field("远端工作目录", Preferences.RemoteCwd, v => Preferences.RemoteCwd = v);
            Field("MCP 回调端点（远端 Agent 连回鱼鱼的地址，如 ws://fish-host:9743/mcp）", Preferences.RemoteMcpUrl, v => Preferences.RemoteMcpUrl = v);
            Field("MCP 中继命令（远端机上的 bbf-remote mcp-shim）", Preferences.RemoteMcpShim, v => Preferences.RemoteMcpShim = v);
            Field("MCP 回调监听端口（鱼鱼本机）", Preferences.RemoteMcpPort.ToString(), v => Preferences.RemoteMcpPort = int.Parse(v), true);
            var publicBind = new CheckBox { Content = "对外发布（监听 0.0.0.0；必须配 TLS 前端走 wss）", IsChecked = Preferences.RemoteMcpPublic };
            publicBind.Click += (_, _) => { Preferences.RemoteMcpPublic = publicBind.IsChecked == true; Save(); ConfigureAgent(); };
            remoteBlock.Children.Add(publicBind);
        }
        AddRemoteSettings();
        var buttons = new WrapPanel(); buttons.Children.Add(ActionButton("重新检测", () => { HarnessEnvironment.Refresh(); HarnessDesktopLocator.Refresh(); Detect(); }));
        buttons.Children.Add(ActionButton("安装与登录说明", () => OpenUrl(HarnessCatalog.Get(Preferences.AgentHarnessId).Website)));
        extra.Children.Add(buttons);
        var state = Paragraph(""); extra.Children.Add(state);
        var actions = new WrapPanel();
        actions.Children.Add(ActionButton("重新连接", () => agent?.Reconnect()));
        actions.Children.Add(ActionButton("开始新对话", async () => { if (await Confirm("开始新对话", "将建立新的鱼鱼对话，后续使用新的上下文。")) agent?.NewConversation(); }));
        actions.Children.Add(ActionButton("取消当前请求", () => agent?.Cancel())); extra.Children.Add(actions);
        var refreshWorkspace = BuildAgentWorkspaceSettings(extra);
        var refreshConfiguration = BuildAgentConfigurationSettings(extra);
        var daily = new CheckBox { Content = ControlTools.DailySpeechLabel, IsChecked = Preferences.AgentDailySpeech }; extra.Children.Add(daily);
        extra.Children.Add(Paragraph(ControlTools.DailySpeechDescription));
        var puppet = new CheckBox { Content = ControlTools.BehaviorControlLabel, IsChecked = Preferences.PuppetMode }; extra.Children.Add(puppet);
        extra.Children.Add(Paragraph(ControlTools.BehaviorControlDescription));
        var wake = Paragraph(""); extra.Children.Add(wake);
        extra.Children.Add(ActionButton("编辑人设", () => {
            if (agent == null) return;
            var skills = agent.Skills; skills.Install();
            var editor = new TextBox { Text = File.ReadAllText(skills.PersonaPath), AcceptsReturn = true, TextWrapping = Avalonia.Media.TextWrapping.Wrap, Height = 320 };
            var content = new StackPanel { Spacing = 15 }; content.Children.Add(Paragraph("保存后在下一轮消息中应用，可修改或清空。")); content.Children.Add(editor);
            var window = Dialog("鱼鱼人设", content, 700, 560);
            content.Children.Add(ActionButton("保存", () => { AtomicText.Write(skills.PersonaPath, editor.Text ?? ""); window.Close(); })); window.Show(settings!);
        }));
        var details = Paragraph(""); extra.Children.Add(new Expander { Header = "连接详情", Content = details });
        void Refresh()
        {
            refreshWorkspace(); refreshConfiguration();
            if (select.SelectedItem is ComboBoxItem { Tag: "antigravity" } selected)
                selected.Content = "Antigravity CLI" + (adapters.FindExecutable(HarnessCatalog.Get("antigravity")) == null ? " · 连接时准备官方组件" : " · 已检测到");
            state.Text = Preferences.AiPausedOnBattery ? "电池供电 · 鱼鱼的 AI 功能已暂停" : (agent?.Status ?? "尚未连接") + "\n" + (agent?.Detail ?? "选择后连接，双击鱼鱼即可对话。");
            details.Text = $"程序：{agent?.ExecutablePath}\n版本：{agent?.Version}\n模型：{agent?.CurrentModel}\n对话编号：{agent?.SessionId}\n内部工具连接：{mcpServer?.Connections ?? 0}\n远程 MCP 端点连接：{mcpServer?.WsConnections ?? 0}\n点击响应：{Preferences.AgentRespondToClick}；拖动响应：{Preferences.AgentRespondToDrag}（可由 Agent 调整）";
            wake.Text = Preferences.PuppetMode && Preferences.AgentDailySpeech ? "下一次日常关心：" + (agent?.NextWake ?? "等待 Agent 安排")
                : Preferences.PuppetMode ? "Agent 安排日常关心的时机，本地模型负责吐字。下一次关心：" + (agent?.NextWake ?? "等待 Agent 预约") : Preferences.AgentDailySpeech ? "鱼鱼决定何时关心主人，Agent 编写关心的话。" : "鱼鱼按自己的节奏关心主人，日常说话使用内置模型。";
            if (Preferences.AiPausedOnBattery) wake.Text = "鱼鱼的 AI 功能已按供电设置暂停，插电后恢复。";
            else if (Preferences.PuppetMode && agent?.Connected != true) wake.Text += "\nAgent 未连接，鱼鱼保持待机；关闭第二个开关可恢复鱼鱼自己的安排。";
        }
        select.SelectionChanged += (_, _) => { if (!refreshing && select.SelectedItem is ComboBoxItem { Tag: string id }) { Preferences.AgentHarnessId = id; ConfigureAgent(); Save(); AddRemoteSettings(); } };
        daily.Click += (_, _) => { Preferences.AgentDailySpeech = daily.IsChecked == true; ApplySettings(); Refresh(); };
        puppet.Click += async (_, _) => { bool on = puppet.IsChecked == true; if (on && !await Confirm(ControlTools.BehaviorControlTitle, ControlTools.PuppetWarning, "了解并开启")) { puppet.IsChecked = false; return; } SetPuppet(on); Save(); Refresh(); };
        enabled.Click += async (_, _) => {
            enabled.IsEnabled = false;
            try
            {
                bool on = enabled.IsChecked == true;
                if (on && !await Confirm("连接本机 Agent", ControlTools.PrivacyWarning, "了解并开启")) { enabled.IsChecked = false; return; }
                if (!on) SetPuppet(false); Preferences.AgentEnabled = on;
                if (on) InitializeMcp(); else StopMcp();
                extra.IsVisible = on; puppet.IsChecked = Preferences.PuppetMode; Save(); Refresh();
            }
            finally { enabled.IsEnabled = true; }
        };
        var clock = new DispatcherTimer { Interval = TimeSpan.FromMilliseconds(500) };
        clock.Tick += (_, _) => Refresh(); extra.DetachedFromVisualTree += (_, _) => clock.Stop(); Refresh(); clock.Start();
    }

    async Task<string?> RequestAgentPermission(AgentPermission request, CancellationToken token)
    {
        return await Dispatcher.UIThread.InvokeAsync(async () => {
            if (closed || !Preferences.AgentEnabled || token.IsCancellationRequested) return null;
            var content = new StackPanel { Spacing = 12 };
            string heading = request.Title.Length > 80 || request.Title.StartsWith('{') ? "Agent 请求执行操作" : request.Title;
            content.Children.Add(new TextBlock { Text = heading, FontSize = 22, TextWrapping = Avalonia.Media.TextWrapping.Wrap });
            content.Children.Add(new ScrollViewer { Content = Paragraph(request.Detail.Length > 8000 ? request.Detail[..8000] : request.Detail), MaxHeight = 280 });
            var window = Dialog(request.Kind == "authentication" ? "Agent 登录认证" : "Agent 请求权限", content, 700, 500); var choices = new WrapPanel(); content.Children.Add(choices);
            string? selected = null;
            var complete = new TaskCompletionSource<string?>(TaskCreationOptions.RunContinuationsAsynchronously);
            foreach (var option in request.Options) choices.Children.Add(ActionButton(option.Name, () => { selected = option.Id; window.Close(); }));
            choices.Children.Add(ActionButton("取消", window.Close));
            window.Closed += (_, _) => complete.TrySetResult(token.IsCancellationRequested ? null : selected);
            using var registration = token.Register(() => Dispatcher.UIThread.Post(window.Close));
            if (settings?.IsVisible == true) window.Show(settings); else window.Show();
            return await complete.Task;
        });
    }
}
#endif
