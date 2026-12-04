# 远程 dsh / Hermes 连接协议（bbf-remote/1）

蓝色大肥鱼支持把 ACP 对话接到**另一台机器**上的 DeepSeek Harness（`dsh --profile acp`）或
Hermes Agent（`hermes acp`）。本协议不改动 ACP v1 的语义，只把两条既有信道换成可跨机的传输：

| 信道 | 本地版（现状） | 远程版（本协议） |
|---|---|---|
| ACP 控制：鱼鱼 → Agent | 鱼鱼 spawn CLI 子进程，UTF-8 JSON-RPC over stdio | 远端跑 `bbf-remote acp-bridge`，鱼鱼用 **WSS** 连它（或 SSH stdio 后备） |
| MCP 回调：Agent → 鱼鱼 | Agent spawn 本地 `BigBlueFish.Mcp` 中继 → named pipe | Agent spawn `bbf-remote mcp-shim` → **WSS** 连回鱼鱼的 MCP 端点 |

## 1. 端点与帧格式

- **ACP 桥**（远端机）：`ws[s]://<remote>:9742/`，默认 9742。
  一条 JSON-RPC 2.0 消息 = 一个 WebSocket **text** 帧（UTF-8，无换行符附加）。
  单消息上限 8 MiB（与本地 stdio 守卫一致），超限以 `1009` 关闭。
- **鱼鱼 MCP 端点**（鱼鱼机）：`ws[s]://<fish-host>:9743/mcp`，默认 9743。
  帧语义与本地 named pipe 上的 MCP JSON-RPC 完全一致（一行一条消息）。
- 子协议：`bbf-acp-v1`（桥通告；客户端请求了其他子协议 → 握手 `400`，不升级）。名字不用 `bbf-acp-v1`：.NET `ClientWebSocketOptions.AddSubProtocol` 的 token 校验拒绝 `/`，全链路统一为 `bbf-acp-v1`。

## 2. 认证与网络形态

- 单一共享 **256-bit 十六进制 token**（两端同一值，`bbf-remote acp-bridge --generate` 可生成）。
  校验点：桥的握手请求头 `Authorization: Bearer <token>`，或 URL 查询 `?token=<token>`
  （WebSocket 客户端无法自定义请求头，shim 走查询参数）；鱼鱼 MCP 端点两处都接受。
  校验恒为常量时间比较；失败 = 握手前 `401`（桥）/ 关闭（MCP 端点）。
- **私网形态（推荐默认）**：桥 `--bind 127.0.0.1`，经 tailscale 或 `ssh -L` 转发到
  `ws://127.0.0.1:9742`；鱼鱼 MCP 端点只绑 `127.0.0.1`。
- **公网直连形态**：桥 `--bind 0.0.0.0` + 鱼鱼 MCP 勾选"对外发布"（`0.0.0.0`），
  必须置于 TLS 前端（stunnel / Caddy / 反代）走 `wss://`；`bbf-remote` 本身只做明文
  ws://，TLS 由前端终结。明文公网直连 = 截图与设置跨网裸奔，仅用于可信内网。

## 3. ACP 桥（`bbf-remote acp-bridge`）

```
node bbf-remote.js acp-bridge --agent dsh --port 9742 --bind 127.0.0.1 --token <hex>
node bbf-remote.js acp-bridge --command "hermes acp" ...        # 任意远端 CLI
node bbf-remote.js acp-bridge --agent dsh --generate              # 只生成并打印 token 后退出
```

- `--agent dsh` ≙ `dsh --profile acp`；`--agent hermes` ≙ `hermes acp`；`--command` 覆盖
  （按空白切分，不走 shell、不展开环境变量——需要 `DSH_HOME` 之类时在命令里写全路径）。
- 生命周期：桥 = 单客户端独占（并发握手 → `409`）。首个握手成功后才 spawn 远端 CLI；
  客户端关闭 → 杀 CLI（POSIX 杀进程组，尽力而为），但**桥本身保持存活**——这样 §5 的
  30 s 自动重连能落到同一桥进程上 spawn 新 CLI（旧 CLI 会话状态由远端 Agent 持久化）。
  桥仅在收到 SIGINT/SIGTERM 时退出。CLI 退出 → WS `close`（码 `1000`/`1011`，reason 带
  退出码），桥继续等待下一个客户端。
- CLI stderr 不转发，保留 2 KB 尾部；CLI 退出时写入桥自身 stderr 供运维查看。
- 保活：服务端每 30 s 发 WS `ping`；90 s 无任何应答 → `1011` 关闭。

## 4. 鱼鱼 MCP 端点与 shim（`bbf-remote mcp-shim`）

- 鱼鱼在启用 Agent 且所选 harness 为远程条目时，自动把 MCP 控制面（`say`、
  `capture_screen`、`play_action`、`schedule_wakeup` …）暴露在 `:9743` 的 WS 端点。
- 远端 Agent 经 ACP `session/new` 的 `mcpServers` 注入：

```json
{ "name": "big-blue-fish",
  "command": "node", "args": ["/home/user/.bigbluefish/bbf-remote.js", "mcp-shim"],
  "env": [ { "name": "BBF_MCP_URL", "value": "wss://fish-host:9743/mcp" },
           { "name": "BBF_MCP_TOKEN", "value": "<token>" } ] }
```

  （`command+args` 拼自鱼鱼设置 `RemoteMcpShim`，默认
  `node /home/user/.bigbluefish/bbf-remote.js mcp-shim`。）
- shim 是透明中继：stdio 行 ↔ WS text 帧，双向；任一侧关闭 → 另一侧关闭并退出。
  只读 `BBF_MCP_URL`/`BBF_MCP_TOKEN` 环境变量（命令行 `--url/--token` 等价）。
  要求 Node.js ≥ 22（用内置 WebSocket 客户端）。

## 5. 会话语义与恢复

- `initialize`（`protocolVersion: 1`）、`session/new|resume|load`、`session/prompt`
  （5 分钟轮次超时）、`session/cancel`、`session/update` 通知、`session/request_permission`
  （鱼鱼权限 UI）、`authenticate` 的语义与本地**逐字一致**——桥与 WS 都是纯管道。
- 断连（网络闪断、桥重启）→ 鱼鱼沿用本地断连节奏：30 s 自动重连，远端 Agent 持久化
  的会话按 `session/resume|load` 恢复（会话文件按 harness id 分别存放在鱼鱼本地）。
- 终端登录（`auth.terminal`）在远程条目下恒为 `false`：远端 CLI 的登录请预先在主机上
  带外完成；非终端 `authenticate` 方法照常在链路上流动。

## 6. SSH stdio 后备（选项 B）

不装桥资产时的应急路径：鱼鱼设置里填 `RemoteSshHost = user@host`（非空即启用，优先于
WSS 端点），鱼鱼本地 spawn

```
ssh -T -o BatchMode=yes [user@]host dsh --profile acp     # 或 hermes acp
```

stdio JSON-RPC 不变，ACP 语义（含会话恢复）全部保留；认证复用既有 SSH 密钥
（`BatchMode` 保证不会卡在交互口令）。MCP 反向信道不变，仍走第 4 节的 WS 端点 + shim。
局限：需要 ssh 客户端与免交互密钥；连接闪断 = 进程终止（走同一套重连）；远端仍需 shim。

## 7. 安全面

- 截图 / 设置 / 交互事件从"只到本机 Agent"变为"可跨网"：设置界面在启用远程 harness
  时展示 `RemotePrivacyWarning`（屏幕与设置将经过所配置的端点，端点与 token 只对持有者
  保密）。
- token 会出现在远端 `mcpServers` 环境变量与鱼鱼 `get_settings` 的返回里——持有 Agent
  会话的一方本就持有 token，不新增暴露面；但换 token 时两端须同步。
- 桥默认不监听公网接口；对外发布必须 TLS 前端（§2），且 token 强度 ≥ 256 bit。
- 无 ACP 的 `Safe` 版不涉及本协议（无 Agent 连接面）。

## 8. 不确定项（实现时钉住的约定）

- 按 ACP **v1** 实现：`mcpServers` 仅 stdio 形态（`command/args/env`），故反向信道必须
  有 shim。若未来 dsh/hermes 升到 ACP v2 并原生支持 URL 形态 MCP 服务，`mcp-shim` 可退役。
- 远端 `session/new` 的 `cwd` 取鱼鱼设置 `RemoteCwd`（默认 `.`），不是鱼鱼本地工作区；
  鱼鱼本地技能目录不安装到远端，技能全文与 persona 改由 `get_operation_guide`
  （经 shim 回流）交付。
