# opencode-go-relay

OpenCode Go 轻量中转器，单文件实现，依赖 httpx。无状态、不落库、不记录对话内容。

## 核心逻辑

### 数据通道

- 请求体按原始字节转发，不重新序列化，缓存前缀字节保持不变。
- 响应（含 SSE 流）通过 `aiter_raw()` 逐块读取并立即写回下游，每块执行 `drain`。
- 请求与响应均过滤 hop-by-hop 头及 `Connection` 声明头。
- 下游连接返回 `Connection: close`，单请求单连接。

### 双协程收发分离

- 发送协程：读取下游请求、派生 session、改写请求头、向上游发送原始字节；请求体写完后结束请求流。
- 接收协程：等待上游响应，写回状态行与过滤后的响应头，随后逐块转发响应体。
- 监控协程：检测下游断开。
- 任一协程异常或被取消时，其余协程同步取消并关闭上游响应，避免悬挂。

## Session 派生

`x-opencode-session` 按以下优先级确定：

1. 入站请求头 `x-opencode-session`、`x-session-affinity`、`x-session-id`，按此顺序取首个非空值。
2. 请求体 JSON 中非空字符串 `prompt_cache_key`。
3. `sha256` 哈希，输入为规范化 JSON：`system`、按名称排序的 `tools`、首条 `user` 消息。`system` 取顶层字段，缺失时取 `messages` 中 `role` 为 `system` 或 `developer` 的 `content`；`tools` 按顶层 `name` 或 `function.name` 排序；`user` 消息来自 `messages`，`messages` 缺失时回退 `input`。

## 请求头改写

- 删除：`x-stainless-*`、`x-app`、原 `Authorization`、`Host`、`Content-Length`、`Expect` 及 hop-by-hop 头。
- 注入：`x-opencode-session: <派生值>`、`User-Agent: opencode-go-relay/1.0`、`Authorization: Bearer <OPENCODE_GO_API_KEY>`。
- 入站 session 类请求头不直接透传。

## 运行

```bash
pip install httpx
OPENCODE_GO_API_KEY=xxx python opencode_go_relay.py
```

客户端基础地址示例：`http://127.0.0.1:8787/v1`。请求路径原样拼接至上游地址，默认转发至 `https://opencode.ai/zen/go/v1/...`。

| 环境变量 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `OPENCODE_GO_API_KEY` | 是 | 无 | 上游 Bearer Key，缺失时非零退出 |
| `OPENCODE_GO_UPSTREAM` | 否 | `https://opencode.ai/zen/go` | 上游基础地址，不含尾部斜杠 |
| `RELAY_HOST` | 否 | `127.0.0.1` | 监听地址 |
| `RELAY_PORT` | 否 | `8787` | 监听端口 |
| `RELAY_CONNECT_TIMEOUT` | 否 | `15` | 上游连接超时秒数 |

进程前台运行，日志输出至 stderr，不输出请求体、响应体、凭据或 session 值。收到 `SIGTERM` 或 `SIGINT` 后停止监听、取消活动连接、关闭 HTTP 客户端并退出。守护进程由 systemd 或 NSSM 托管。
