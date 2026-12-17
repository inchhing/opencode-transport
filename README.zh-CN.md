# opencode-transport

[![README](https://img.shields.io/badge/README-English-yellow)](README.md)

> OpenCode 轻量中转器，单文件实现，依赖 httpx。无状态、不落库、不记录对话内容。

## 运行

```bash
pip install httpx
OPENCODE_GO_API_KEY=xxx python opencode_transport.py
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
