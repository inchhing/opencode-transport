# opencode-transport

[![README](https://img.shields.io/badge/README-%E7%AE%80%E4%BD%93%E4%B8%AD%E6%96%87-yellow)](README.zh-CN.md)

> Lightweight OpenCode relay, implemented in a single file with an httpx dependency. Stateless, no database, no conversation content logged.

## Running

```bash
pip install httpx
OPENCODE_GO_API_KEY=xxx python opencode_transport.py
```

Example client base URL: `http://127.0.0.1:8787/v1`. Request paths are appended to the upstream address as-is; requests are forwarded to `https://opencode.ai/zen/go/v1/...` by default.

| Environment variable | Required | Default | Description |
| --- | --- | --- | --- |
| `OPENCODE_GO_API_KEY` | Yes | None | Upstream Bearer key; exits non-zero if missing |
| `OPENCODE_GO_UPSTREAM` | No | `https://opencode.ai/zen/go` | Upstream base address without trailing slash |
| `RELAY_HOST` | No | `127.0.0.1` | Listen address |
| `RELAY_PORT` | No | `8787` | Listen port |
| `RELAY_CONNECT_TIMEOUT` | No | `15` | Upstream connect timeout in seconds |

The process runs in the foreground and logs to stderr; request bodies, response bodies, credentials, and session values are not logged. On `SIGTERM` or `SIGINT`, listening stops, active connections are cancelled, the HTTP client is closed, and the process exits. Process supervision is delegated to systemd or NSSM.
