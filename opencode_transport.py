#!/usr/bin/env python3
"""Lightweight, stateless OpenCode Go relay with split send/receive coroutines."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import logging
import os
import signal
import sys
from dataclasses import dataclass
from typing import Any

import httpx

HOP_BY_HOP = frozenset(
    {
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
    }
)
SESSION_HEADER_PRIORITY = ("x-opencode-session", "x-session-affinity", "x-session-id")
DROPPED_REQUEST_HEADERS = frozenset({"host", "content-length", "authorization", "x-app", "expect"})
USER_AGENT = "opencode-go-relay/1.0"

log = logging.getLogger("opencode-go-relay")


@dataclass
class InboundRequest:
    method: str
    target: str
    headers: list[tuple[str, str]]
    body: bytes


@dataclass
class RelayContext:
    client: httpx.AsyncClient
    upstream: str
    api_key: str
    response_future: asyncio.Future[httpx.Response]


async def read_request(
    reader: asyncio.StreamReader, writer: asyncio.StreamWriter
) -> InboundRequest | None:
    try:
        head = await reader.readuntil(b"\r\n\r\n")
    except (asyncio.IncompleteReadError, asyncio.LimitOverrunError):
        return None

    lines = head[:-4].decode("latin-1").split("\r\n")
    if not lines or not lines[0]:
        return None
    parts = lines[0].split(" ")
    if len(parts) != 3:
        return None
    method, target, _version = parts

    headers: list[tuple[str, str]] = []
    for line in lines[1:]:
        if not line or line[0] in " \t":
            continue
        name, sep, value = line.partition(":")
        if not sep:
            continue
        headers.append((name.strip(), value.strip()))

    if any(
        name.lower() == "expect" and "100-continue" in value.lower()
        for name, value in headers
    ):
        writer.write(b"HTTP/1.1 100 Continue\r\n\r\n")
        await writer.drain()

    transfer_encodings = [
        token.strip().lower()
        for name, value in headers
        if name.lower() == "transfer-encoding"
        for token in value.split(",")
    ]
    if "chunked" in transfer_encodings:
        body = await _read_chunked_body(reader)
    else:
        content_length = 0
        for name, value in headers:
            if name.lower() == "content-length":
                content_length = int(value)
        body = await reader.readexactly(content_length) if content_length else b""

    return InboundRequest(method=method, target=target, headers=headers, body=body)


async def _read_chunked_body(reader: asyncio.StreamReader) -> bytes:
    chunks: list[bytes] = []
    while True:
        size_line = await reader.readuntil(b"\r\n")
        size = int(size_line[:-2].split(b";", 1)[0].strip(), 16)
        if size == 0:
            while True:
                trailer = await reader.readuntil(b"\r\n")
                if trailer == b"\r\n":
                    break
            break
        chunks.append(await reader.readexactly(size))
        await reader.readexactly(2)
    return b"".join(chunks)


def parse_payload(body: bytes) -> dict[str, Any] | None:
    if not body:
        return None
    try:
        value = json.loads(body)
    except (UnicodeDecodeError, ValueError):
        return None
    return value if isinstance(value, dict) else None


def derive_session(headers: list[tuple[str, str]], payload: dict[str, Any] | None) -> str:
    values: dict[str, str] = {}
    for name, value in headers:
        lower = name.lower()
        if lower in SESSION_HEADER_PRIORITY and lower not in values and value.strip():
            values[lower] = value.strip()
    for name in SESSION_HEADER_PRIORITY:
        if name in values:
            return values[name]

    if payload is not None:
        cache_key = payload.get("prompt_cache_key")
        if isinstance(cache_key, str) and cache_key.strip():
            return cache_key.strip()

    return _prefix_hash(payload)


def _prefix_hash(payload: dict[str, Any] | None) -> str:
    system: Any = None
    tools: Any = None
    first_user: Any = None

    if payload is not None:
        messages = payload.get("messages")
        if not isinstance(messages, list):
            messages = payload.get("input")
        if not isinstance(messages, list):
            messages = []

        if payload.get("system") is not None:
            system = payload.get("system")
        else:
            system = [
                message.get("content")
                for message in messages
                if isinstance(message, dict)
                and message.get("role") in ("system", "developer")
            ]

        raw_tools = payload.get("tools")
        if isinstance(raw_tools, list):
            tools = sorted(raw_tools, key=lambda item: (_tool_name(item), _canonical(item)))

        for message in messages:
            if isinstance(message, dict) and message.get("role") == "user":
                first_user = message.get("content")
                break

    material = _canonical({"system": system, "tools": tools, "first_user": first_user})
    return hashlib.sha256(material).hexdigest()


def _tool_name(tool: Any) -> str:
    if isinstance(tool, dict):
        name = tool.get("name")
        if isinstance(name, str):
            return name
        function = tool.get("function")
        if isinstance(function, dict) and isinstance(function.get("name"), str):
            return function["name"]
    return ""


def _canonical(value: Any) -> bytes:
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, default=str
    ).encode("utf-8")


def _connection_tokens(headers: list[tuple[str, str]]) -> set[str]:
    tokens: set[str] = set()
    for name, value in headers:
        if name.lower() == "connection":
            tokens.update(token.strip().lower() for token in value.split(",") if token.strip())
    return tokens


def build_upstream_headers(
    headers: list[tuple[str, str]], session: str, api_key: str
) -> list[tuple[str, str]]:
    connection_tokens = _connection_tokens(headers)
    forwarded: list[tuple[str, str]] = []
    for name, value in headers:
        lower = name.lower()
        if lower in HOP_BY_HOP or lower in connection_tokens:
            continue
        if lower in DROPPED_REQUEST_HEADERS or lower.startswith("x-stainless-"):
            continue
        if lower in SESSION_HEADER_PRIORITY:
            continue
        forwarded.append((name, value))

    forwarded.append(("x-opencode-session", session))
    forwarded.append(("User-Agent", USER_AGENT))
    forwarded.append(("Authorization", f"Bearer {api_key}"))
    return forwarded


async def send_coroutine(ctx: RelayContext, inbound: InboundRequest, session: str) -> None:
    url = f"{ctx.upstream}{inbound.target if inbound.target.startswith('/') else '/' + inbound.target}"
    headers = build_upstream_headers(inbound.headers, session, ctx.api_key)
    content = inbound.body if inbound.body else None
    request = ctx.client.build_request(inbound.method, url, headers=headers, content=content)

    try:
        response = await ctx.client.send(request, stream=True)
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        if not ctx.response_future.done():
            ctx.response_future.set_exception(exc)
        return

    if ctx.response_future.done():
        await response.aclose()
    else:
        ctx.response_future.set_result(response)


async def receive_coroutine(
    ctx: RelayContext, writer: asyncio.StreamWriter, inbound: InboundRequest
) -> None:
    try:
        response = await ctx.response_future
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        log.warning("upstream request failed: %s", type(exc).__name__)
        await _write_error(writer, 502, b"upstream request failed\n")
        return

    try:
        await _relay_response(writer, inbound, response)
    finally:
        await response.aclose()


async def _relay_response(
    writer: asyncio.StreamWriter, inbound: InboundRequest, response: httpx.Response
) -> None:
    status = response.status_code
    bodyless = (
        inbound.method.upper() == "HEAD"
        or status in (204, 304)
        or 100 <= status < 200
    )

    connection_tokens = _connection_tokens(response.headers.multi_items())
    out_headers: list[tuple[str, str]] = []
    has_content_length = False
    for name, value in response.headers.multi_items():
        lower = name.lower()
        if lower in HOP_BY_HOP or lower in connection_tokens:
            continue
        if lower == "content-length":
            has_content_length = True
        out_headers.append((name, value))

    chunked = not bodyless and not has_content_length
    if chunked:
        out_headers.append(("Transfer-Encoding", "chunked"))
    out_headers.append(("Connection", "close"))

    reason = response.reason_phrase or ""
    head = f"HTTP/1.1 {status} {reason}\r\n".encode("latin-1")
    for name, value in out_headers:
        head += f"{name}: {value}\r\n".encode("latin-1")
    writer.write(head + b"\r\n")
    await writer.drain()

    log.info("%s %s -> %d", inbound.method, _log_path(inbound.target), status)

    if bodyless:
        return

    async for chunk in response.aiter_raw():
        if not chunk:
            continue
        if chunked:
            writer.write(f"{len(chunk):X}\r\n".encode("ascii") + chunk + b"\r\n")
        else:
            writer.write(chunk)
        await writer.drain()
    if chunked:
        writer.write(b"0\r\n\r\n")
        await writer.drain()


async def _write_error(writer: asyncio.StreamWriter, status: int, body: bytes) -> None:
    reason = "Bad Gateway" if status == 502 else "Error"
    head = (
        f"HTTP/1.1 {status} {reason}\r\n"
        "Content-Type: text/plain; charset=utf-8\r\n"
        f"Content-Length: {len(body)}\r\n"
        "Connection: close\r\n\r\n"
    ).encode("latin-1")
    writer.write(head + body)
    await writer.drain()


async def _watch_client_close(reader: asyncio.StreamReader) -> None:
    try:
        while True:
            if not await reader.read(1):
                return
    except (ConnectionError, OSError, asyncio.IncompleteReadError):
        return


async def run_dual(
    ctx: RelayContext,
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    inbound: InboundRequest,
    session: str,
) -> None:
    send_task = asyncio.create_task(send_coroutine(ctx, inbound, session), name="relay-send")
    recv_task = asyncio.create_task(receive_coroutine(ctx, writer, inbound), name="relay-receive")
    watch_task = asyncio.create_task(_watch_client_close(reader), name="relay-watch")
    active = {send_task, recv_task}
    try:
        while active:
            done, _ = await asyncio.wait(
                active | {watch_task}, return_when=asyncio.FIRST_COMPLETED
            )
            error: BaseException | None = None
            for task in done:
                if task is watch_task:
                    continue
                active.discard(task)
                if task.cancelled():
                    error = asyncio.CancelledError()
                    break
                exc = task.exception()
                if exc is not None and error is None:
                    error = exc
            if error is not None:
                for task in active:
                    task.cancel()
                await asyncio.gather(*active, return_exceptions=True)
                raise error
            if watch_task in done:
                for task in active:
                    task.cancel()
                await asyncio.gather(*active, return_exceptions=True)
                return
    finally:
        if not ctx.response_future.done():
            ctx.response_future.cancel()
        for task in (send_task, recv_task, watch_task):
            if not task.done():
                task.cancel()
        await asyncio.gather(send_task, recv_task, watch_task, return_exceptions=True)


def _log_path(target: str) -> str:
    return target.split("?", 1)[0]


async def handle_client(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    client: httpx.AsyncClient,
    upstream: str,
    api_key: str,
) -> None:
    try:
        inbound = await read_request(reader, writer)
    except (asyncio.IncompleteReadError, ValueError, ConnectionError):
        inbound = None
    if inbound is None:
        writer.close()
        with contextlib.suppress(Exception):
            await writer.wait_closed()
        return

    payload = parse_payload(inbound.body)
    session = derive_session(inbound.headers, payload)
    log.info("%s %s", inbound.method, _log_path(inbound.target))

    ctx = RelayContext(
        client=client,
        upstream=upstream,
        api_key=api_key,
        response_future=asyncio.get_running_loop().create_future(),
    )
    try:
        await run_dual(ctx, reader, writer, inbound, session)
    except asyncio.CancelledError:
        raise
    except (ConnectionError, asyncio.IncompleteReadError):
        pass
    except Exception as exc:
        log.warning("relay terminated: %s", type(exc).__name__)
    finally:
        writer.close()
        with contextlib.suppress(Exception):
            await writer.wait_closed()


def create_client() -> httpx.AsyncClient:
    connect_timeout = float(os.environ.get("RELAY_CONNECT_TIMEOUT", "15"))
    timeout = httpx.Timeout(connect=connect_timeout, read=None, write=None, pool=None)
    client = httpx.AsyncClient(timeout=timeout, follow_redirects=False)
    client.headers.clear()
    return client


async def serve(host: str, port: int, upstream: str, api_key: str) -> None:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    installed_signals: list[signal.Signals] = []

    def request_stop() -> None:
        stop.set()

    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, request_stop)
            installed_signals.append(sig)
        except (NotImplementedError, RuntimeError):
            with contextlib.suppress(ValueError, OSError):
                signal.signal(sig, lambda *_: loop.call_soon_threadsafe(request_stop))

    client = create_client()
    tasks: set[asyncio.Task[None]] = set()

    def on_connect(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        task = asyncio.create_task(handle_client(reader, writer, client, upstream, api_key))
        tasks.add(task)
        task.add_done_callback(tasks.discard)

    server = await asyncio.start_server(on_connect, host=host, port=port, limit=1 << 20)
    log.info("listening on %s:%d -> %s", host, port, upstream)
    try:
        await stop.wait()
    finally:
        log.info("shutting down")
        server.close()
        await server.wait_closed()
        for task in list(tasks):
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        await client.aclose()
        for sig in installed_signals:
            with contextlib.suppress(Exception):
                loop.remove_signal_handler(sig)


def main() -> int:
    logging.basicConfig(
        stream=sys.stderr,
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    for noisy in ("httpx", "httpcore"):
        logging.getLogger(noisy).setLevel(logging.WARNING)

    api_key = os.environ.get("OPENCODE_GO_API_KEY", "").strip()
    if not api_key:
        print("OPENCODE_GO_API_KEY is required", file=sys.stderr)
        return 2

    upstream = os.environ.get("OPENCODE_GO_UPSTREAM", "https://opencode.ai/zen/go").strip().rstrip("/")
    if not upstream.startswith(("http://", "https://")):
        print("OPENCODE_GO_UPSTREAM must be an http(s) URL", file=sys.stderr)
        return 2

    host = os.environ.get("RELAY_HOST", "127.0.0.1")
    try:
        port = int(os.environ.get("RELAY_PORT", "8787"))
    except ValueError:
        print("RELAY_PORT must be an integer", file=sys.stderr)
        return 2

    try:
        asyncio.run(serve(host, port, upstream, api_key))
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
