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
USER_AGENT = "opencode-transport/1.0"

log = logging.getLogger("opencode-transport")


@dataclass
class InboundRequest:
    method: str
    target: str
    headers: list[tuple[str, str]]
    body: bytes


class OpenCodeTransport:
    """Stateless OpenCode Go relay server."""

    client: httpx.AsyncClient

    def __init__(self, host: str, port: int, upstream: str, api_key: str) -> None:
        self.host = host
        self.port = port
        self.upstream = upstream
        self.api_key = api_key
        self._tasks: set[asyncio.Task[None]] = set()

    async def serve(self) -> None:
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

        self.client = self._create_client()
        self._tasks = set()

        server = await asyncio.start_server(
            self._on_connect, host=self.host, port=self.port, limit=1 << 20
        )
        log.info("listening on %s:%d -> %s", self.host, self.port, self.upstream)
        try:
            await stop.wait()
        finally:
            log.info("shutting down")
            server.close()
            await server.wait_closed()
            for task in list(self._tasks):
                task.cancel()
            if self._tasks:
                await asyncio.gather(*self._tasks, return_exceptions=True)
            await self.client.aclose()
            for sig in installed_signals:
                with contextlib.suppress(Exception):
                    loop.remove_signal_handler(sig)

    def _create_client(self) -> httpx.AsyncClient:
        connect_timeout = float(os.environ.get("RELAY_CONNECT_TIMEOUT", "15"))
        timeout = httpx.Timeout(connect=connect_timeout, read=None, write=None, pool=None)
        client = httpx.AsyncClient(timeout=timeout, follow_redirects=False)
        client.headers.clear()
        return client

    def _on_connect(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        task = asyncio.create_task(self._handle_client(reader, writer))
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def _handle_client(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        try:
            inbound = await self._read_request(reader, writer)
        except (asyncio.IncompleteReadError, ValueError, ConnectionError):
            inbound = None
        if inbound is None:
            writer.close()
            with contextlib.suppress(Exception):
                await writer.wait_closed()
            return

        payload = self._parse_payload(inbound.body)
        session = self._derive_session(inbound.headers, payload)
        log.info("%s %s", inbound.method, self._log_path(inbound.target))

        try:
            await self._run_dual(reader, writer, inbound, session)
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

    async def _read_request(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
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
            body = await self._read_chunked_body(reader)
        else:
            content_length = 0
            for name, value in headers:
                if name.lower() == "content-length":
                    content_length = int(value)
            body = await reader.readexactly(content_length) if content_length else b""

        return InboundRequest(method=method, target=target, headers=headers, body=body)

    async def _read_chunked_body(self, reader: asyncio.StreamReader) -> bytes:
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

    def _parse_payload(self, body: bytes) -> dict[str, Any] | None:
        if not body:
            return None
        try:
            value = json.loads(body)
        except (UnicodeDecodeError, ValueError):
            return None
        return value if isinstance(value, dict) else None

    def _derive_session(
        self, headers: list[tuple[str, str]], payload: dict[str, Any] | None
    ) -> str:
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

        return self._prefix_hash(payload)

    def _prefix_hash(self, payload: dict[str, Any] | None) -> str:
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
                tools = sorted(raw_tools, key=lambda item: (self._tool_name(item), self._canonical(item)))

            for message in messages:
                if isinstance(message, dict) and message.get("role") == "user":
                    first_user = message.get("content")
                    break

        material = self._canonical({"system": system, "tools": tools, "first_user": first_user})
        return hashlib.sha256(material).hexdigest()

    def _tool_name(self, tool: Any) -> str:
        if isinstance(tool, dict):
            name = tool.get("name")
            if isinstance(name, str):
                return name
            function = tool.get("function")
            if isinstance(function, dict) and isinstance(function.get("name"), str):
                return function["name"]
        return ""

    def _canonical(self, value: Any) -> bytes:
        return json.dumps(
            value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, default=str
        ).encode("utf-8")

    def _connection_tokens(self, headers: list[tuple[str, str]]) -> set[str]:
        tokens: set[str] = set()
        for name, value in headers:
            if name.lower() == "connection":
                tokens.update(token.strip().lower() for token in value.split(",") if token.strip())
        return tokens

    def _build_upstream_headers(
        self, headers: list[tuple[str, str]], session: str, api_key: str
    ) -> list[tuple[str, str]]:
        connection_tokens = self._connection_tokens(headers)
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

    async def _send(
        self,
        inbound: InboundRequest,
        session: str,
        response_future: asyncio.Future[httpx.Response],
    ) -> None:
        url = f"{self.upstream}{inbound.target if inbound.target.startswith('/') else '/' + inbound.target}"
        headers = self._build_upstream_headers(inbound.headers, session, self.api_key)
        content = inbound.body if inbound.body else None
        request = self.client.build_request(inbound.method, url, headers=headers, content=content)

        try:
            response = await self.client.send(request, stream=True)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if not response_future.done():
                response_future.set_exception(exc)
            return

        if response_future.done():
            await response.aclose()
        else:
            response_future.set_result(response)

    async def _receive(
        self,
        writer: asyncio.StreamWriter,
        inbound: InboundRequest,
        response_future: asyncio.Future[httpx.Response],
    ) -> None:
        try:
            response = await response_future
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            log.warning("upstream request failed: %s", type(exc).__name__)
            await self._write_error(writer, 502, b"upstream request failed\n")
            return

        try:
            await self._relay_response(writer, inbound, response)
        finally:
            await response.aclose()

    async def _relay_response(
        self, writer: asyncio.StreamWriter, inbound: InboundRequest, response: httpx.Response
    ) -> None:
        status = response.status_code
        bodyless = (
            inbound.method.upper() == "HEAD"
            or status in (204, 304)
            or 100 <= status < 200
        )

        connection_tokens = self._connection_tokens(response.headers.multi_items())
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

        log.info("%s %s -> %d", inbound.method, self._log_path(inbound.target), status)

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

    async def _write_error(self, writer: asyncio.StreamWriter, status: int, body: bytes) -> None:
        reason = "Bad Gateway" if status == 502 else "Error"
        head = (
            f"HTTP/1.1 {status} {reason}\r\n"
            "Content-Type: text/plain; charset=utf-8\r\n"
            f"Content-Length: {len(body)}\r\n"
            "Connection: close\r\n\r\n"
        ).encode("latin-1")
        writer.write(head + body)
        await writer.drain()

    async def _watch_client_close(self, reader: asyncio.StreamReader) -> None:
        try:
            while True:
                if not await reader.read(1):
                    return
        except (ConnectionError, OSError, asyncio.IncompleteReadError):
            return

    async def _run_dual(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        inbound: InboundRequest,
        session: str,
    ) -> None:
        response_future = asyncio.get_running_loop().create_future()
        send_task = asyncio.create_task(
            self._send(inbound, session, response_future), name="relay-send"
        )
        recv_task = asyncio.create_task(
            self._receive(writer, inbound, response_future), name="relay-receive"
        )
        watch_task = asyncio.create_task(self._watch_client_close(reader), name="relay-watch")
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
            if not response_future.done():
                response_future.cancel()
            for task in (send_task, recv_task, watch_task):
                if not task.done():
                    task.cancel()
            await asyncio.gather(send_task, recv_task, watch_task, return_exceptions=True)

    def _log_path(self, target: str) -> str:
        return target.split("?", 1)[0]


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

    transport = OpenCodeTransport(host=host, port=port, upstream=upstream, api_key=api_key)
    try:
        asyncio.run(transport.serve())
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
