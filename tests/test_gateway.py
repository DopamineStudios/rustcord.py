from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import struct
from typing import Any, List, Tuple

import pytest
import yarl
import rustcord._rustcord as rust_ext
from rustcord.errors import ConnectionClosed
from rustcord.gateway import DiscordWebSocket, ReconnectWebSocket


def _ws_accept_key(key: str) -> str:
    magic = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
    digest = hashlib.sha1((key + magic).encode("ascii")).digest()
    return base64.b64encode(digest).decode("ascii")


def _encode_ws_text(payload: str) -> bytes:
    data = payload.encode("utf-8")
    length = len(data)
    if length < 126:
        return bytes([0x81, length]) + data
    return bytes([0x81, 126]) + struct.pack("!H", length) + data


def _encode_ws_close(code: int, reason: str = "") -> bytes:
    body = struct.pack("!H", code) + reason.encode("utf-8")
    return bytes([0x88, len(body)]) + body


async def _read_ws_frame(reader: asyncio.StreamReader) -> Tuple[int, bytes]:
    hdr = await reader.readexactly(2)
    opcode = hdr[0] & 0x0F
    masked = bool(hdr[1] & 0x80)
    length = hdr[1] & 0x7F
    if length == 126:
        length = struct.unpack("!H", await reader.readexactly(2))[0]
    elif length == 127:
        length = struct.unpack("!Q", await reader.readexactly(8))[0]
    mask = await reader.readexactly(4) if masked else b"\x00\x00\x00\x00"
    payload = bytearray(await reader.readexactly(length))
    if masked:
        for i in range(length):
            payload[i] ^= mask[i % 4]
    return opcode, bytes(payload)


async def _start_ws_server(handler: Any) -> Tuple[asyncio.AbstractServer, int]:
    async def _on_conn(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        raw_req = await reader.readuntil(b"\r\n\r\n")
        key = ""
        for line in raw_req.decode("latin1").split("\r\n"):
            if line.lower().startswith("sec-websocket-key:"):
                key = line.split(":", 1)[1].strip()
                break
        resp = (
            "HTTP/1.1 101 Switching Protocols\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            f"Sec-WebSocket-Accept: {_ws_accept_key(key)}\r\n\r\n"
        )
        writer.write(resp.encode("ascii"))
        await writer.drain()
        try:
            await handler(reader, writer)
        finally:
            writer.close()

    server = await asyncio.start_server(_on_conn, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    return server, port


@pytest.mark.asyncio
async def test_rust_gateway_dispatch_hooks_and_reconnect() -> None:
    send_reconnect = asyncio.Event()

    async def handler(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        writer.write(_encode_ws_text(json.dumps({"op": 10, "d": {"heartbeat_interval": 60000}})))
        await writer.drain()

        op, payload = await _read_ws_frame(reader)
        assert op == 1
        assert json.loads(payload)["op"] == 1
        writer.write(_encode_ws_text(json.dumps({"op": 11})))
        await writer.drain()

        writer.write(
            _encode_ws_text(
                json.dumps(
                    {
                        "op": 0,
                        "s": 7,
                        "t": "READY",
                        "d": {
                            "session_id": "sess-py-1",
                            "resume_gateway_url": "wss://resume.discord.test",
                        },
                    }
                )
            )
        )
        await writer.drain()
        await send_reconnect.wait()
        writer.write(_encode_ws_text(json.dumps({"op": 7})))
        await writer.drain()

    server, port = await _start_ws_server(handler)
    async with server:
        rust_ws = await rust_ext.GatewayClient.connect(f"ws://127.0.0.1:{port}", 5.0)
        ws = DiscordWebSocket(rust_ws, loop=asyncio.get_running_loop())
        ws.shard_id = 0
        ws.log_receive = ws.debug_log_receive

        dispatched: List[Tuple[str, Any]] = []
        parsed_ready: List[Any] = []
        ws._dispatch = lambda ev, *args: dispatched.append((ev, args))
        ws._discord_parsers = {"READY": lambda data: parsed_ready.append(data)}

        assert ws.open is True
        await ws.poll_event()  # HELLO
        await ws.poll_event()  # HEARTBEAT_ACK
        assert ws.latency != float("inf")

        await ws.poll_event()  # READY
        assert ws.sequence == 7
        assert ws.session_id == "sess-py-1"
        assert str(ws.gateway) == "wss://resume.discord.test"
        assert ("socket_event_type", ("READY",)) in dispatched
        assert any(ev == "socket_raw_receive" for ev, _ in dispatched)
        assert len(parsed_ready) == 1

        send_reconnect.set()
        with pytest.raises(ReconnectWebSocket) as exc_info:
            await ws.poll_event()  # RECONNECT (op 7)
        assert exc_info.value.resume is True
        assert exc_info.value.shard_id == 0
        assert ws.open is False


@pytest.mark.asyncio
async def test_rust_gateway_invalid_session_and_fatal_close() -> None:
    conn_idx = 0

    async def handler(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        nonlocal conn_idx
        idx = conn_idx
        conn_idx += 1
        writer.write(_encode_ws_text(json.dumps({"op": 10, "d": {"heartbeat_interval": 60000}})))
        await writer.drain()
        await _read_ws_frame(reader)  # initial heartbeat

        if idx == 0:
            writer.write(_encode_ws_text(json.dumps({"op": 9, "d": False})))
        else:
            writer.write(_encode_ws_close(4004, "Authentication failed"))
        await writer.drain()

    server, port = await _start_ws_server(handler)
    async with server:
        # 1. Invalid session (d=false) clears state and raises ReconnectWebSocket(resume=False)
        rust_ws1 = await rust_ext.GatewayClient.connect(f"ws://127.0.0.1:{port}", 5.0)
        ws1 = DiscordWebSocket(rust_ws1, loop=asyncio.get_running_loop())
        ws1.shard_id = 1
        ws1.sequence = 99
        ws1.session_id = "old-sess"
        ws1._discord_parsers = {}

        await ws1.poll_event()  # HELLO
        with pytest.raises(ReconnectWebSocket) as rec:
            await ws1.poll_event()  # INVALIDATE_SESSION
        assert rec.value.resume is False
        assert ws1.sequence is None
        assert ws1.session_id is None
        assert ws1.gateway == DiscordWebSocket.DEFAULT_GATEWAY

        # 2. Fatal close code 4004 raises ConnectionClosed
        rust_ws2 = await rust_ext.GatewayClient.connect(f"ws://127.0.0.1:{port}", 5.0)
        ws2 = DiscordWebSocket(rust_ws2, loop=asyncio.get_running_loop())
        ws2.shard_id = 1
        ws2._discord_parsers = {}

        await ws2.poll_event()  # HELLO
        with pytest.raises(ConnectionClosed) as closed_exc:
            await ws2.poll_event()
        assert closed_exc.value.code == 4004
        assert closed_exc.value.shard_id == 1


@pytest.mark.asyncio
async def test_discord_websocket_from_client_compression_negotiation() -> None:
    async def _on_conn(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        raw_req = await reader.readuntil(b"\r\n\r\n")
        req_line = raw_req.decode("latin1").split("\r\n")[0]
        assert "compress=" in req_line
        key = ""
        for line in raw_req.decode("latin1").split("\r\n"):
            if line.lower().startswith("sec-websocket-key:"):
                key = line.split(":", 1)[1].strip()
                break
        resp = (
            "HTTP/1.1 101 Switching Protocols\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            f"Sec-WebSocket-Accept: {_ws_accept_key(key)}\r\n\r\n"
        )
        writer.write(resp.encode("ascii"))
        await writer.drain()

        writer.write(_encode_ws_text(json.dumps({"op": 10, "d": {"heartbeat_interval": 60000}})))
        await writer.drain()
        await _read_ws_frame(reader)  # heartbeat
        writer.write(_encode_ws_text(json.dumps({"op": 11})))
        await writer.drain()
        await _read_ws_frame(reader)  # identify
        writer.write(
            _encode_ws_text(
                json.dumps(
                    {
                        "op": 0,
                        "s": 1,
                        "t": "READY",
                        "d": {
                            "session_id": "sess-comp",
                            "resume_gateway_url": "wss://resume.discord.test",
                        },
                    }
                )
            )
        )
        await writer.drain()
        await asyncio.sleep(0.1)

    server = await asyncio.start_server(_on_conn, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    async with server:

        class DummyHttp:
            token = "Bot test"

        class DummyState:
            heartbeat_timeout = 60.0
            shard_count = 1
            parsers = {"READY": lambda d: None}

            async def call_hooks(self, *args, **kwargs):
                pass

            def _update_references(self, ws):
                pass

            _activity = None
            _status = None
            _intents = None

        class DummyClient:
            http = DummyHttp()
            _connection = DummyState()
            loop = asyncio.get_running_loop()
            _enable_debug_events = False

            def dispatch(self, *args, **kwargs):
                pass

        client = DummyClient()
        gateway_url = yarl.URL(f"ws://127.0.0.1:{port}")
        ws = await DiscordWebSocket.from_client(client, gateway=gateway_url, compress=True)
        await ws.poll_event()  # HEARTBEAT_ACK
        await ws.poll_event()  # READY
        assert ws.session_id == "sess-comp"
        await ws.close()


@pytest.mark.asyncio
async def test_from_client_default_gateway_fallback_on_5xx() -> None:
    async def _on_conn_502(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        await reader.readuntil(b"\r\n\r\n")
        resp = "HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n"
        writer.write(resp.encode("ascii"))
        await writer.drain()

    async def _on_conn_default(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        raw_req = await reader.readuntil(b"\r\n\r\n")
        key = ""
        for line in raw_req.decode("latin1").split("\r\n"):
            if line.lower().startswith("sec-websocket-key:"):
                key = line.split(":", 1)[1].strip()
                break
        resp = (
            "HTTP/1.1 101 Switching Protocols\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            f"Sec-WebSocket-Accept: {_ws_accept_key(key)}\r\n\r\n"
        )
        writer.write(resp.encode("ascii"))
        await writer.drain()
        writer.write(_encode_ws_text(json.dumps({"op": 10, "d": {"heartbeat_interval": 60000}})))
        await writer.drain()
        await _read_ws_frame(reader)  # heartbeat
        writer.write(_encode_ws_text(json.dumps({"op": 11})))
        await writer.drain()
        _, frame_payload = await _read_ws_frame(reader)  # identify
        ident_json = json.loads(frame_payload)
        assert ident_json["op"] == 2  # IDENTIFY, not RESUME
        writer.write(
            _encode_ws_text(
                json.dumps(
                    {
                        "op": 0,
                        "s": 1,
                        "t": "READY",
                        "d": {
                            "session_id": "sess-fallback",
                            "resume_gateway_url": "wss://resume.discord.test",
                        },
                    }
                )
            )
        )
        await writer.drain()
        await asyncio.sleep(0.1)

    server_502 = await asyncio.start_server(_on_conn_502, "127.0.0.1", 0)
    port_502 = server_502.sockets[0].getsockname()[1]

    server_default = await asyncio.start_server(_on_conn_default, "127.0.0.1", 0)
    port_default = server_default.sockets[0].getsockname()[1]

    orig_default = DiscordWebSocket.DEFAULT_GATEWAY
    DiscordWebSocket.DEFAULT_GATEWAY = yarl.URL(f"ws://127.0.0.1:{port_default}")

    try:

        class DummyHttp:
            token = "Bot test"

        class DummyState:
            heartbeat_timeout = 60.0
            shard_count = 1
            parsers = {"READY": lambda d: None}

            async def call_hooks(self, *args, **kwargs):
                pass

            def _update_references(self, ws):
                pass

            _activity = None
            _status = None
            _intents = None

        class DummyClient:
            http = DummyHttp()
            _connection = DummyState()
            loop = asyncio.get_running_loop()
            _enable_debug_events = False

            def dispatch(self, *args, **kwargs):
                pass

        client = DummyClient()
        non_default_url = yarl.URL(f"ws://127.0.0.1:{port_502}")
        ws = await DiscordWebSocket.from_client(
            client,
            gateway=non_default_url,
            session="old-sess",
            sequence=42,
            resume=True,
            compress=True,
        )
        assert ws.gateway == DiscordWebSocket.DEFAULT_GATEWAY
        await ws.poll_event()  # HEARTBEAT_ACK
        await ws.poll_event()  # READY
        assert ws.session_id == "sess-fallback"
        await ws.close()
    finally:
        DiscordWebSocket.DEFAULT_GATEWAY = orig_default
        server_502.close()
        server_default.close()
        await server_502.wait_closed()
        await server_default.wait_closed()


@pytest.mark.asyncio
async def test_from_client_no_fallback_on_4xx_or_when_already_default() -> None:
    async def _on_conn_403(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        await reader.readuntil(b"\r\n\r\n")
        resp = "HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n"
        writer.write(resp.encode("ascii"))
        await writer.drain()

    server_403 = await asyncio.start_server(_on_conn_403, "127.0.0.1", 0)
    port_403 = server_403.sockets[0].getsockname()[1]

    try:

        class DummyHttp:
            token = "Bot test"

        class DummyState:
            heartbeat_timeout = 60.0
            shard_count = 1
            parsers = {}

            async def call_hooks(self, *args, **kwargs):
                pass

            def _update_references(self, ws):
                pass

            _activity = None
            _status = None
            _intents = None

        class DummyClient:
            http = DummyHttp()
            _connection = DummyState()
            loop = asyncio.get_running_loop()
            _enable_debug_events = False

            def dispatch(self, *args, **kwargs):
                pass

        client = DummyClient()
        url_403 = yarl.URL(f"ws://127.0.0.1:{port_403}")
        with pytest.raises(rust_ext.GatewayHandshakeError) as exc_info:
            await DiscordWebSocket.from_client(client, gateway=url_403)
        assert isinstance(exc_info.value, OSError)
        assert "403" in str(exc_info.value)
    finally:
        server_403.close()
        await server_403.wait_closed()


@pytest.mark.asyncio
async def test_close_codes_and_shard_info_is_closed() -> None:
    send_close = asyncio.Event()

    async def handler(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        writer.write(_encode_ws_text(json.dumps({"op": 10, "d": {"heartbeat_interval": 60000}})))
        await writer.drain()
        await _read_ws_frame(reader)
        await send_close.wait()
        writer.write(_encode_ws_close(4004, "Authentication failed"))
        await writer.drain()

    server, port = await _start_ws_server(handler)
    async with server:
        rust_ws = await rust_ext.GatewayClient.connect(f"ws://127.0.0.1:{port}", 5.0)
        ws = DiscordWebSocket(rust_ws, loop=asyncio.get_running_loop())
        ws.shard_id = 2
        ws._discord_parsers = {}

        class ShardStub:
            def __init__(self, ws_obj, shard_id=2):
                self.ws = ws_obj
                self.id = shard_id

        shard_stub = ShardStub(ws)
        from rustcord.shard import ShardInfo

        shard_info = ShardInfo(shard_stub, 4)

        assert shard_info.is_closed() is False
        await ws.poll_event()  # HELLO
        assert shard_info.is_closed() is False

        send_close.set()

        with pytest.raises(ConnectionClosed) as closed_exc:
            await ws.poll_event()  # 4004 close
        assert closed_exc.value.code == 4004
        assert closed_exc.value.reason == "Authentication failed"
        assert closed_exc.value.shard_id == 2
        assert shard_info.is_closed() is True


@pytest.mark.asyncio
async def test_discord_websocket_wait_for_predicate_and_result() -> None:
    class FakeSocket:
        closed = False

    ws = DiscordWebSocket(FakeSocket(), loop=asyncio.get_running_loop())
    ws.shard_id = 0
    ws._discord_parsers = {}

    fut = ws.wait_for(
        "GUILD_MEMBERS_CHUNK",
        lambda d: d.get("nonce") == "target",
        result=lambda d: d["members"],
    )

    # Non-matching event name or predicate must not resolve the future
    await ws.received_message(
        json.dumps(
            {"op": 0, "s": 1, "t": "GUILD_MEMBERS_CHUNK", "d": {"nonce": "other", "members": []}}
        )
    )
    assert not fut.done()
    assert len(ws._dispatch_listeners) == 1

    # Matching event resolves with transformed result and removes listener
    await ws.received_message(
        json.dumps(
            {
                "op": 0,
                "s": 2,
                "t": "GUILD_MEMBERS_CHUNK",
                "d": {"nonce": "target", "members": [1, 2]},
            }
        )
    )
    assert fut.done()
    assert await fut == [1, 2]
    assert len(ws._dispatch_listeners) == 0
