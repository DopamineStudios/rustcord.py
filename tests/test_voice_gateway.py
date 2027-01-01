import asyncio
import struct
import socket
import threading
import pytest
import rustcord
from rustcord._rustcord import VoiceGatewayClient
from rustcord.gateway import DiscordVoiceWebSocket, ConnectionClosed, _RustWebSocketCloseShim

class MockVoiceConnectionState:
    def __init__(self, endpoint="ws://127.0.0.1:0", server_id=12345, user_id=67890, session_id="sess-abc", token="tok", loop=None):
        self.endpoint = endpoint
        self.server_id = server_id
        self.user = type("User", (), {"id": user_id})()
        self.session_id = session_id
        self.token = token
        self.max_dave_protocol_version = 1
        self.dave_session = None
        self.supported_modes = ["aead_aes256_gcm_rtpsize", "xsalsa20_poly1305"]
        self.loop = loop or asyncio.get_running_loop()
        self.voice_client = type("VoiceClient", (), {"loop": self.loop})()
        self.max_heartbeat_timeout = 60.0

        self.udp_server = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.udp_server.bind(("127.0.0.1", 0))
        self.udp_server.settimeout(0.1)
        self.udp_port = self.udp_server.getsockname()[1]

        self.socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.socket.setblocking(False)

        self._listeners = []
        self._listeners_lock = threading.Lock()
        self._stop_event = threading.Event()
        self._closed = False
        self.responder_error = None

        self._udp_thread = threading.Thread(target=self._udp_responder_loop, daemon=True)
        self._udp_thread.start()

    def _udp_responder_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                data, addr = self.udp_server.recvfrom(1024)
            except socket.timeout:
                continue
            except OSError:
                if self._stop_event.is_set():
                    break
                raise

            if not data:
                continue

            try:
                packet = bytearray(74)
                packet[1] = 0x02
                struct.pack_into(">I", packet, 4, 9999)
                ip_bytes = b"127.0.0.1".ljust(64, b"\x00")
                packet[8:72] = ip_bytes
                struct.pack_into(">H", packet, 72, addr[1])
                self.udp_server.sendto(bytes(packet), addr)

                with self._listeners_lock:
                    listeners = list(self._listeners)
                for cb in listeners:
                    cb(bytes(packet))
            except BaseException as exc:
                self.responder_error = exc
                break

    async def close_cleanup(self) -> None:
        self._closed = True
        self._stop_event.set()
        try:
            self.udp_server.close()
        except OSError:
            pass
        try:
            self.socket.close()
        except OSError:
            pass
        await asyncio.to_thread(self._udp_thread.join, 2.0)
        if self.responder_error is not None:
            raise self.responder_error

    async def initial_connection(self, data):
        pass

    async def load_secret_key(self, data):
        self.mode = data["mode"]
        self.secret_key = data["secret_key"]

    async def reinit_dave_session(self):
        pass

    def add_socket_listener(self, cb) -> None:
        with self._listeners_lock:
            self._listeners.append(cb)

    def remove_socket_listener(self, cb) -> None:
        with self._listeners_lock:
            if cb in self._listeners:
                self._listeners.remove(cb)

@pytest.mark.asyncio
async def test_voice_gateway_client_python_lifecycle():
    import websockets

    state = MockVoiceConnectionState()

    async def handler(websocket):
        await websocket.send(rustcord.utils._to_json({"op": 8, "d": {"heartbeat_interval": 100}}))
        async for message in websocket:
            if isinstance(message, str):
                data = rustcord.utils._from_json(message)
                op = data["op"]
                if op == 0:  # Identify
                    await websocket.send(rustcord.utils._to_json({
                        "op": 2,
                        "d": {
                            "ssrc": 9999,
                            "ip": "127.0.0.1",
                            "port": state.udp_port,
                            "modes": ["aead_aes256_gcm_rtpsize"]
                        }
                    }))
                elif op == 1:  # Select Protocol
                    await websocket.send(rustcord.utils._to_json({
                        "op": 4,
                        "d": {
                            "mode": "aead_aes256_gcm_rtpsize",
                            "secret_key": [9, 8, 7, 6],
                            "dave_protocol_version": 1
                        }
                    }))
                    bin_msg = struct.pack(">H", 42) + bytes([25]) + b"dave-payload"
                    await websocket.send(bin_msg)
                elif op == 23:
                    await websocket.close(1000, "bye")
                    break

    server = await websockets.serve(handler, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    state.endpoint = f"ws://127.0.0.1:{port}/"

    ws = await DiscordVoiceWebSocket.from_connection_state(state, seq_ack=41)
    assert ws.seq_ack == 41
    assert ws.open

    try:
        await asyncio.wait_for(ws._poll_rust_event(), timeout=5.0)  # hello
        await asyncio.wait_for(ws._poll_rust_event(), timeout=5.0)  # ready -> discover_ip

        assert state.ip == "127.0.0.1"

        await ws.select_protocol("127.0.0.1", state.udp_port, "aead_aes256_gcm_rtpsize")
        await asyncio.wait_for(ws._poll_rust_event(), timeout=5.0)  # session_description
        assert ws.secret_key == [9, 8, 7, 6]
        assert state.secret_key == [9, 8, 7, 6]

        await asyncio.wait_for(ws._poll_rust_event(), timeout=5.0)  # binary_message (dave frame)
        assert ws.seq_ack == 42
    finally:
        if ws.open:
            await ws.close(1000)
        server.close()
        await server.wait_closed()
        await state.close_cleanup()

@pytest.mark.asyncio
async def test_voice_gateway_resume_lifecycle():
    import websockets

    state = MockVoiceConnectionState()

    async def handler(websocket):
        await websocket.send(rustcord.utils._to_json({"op": 8, "d": {"heartbeat_interval": 100}}))
        async for message in websocket:
            if isinstance(message, str):
                data = rustcord.utils._from_json(message)
                if data["op"] == 7:  # Resume
                    assert data["d"]["seq_ack"] == 41
                    await websocket.send(rustcord.utils._to_json({"op": 9, "d": {}}))
                    await websocket.close(1000, "resumed")
                    break

    server = await websockets.serve(handler, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    state.endpoint = f"ws://127.0.0.1:{port}"

    ws = await DiscordVoiceWebSocket.from_connection_state(state, resume=True, seq_ack=41)
    try:
        await asyncio.wait_for(ws._poll_rust_event(), timeout=5.0)  # hello
        await asyncio.wait_for(ws._poll_rust_event(), timeout=5.0)  # resumed

        with pytest.raises(ConnectionClosed) as exc_info:
            await asyncio.wait_for(ws._poll_rust_event(), timeout=5.0)  # closed
        assert exc_info.value.code == 1000
    finally:
        if ws.open:
            await ws.close(1000)
        server.close()
        await server.wait_closed()
        await state.close_cleanup()

@pytest.mark.asyncio
@pytest.mark.parametrize("close_code", [4000, 4014, 4015, 4021, 4022])
async def test_voice_gateway_close_codes(close_code):
    import websockets

    state = MockVoiceConnectionState()

    async def handler(websocket):
        await websocket.send(rustcord.utils._to_json({"op": 8, "d": {"heartbeat_interval": 100}}))
        async for message in websocket:
            data = rustcord.utils._from_json(message)
            if data["op"] == 0:
                await websocket.close(close_code, "error close")
                break

    server = await websockets.serve(handler, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    state.endpoint = f"ws://127.0.0.1:{port}"

    ws = await DiscordVoiceWebSocket.from_connection_state(state, seq_ack=1)
    try:
        await asyncio.wait_for(ws._poll_rust_event(), timeout=5.0)  # hello
        with pytest.raises(ConnectionClosed) as exc_info:
            await asyncio.wait_for(ws._poll_rust_event(), timeout=5.0)  # closed event
        assert exc_info.value.code == close_code
        assert exc_info.value.reason == "error close"
    finally:
        if ws.open:
            await ws.close(1000)
        server.close()
        await server.wait_closed()
        await state.close_cleanup()

@pytest.mark.asyncio
async def test_voice_gateway_dave_none_and_timeout_and_fallback():
    import websockets

    state = MockVoiceConnectionState()
    state.dave_session = None

    async def handler(websocket):
        await websocket.send(rustcord.utils._to_json({"op": 8, "d": {"heartbeat_interval": 50}}))
        # Send a binary DAVE frame while dave_session is None; seq_ack must still update.
        await websocket.send(struct.pack(">H", 55) + bytes([25]) + b"ignored-dave")
        # Remain silent afterwards so max_heartbeat_timeout triggers TimeoutError.
        await asyncio.sleep(0.5)

    server = await websockets.serve(handler, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    state.endpoint = f"ws://127.0.0.1:{port}"
    state.max_heartbeat_timeout = 0.12

    ws = await DiscordVoiceWebSocket.from_connection_state(state, seq_ack=10)
    try:
        await asyncio.wait_for(ws._poll_rust_event(), timeout=2.0)  # hello
        await asyncio.wait_for(ws._poll_rust_event(), timeout=2.0)  # binary_message (guarded)
        assert ws.seq_ack == 55
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(ws._poll_rust_event(), timeout=0.5)
    finally:
        if ws.open:
            await ws.close(1000)
        server.close()
        await server.wait_closed()
        await state.close_cleanup()

    # Test fallback construction without rust ws
    class MockAiohttpWs:
        closed = True

    fallback_ws = DiscordVoiceWebSocket(MockAiohttpWs(), loop=asyncio.get_running_loop())
    assert fallback_ws._rust_ws is None
    assert not fallback_ws.open

