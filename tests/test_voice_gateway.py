import asyncio
import struct
import socket
import pytest
import rustcord
from rustcord._rustcord import VoiceGatewayClient
from rustcord.gateway import DiscordVoiceWebSocket, ConnectionClosed, _RustWebSocketCloseShim

class MockVoiceConnectionState:
    def __init__(self, endpoint="ws://127.0.0.1:0", server_id=12345, user_id=67890, session_id="sess-abc", token="tok"):
        self.endpoint = endpoint
        self.server_id = server_id
        self.user = type("User", (), {"id": user_id})()
        self.session_id = session_id
        self.token = token
        self.max_dave_protocol_version = 1
        self.dave_session = None
        self.supported_modes = ["aead_aes256_gcm_rtpsize", "xsalsa20_poly1305"]
        self.voice_client = type("VoiceClient", (), {"loop": asyncio.get_running_loop()})()
        
        self.udp_server = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.udp_server.bind(("127.0.0.1", 0))
        self.udp_port = self.udp_server.getsockname()[1]

        self.socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.socket.setblocking(False)

        self._listeners = []

        async def udp_responder():
            loop = asyncio.get_running_loop()
            while True:
                try:
                    data, addr = await loop.run_in_executor(None, self.udp_server.recvfrom, 1024)
                    if data:
                        packet = bytearray(74)
                        packet[1] = 0x02
                        struct.pack_into(">I", packet, 4, 9999)
                        ip_bytes = b"127.0.0.1".ljust(64, b"\x00")
                        packet[8:72] = ip_bytes
                        struct.pack_into(">H", packet, 72, addr[1])
                        self.udp_server.sendto(bytes(packet), addr)
                        for cb in list(self._listeners):
                            cb(bytes(packet))
                except Exception:
                    await asyncio.sleep(0.01)
        self._udp_task = asyncio.create_task(udp_responder())

    async def initial_connection(self, data):
        pass

    async def load_secret_key(self, data):
        self.mode = data["mode"]
        self.secret_key = data["secret_key"]

    async def reinit_dave_session(self):
        pass

    def add_socket_listener(self, cb):
        self._listeners.append(cb)

    def remove_socket_listener(self, cb):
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
                    assert isinstance(data["d"]["server_id"], str)
                    assert isinstance(data["d"]["user_id"], str)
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
                elif op == 7:  # Resume
                    await websocket.send(rustcord.utils._to_json({"op": 9, "d": {}}))
                elif op == 3:  # Heartbeat
                    await websocket.send(rustcord.utils._to_json({"op": 6, "d": {}}))
                elif op == 23:
                    await websocket.close(1000, "bye")
                    break

    server = await websockets.serve(handler, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    state.endpoint = f"ws://127.0.0.1:{port}"

    ws = await DiscordVoiceWebSocket.from_connection_state(state, seq_ack=41)
    assert ws.seq_ack == 41
    assert ws.open

    await ws.identify()
    
    await ws._poll_rust_event() # hello
    await ws._poll_rust_event() # ready

    await ws.select_protocol("127.0.0.1", state.udp_port, "aead_aes256_gcm_rtpsize")
    await ws._poll_rust_event() # session_description
    await ws._poll_rust_event() # binary_message (dave frame)

    assert ws.seq_ack == 42

    await ws.close(1000)
    server.close()
    await server.wait_closed()
    state.udp_server.close()
    state.socket.close()
    state._udp_task.cancel()
