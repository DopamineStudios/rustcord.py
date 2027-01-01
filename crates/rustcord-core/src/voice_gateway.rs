use crate::gateway::GatewayError;
use futures_util::{SinkExt, StreamExt};
use parking_lot::Mutex;
use serde_json::Value;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, UNIX_EPOCH};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio_tungstenite::{tungstenite::protocol::Message as WsMessage, MaybeTlsStream, WebSocketStream};

#[derive(Debug, Clone, PartialEq)]
pub enum VoiceGatewayEvent {
    Hello {
        heartbeat_interval_ms: u64,
        raw_json: String,
    },
    Ready {
        ssrc: u32,
        ip: String,
        port: u16,
        modes: Vec<String>,
        raw_json: String,
    },
    SessionDescription {
        mode: String,
        secret_key: Vec<u8>,
        dave_protocol_version: u16,
        raw_json: String,
    },
    HeartbeatAck {
        latency: f64,
        raw_json: String,
    },
    Resumed {
        raw_json: String,
    },
    JsonMessage {
        op: u64,
        data_json: String,
        raw_json: String,
    },
    BinaryMessage {
        seq_ack: u16,
        op: u8,
        payload: Vec<u8>,
    },
    Timeout,
    Closed {
        code: u16,
        reason: String,
    },
}

pub struct VoiceSharedState {
    pub open: AtomicBool,
    pub close_code: Mutex<Option<u16>>,
    pub seq_ack: AtomicI64,
    pub latency_secs: Mutex<f64>,
    pub recent_ack_latencies: Mutex<VecDeque<f64>>,
    pub secret_key: Mutex<Option<Vec<u8>>>,
}

enum OutboundVoiceMsg {
    Text(String),
    Binary(Vec<u8>),
    Close(u16, String),
}

struct VoiceGatewayDriver {
    ws_stream: WebSocketStream<MaybeTlsStream<TcpStream>>,
    shared: Arc<VoiceSharedState>,
    event_tx: mpsc::UnboundedSender<VoiceGatewayEvent>,
    outbound_rx: mpsc::UnboundedReceiver<OutboundVoiceMsg>,
    max_heartbeat_timeout: f64,
}

#[derive(Clone)]
pub struct VoiceGatewayClient {
    shared: Arc<VoiceSharedState>,
    event_rx: Arc<tokio::sync::Mutex<mpsc::UnboundedReceiver<VoiceGatewayEvent>>>,
    outbound_tx: mpsc::UnboundedSender<OutboundVoiceMsg>,
    driver_handle: Arc<tokio::task::JoinHandle<()>>,
}

impl VoiceGatewayClient {
    pub async fn connect(
        url: &str,
        initial_seq_ack: i64,
        max_heartbeat_timeout_secs: f64,
    ) -> Result<Self, GatewayError> {
        let (ws_stream, _) = tokio_tungstenite::connect_async(url).await.map_err(|e| {
            if let tokio_tungstenite::tungstenite::Error::Http(res) = &e {
                GatewayError::Handshake {
                    status: res.status().as_u16(),
                    message: res.body().as_ref().map(|b| String::from_utf8_lossy(b).to_string()).unwrap_or_default(),
                }
            } else {
                GatewayError::Transport(e.to_string())
            }
        })?;

        let shared = Arc::new(VoiceSharedState {
            open: AtomicBool::new(true),
            close_code: Mutex::new(None),
            seq_ack: AtomicI64::new(initial_seq_ack),
            latency_secs: Mutex::new(f64::INFINITY),
            recent_ack_latencies: Mutex::new(VecDeque::with_capacity(20)),
            secret_key: Mutex::new(None),
        });

        let (event_tx, event_rx) = mpsc::unbounded_channel();
        let (outbound_tx, outbound_rx) = mpsc::unbounded_channel();

        let driver = VoiceGatewayDriver {
            ws_stream,
            shared: shared.clone(),
            event_tx,
            outbound_rx,
            max_heartbeat_timeout: max_heartbeat_timeout_secs,
        };

        let handle = tokio::spawn(driver.run());

        Ok(Self {
            shared,
            event_rx: Arc::new(tokio::sync::Mutex::new(event_rx)),
            outbound_tx,
            driver_handle: Arc::new(handle),
        })
    }

    pub fn is_open(&self) -> bool {
        self.shared.open.load(Ordering::SeqCst)
    }

    pub fn seq_ack(&self) -> i64 {
        self.shared.seq_ack.load(Ordering::SeqCst)
    }

    pub fn latency(&self) -> f64 {
        *self.shared.latency_secs.lock()
    }

    pub fn average_latency(&self) -> f64 {
        let lats = self.shared.recent_ack_latencies.lock();
        if lats.is_empty() {
            f64::INFINITY
        } else {
            lats.iter().sum::<f64>() / lats.len() as f64
        }
    }

    pub fn close_code(&self) -> Option<u16> {
        *self.shared.close_code.lock()
    }

    pub async fn send_text(&self, payload: String) -> Result<(), GatewayError> {
        if !self.is_open() {
            return Err(GatewayError::Transport("Voice WebSocket closed".to_string()));
        }
        self.outbound_tx
            .send(OutboundVoiceMsg::Text(payload))
            .map_err(|_| GatewayError::Transport("Failed to send voice outbound text".to_string()))
    }

    pub async fn send_binary(&self, opcode: u8, data: Vec<u8>) -> Result<(), GatewayError> {
        if !self.is_open() {
            return Err(GatewayError::Transport("Voice WebSocket closed".to_string()));
        }
        let mut pkt = vec![opcode];
        pkt.extend_from_slice(&data);
        self.outbound_tx
            .send(OutboundVoiceMsg::Binary(pkt))
            .map_err(|_| GatewayError::Transport("Failed to send voice outbound binary".to_string()))
    }

    pub async fn send_identify(
        &self,
        server_id: &str,
        user_id: &str,
        session_id: &str,
        token: &str,
        max_dave_protocol_version: u16,
    ) -> Result<(), GatewayError> {
        let payload = serde_json::json!({
            "op": 0,
            "d": {
                "server_id": server_id,
                "user_id": user_id,
                "session_id": session_id,
                "token": token,
                "max_dave_protocol_version": max_dave_protocol_version
            }
        })
        .to_string();
        self.send_text(payload).await
    }

    pub async fn send_resume(
        &self,
        server_id: &str,
        session_id: &str,
        token: &str,
        seq_ack: i64,
    ) -> Result<(), GatewayError> {
        let payload = serde_json::json!({
            "op": 7,
            "d": {
                "server_id": server_id,
                "session_id": session_id,
                "token": token,
                "seq_ack": seq_ack
            }
        })
        .to_string();
        self.send_text(payload).await
    }

    pub async fn send_select_protocol(
        &self,
        ip: &str,
        port: u16,
        mode: &str,
    ) -> Result<(), GatewayError> {
        let payload = serde_json::json!({
            "op": 1,
            "d": {
                "protocol": "udp",
                "data": {
                    "address": ip,
                    "port": port,
                    "mode": mode
                }
            }
        })
        .to_string();
        self.send_text(payload).await
    }

    pub async fn send_speaking(&self, speaking: u8, delay: u32, ssrc: u32) -> Result<(), GatewayError> {
        let payload = serde_json::json!({
            "op": 5,
            "d": {
                "speaking": speaking,
                "delay": delay,
                "ssrc": ssrc
            }
        })
        .to_string();
        self.send_text(payload).await
    }

    pub async fn send_transition_ready(&self, transition_id: u16) -> Result<(), GatewayError> {
        let payload = serde_json::json!({
            "op": 23,
            "d": {
                "transition_id": transition_id
            }
        })
        .to_string();
        self.send_text(payload).await
    }

    pub async fn recv_event(&self) -> Option<VoiceGatewayEvent> {
        let mut rx = self.event_rx.lock().await;
        rx.recv().await
    }

    pub async fn close(&self, code: u16, reason: String) {
        self.shared.open.store(false, Ordering::SeqCst);
        let mut cc = self.shared.close_code.lock();
        if cc.is_none() {
            *cc = Some(code);
        }
        let _ = self.outbound_tx.send(OutboundVoiceMsg::Close(code, reason));
    }
}

impl Drop for VoiceGatewayClient {
    fn drop(&mut self) {
        if Arc::strong_count(&self.driver_handle) == 1 {
            self.driver_handle.abort();
        }
    }
}

impl VoiceGatewayDriver {
    async fn run(mut self) {
        let mut heartbeat_interval: Option<Duration> = None;
        let mut next_heartbeat_at: Option<Instant> = None;
        let mut last_heartbeat_send: Option<Instant> = None;
        let mut last_recv = Instant::now();

        loop {
            let heartbeat_timeout = Duration::from_secs_f64(self.max_heartbeat_timeout);
            if last_recv.elapsed() > heartbeat_timeout {
                self.shared.open.store(false, Ordering::SeqCst);
                {
                    let mut cc = self.shared.close_code.lock();
                    if cc.is_none() {
                        *cc = Some(4000);
                    }
                }
                let _ = self.ws_stream.close(Some(tokio_tungstenite::tungstenite::protocol::CloseFrame {
                    code: tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode::Away,
                    reason: "Heartbeat timeout".into(),
                })).await;
                let _ = self.event_tx.send(VoiceGatewayEvent::Timeout);
                break;
            }

            let sleep_dur = match next_heartbeat_at {
                Some(inst) => inst.saturating_duration_since(Instant::now()),
                None => Duration::from_secs(3600),
            };

            tokio::select! {
                biased;

                Some(outbound) = self.outbound_rx.recv() => {
                    match outbound {
                        OutboundVoiceMsg::Text(t) => {
                            if self.ws_stream.send(WsMessage::Text(t)).await.is_err() {
                                break;
                            }
                        }
                        OutboundVoiceMsg::Binary(b) => {
                            if self.ws_stream.send(WsMessage::Binary(b)).await.is_err() {
                                break;
                            }
                        }
                        OutboundVoiceMsg::Close(code, reason) => {
                            let cc = tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode::from(code);
                            let _ = self.ws_stream.close(Some(tokio_tungstenite::tungstenite::protocol::CloseFrame {
                                code: cc,
                                reason: reason.into(),
                            })).await;
                            break;
                        }
                    }
                }

                _ = tokio::time::sleep(sleep_dur), if next_heartbeat_at.is_some() => {
                    if let Some(iv) = heartbeat_interval {
                        let seq_ack = self.shared.seq_ack.load(Ordering::SeqCst);
                        let now_ms = std::time::SystemTime::now()
                            .duration_since(UNIX_EPOCH)
                            .unwrap_or_default()
                            .as_millis() as u64;
                        let hb_msg = serde_json::json!({
                            "op": 3,
                            "d": {
                                "t": now_ms,
                                "seq_ack": seq_ack
                            }
                        })
                        .to_string();

                        last_heartbeat_send = Some(Instant::now());
                        next_heartbeat_at = Some(Instant::now() + iv);

                        if self.ws_stream.send(WsMessage::Text(hb_msg)).await.is_err() {
                            break;
                        }
                    }
                }

                msg_opt = self.ws_stream.next() => {
                    match msg_opt {
                        Some(Ok(msg)) => {
                            last_recv = Instant::now();
                            match msg {
                                WsMessage::Text(text) => {
                                    if let Ok(v) = serde_json::from_str::<Value>(&text) {
                                        if let Some(seq) = v.get("seq").and_then(|s| s.as_i64()) {
                                            self.shared.seq_ack.store(seq, Ordering::SeqCst);
                                        }
                                        let op = v.get("op").and_then(|o| o.as_u64()).unwrap_or(999);
                                        match op {
                                            8 => {
                                                if let Some(d) = v.get("d") {
                                                    let iv_ms = d.get("heartbeat_interval")
                                                        .and_then(|iv| iv.as_f64())
                                                        .unwrap_or(13750.0);
                                                    let iv = Duration::from_secs_f64((iv_ms / 1000.0).min(5.0).max(0.01));
                                                    heartbeat_interval = Some(iv);
                                                    next_heartbeat_at = Some(Instant::now() + iv);
                                                    let _ = self.event_tx.send(VoiceGatewayEvent::Hello {
                                                        heartbeat_interval_ms: iv_ms as u64,
                                                        raw_json: text.clone(),
                                                    });
                                                }
                                            }
                                            6 => {
                                                let lat = last_heartbeat_send
                                                    .map(|t| t.elapsed().as_secs_f64())
                                                    .unwrap_or(0.01);
                                                *self.shared.latency_secs.lock() = lat;
                                                {
                                                    let mut lats = self.shared.recent_ack_latencies.lock();
                                                    if lats.len() >= 20 {
                                                        lats.pop_front();
                                                    }
                                                    lats.push_back(lat);
                                                }
                                                let _ = self.event_tx.send(VoiceGatewayEvent::HeartbeatAck {
                                                    latency: lat,
                                                    raw_json: text.clone(),
                                                });
                                            }
                                            2 => {
                                                if let Some(d) = v.get("d") {
                                                    let ssrc = d.get("ssrc").and_then(|s| s.as_u64()).unwrap_or(0) as u32;
                                                    let ip = d.get("ip").and_then(|s| s.as_str()).unwrap_or("").to_string();
                                                    let port = d.get("port").and_then(|s| s.as_u64()).unwrap_or(0) as u16;
                                                    let modes = d.get("modes")
                                                        .and_then(|m| m.as_array())
                                                        .map(|arr| arr.iter().filter_map(|x| x.as_str().map(String::from)).collect())
                                                        .unwrap_or_default();
                                                    let _ = self.event_tx.send(VoiceGatewayEvent::Ready {
                                                        ssrc,
                                                        ip,
                                                        port,
                                                        modes,
                                                        raw_json: text.clone(),
                                                    });
                                                }
                                            }
                                            4 => {
                                                if let Some(d) = v.get("d") {
                                                    let mode = d.get("mode").and_then(|s| s.as_str()).unwrap_or("").to_string();
                                                    let secret_key_arr = d.get("secret_key").and_then(|s| s.as_array());
                                                    let secret_key: Vec<u8> = secret_key_arr
                                                        .map(|arr| arr.iter().filter_map(|x| x.as_u64().map(|n| n as u8)).collect())
                                                        .unwrap_or_default();
                                                    let dave_version = d.get("dave_protocol_version")
                                                        .and_then(|s| s.as_u64())
                                                        .unwrap_or(0) as u16;
                                                    *self.shared.secret_key.lock() = Some(secret_key.clone());
                                                    let _ = self.event_tx.send(VoiceGatewayEvent::SessionDescription {
                                                        mode,
                                                        secret_key,
                                                        dave_protocol_version: dave_version,
                                                        raw_json: text.clone(),
                                                    });
                                                }
                                            }
                                            9 => {
                                                let _ = self.event_tx.send(VoiceGatewayEvent::Resumed {
                                                    raw_json: text.clone(),
                                                });
                                            }
                                            _ => {
                                                let data_json = v.get("d").map(|d| d.to_string()).unwrap_or_default();
                                                let _ = self.event_tx.send(VoiceGatewayEvent::JsonMessage {
                                                    op,
                                                    data_json,
                                                    raw_json: text.clone(),
                                                });
                                            }
                                        }
                                    }
                                }
                                WsMessage::Binary(bin) => {
                                    if bin.len() >= 3 {
                                        let seq_ack = u16::from_be_bytes([bin[0], bin[1]]);
                                        let op = bin[2];
                                        let payload = bin[3..].to_vec();
                                        self.shared.seq_ack.store(seq_ack as i64, Ordering::SeqCst);
                                        let _ = self.event_tx.send(VoiceGatewayEvent::BinaryMessage {
                                            seq_ack,
                                            op,
                                            payload,
                                        });
                                    }
                                }
                                WsMessage::Ping(data) => {
                                    let _ = self.ws_stream.send(WsMessage::Pong(data)).await;
                                }
                                WsMessage::Close(frame_opt) => {
                                    let code = frame_opt.as_ref().map(|f| f.code.into()).unwrap_or(1000);
                                    let reason = frame_opt.as_ref().map(|f| f.reason.to_string()).unwrap_or_default();
                                    {
                                        let mut cc = self.shared.close_code.lock();
                                        if cc.is_none() {
                                            *cc = Some(code);
                                        }
                                    }
                                    self.shared.open.store(false, Ordering::SeqCst);
                                    let _ = self.event_tx.send(VoiceGatewayEvent::Closed { code, reason });
                                    break;
                                }
                                _ => {}
                            }
                        }
                        Some(Err(_)) | None => {
                            let code = 1006;
                            let reason = "Connection lost".to_string();
                            {
                                let mut cc = self.shared.close_code.lock();
                                if cc.is_none() {
                                    *cc = Some(code);
                                }
                            }
                            self.shared.open.store(false, Ordering::SeqCst);
                            let _ = self.event_tx.send(VoiceGatewayEvent::Closed { code, reason });
                            break;
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;
    use tokio_tungstenite::accept_async;

    #[tokio::test]
    async fn test_voice_gateway_lifecycle_and_events() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(stream).await.unwrap();

            let hello = serde_json::json!({
                "op": 8,
                "d": { "heartbeat_interval": 50 }
            })
            .to_string();
            ws.send(WsMessage::Text(hello)).await.unwrap();

            while let Some(Ok(msg)) = ws.next().await {
                if let WsMessage::Text(text) = msg {
                    let v: Value = serde_json::from_str(&text).unwrap();
                    let op = v["op"].as_u64().unwrap();
                    if op == 0 {
                        let d = &v["d"];
                        assert!(d["server_id"].is_string());
                        assert!(d["user_id"].is_string());

                        let ready = serde_json::json!({
                            "op": 2,
                            "d": {
                                "ssrc": 12345,
                                "ip": "127.0.0.1",
                                "port": 50000,
                                "modes": ["aead_aes256_gcm_rtpsize"]
                            }
                        })
                        .to_string();
                        ws.send(WsMessage::Text(ready)).await.unwrap();
                    } else if op == 1 {
                        let desc = serde_json::json!({
                            "op": 4,
                            "d": {
                                "mode": "aead_aes256_gcm_rtpsize",
                                "secret_key": [1, 2, 3, 4],
                                "dave_protocol_version": 1
                            }
                        })
                        .to_string();
                        ws.send(WsMessage::Text(desc)).await.unwrap();

                        let mut bin_pkt = vec![0u8, 7u8, 25u8];
                        bin_pkt.extend_from_slice(b"test-payload");
                        ws.send(WsMessage::Binary(bin_pkt)).await.unwrap();
                    } else if op == 5 {
                        let ack = serde_json::json!({
                            "op": 6,
                            "d": {}
                        })
                        .to_string();
                        ws.send(WsMessage::Text(ack)).await.unwrap();
                    } else if op == 3 {
                        let ack = serde_json::json!({
                            "op": 6,
                            "d": {}
                        })
                        .to_string();
                        ws.send(WsMessage::Text(ack)).await.unwrap();
                    } else if op == 23 {
                        ws.close(None).await.unwrap();
                        break;
                    }
                }
            }
        });

        let client = VoiceGatewayClient::connect(&format!("ws://{}", addr), -1, 2.0)
            .await
            .unwrap();

        match client.recv_event().await.unwrap() {
            VoiceGatewayEvent::Hello { heartbeat_interval_ms, .. } => {
                assert_eq!(heartbeat_interval_ms, 50);
            }
            other => panic!("Expected Hello, got {:?}", other),
        }

        client
            .send_identify("123", "456", "sess-abc", "tok", 1)
            .await
            .unwrap();

        match client.recv_event().await.unwrap() {
            VoiceGatewayEvent::Ready { ssrc, ip, port, modes, .. } => {
                assert_eq!(ssrc, 12345);
                assert_eq!(ip, "127.0.0.1");
                assert_eq!(port, 50000);
                assert_eq!(modes, vec!["aead_aes256_gcm_rtpsize"]);
            }
            other => panic!("Expected Ready, got {:?}", other),
        }

        client
            .send_select_protocol("127.0.0.1", 50000, "aead_aes256_gcm_rtpsize")
            .await
            .unwrap();

        match client.recv_event().await.unwrap() {
            VoiceGatewayEvent::SessionDescription { mode, secret_key, dave_protocol_version, .. } => {
                assert_eq!(mode, "aead_aes256_gcm_rtpsize");
                assert_eq!(secret_key, vec![1, 2, 3, 4]);
                assert_eq!(dave_protocol_version, 1);
            }
            other => panic!("Expected SessionDescription, got {:?}", other),
        }

        match client.recv_event().await.unwrap() {
            VoiceGatewayEvent::BinaryMessage { seq_ack, op, payload } => {
                assert_eq!(seq_ack, 7);
                assert_eq!(op, 25);
                assert_eq!(payload, b"test-payload");
                assert_eq!(client.seq_ack(), 7);
            }
            other => panic!("Expected BinaryMessage, got {:?}", other),
        }

        client.send_speaking(1, 0, 12345).await.unwrap();
        match client.recv_event().await.unwrap() {
            VoiceGatewayEvent::HeartbeatAck { .. } => {}
            other => panic!("Expected HeartbeatAck, got {:?}", other),
        }

        assert!(client.latency().is_finite());
        assert!(client.average_latency().is_finite());

        client.send_transition_ready(10).await.unwrap();

        match client.recv_event().await.unwrap() {
            VoiceGatewayEvent::Closed { code, .. } => {
                assert_eq!(code, 1000);
            }
            other => panic!("Expected Closed, got {:?}", other),
        }

        server.await.unwrap();
    }
}
