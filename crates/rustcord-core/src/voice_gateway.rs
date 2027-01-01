use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use parking_lot::Mutex;
use serde_json::Value;
use tokio::sync::{mpsc, Mutex as AsyncMutex};
use tokio::task::JoinHandle;
use tokio::time::{sleep, Instant};
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::Error as WsError;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use futures_util::{SinkExt, StreamExt};

use crate::gateway::GatewayError;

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
    pub closed_by_client: AtomicBool,
}

impl VoiceSharedState {
    pub fn new(initial_seq_ack: i64) -> Self {
        Self {
            open: AtomicBool::new(true),
            close_code: Mutex::new(None),
            seq_ack: AtomicI64::new(initial_seq_ack),
            latency_secs: Mutex::new(f64::INFINITY),
            recent_ack_latencies: Mutex::new(VecDeque::with_capacity(20)),
            secret_key: Mutex::new(None),
            closed_by_client: AtomicBool::new(false),
        }
    }

    pub fn can_handle_close(&self, remote_code: Option<u16>) -> bool {
        if self.closed_by_client.load(Ordering::SeqCst) {
            return false;
        }
        let explicit = *self.close_code.lock();
        let code = explicit.or(remote_code).unwrap_or(1006);
        code != 1000 && code != 4014
    }
}

enum OutboundVoiceMsg {
    Text(String),
    Binary(Vec<u8>),
    Close(u16, String),
}

#[derive(Clone)]
pub struct VoiceGatewayClient {
    outbound_tx: mpsc::UnboundedSender<OutboundVoiceMsg>,
    event_rx: Arc<AsyncMutex<mpsc::UnboundedReceiver<VoiceGatewayEvent>>>,
    shared: Arc<VoiceSharedState>,
    driver_handle: Arc<Mutex<Option<JoinHandle<()>>>>,
}

impl VoiceGatewayClient {
    pub async fn connect(
        url: &str,
        initial_seq_ack: i64,
        max_heartbeat_timeout_secs: f64,
    ) -> Result<Self, GatewayError> {
        let (ws_stream, _resp) = connect_async(url).await.map_err(|err| match err {
            WsError::Http(resp) => GatewayError::Handshake {
                status: resp.status().as_u16(),
                message: resp
                    .status()
                    .canonical_reason()
                    .unwrap_or("HTTP handshake error")
                    .to_string(),
            },
            other => GatewayError::Transport(other.to_string()),
        })?;

        let (mut ws_write, mut ws_read) = ws_stream.split();
        let (outbound_tx, mut outbound_rx) = mpsc::unbounded_channel::<OutboundVoiceMsg>();
        let (event_tx, event_rx) = mpsc::unbounded_channel::<VoiceGatewayEvent>();
        let shared = Arc::new(VoiceSharedState::new(initial_seq_ack));
        let driver_shared = shared.clone();

        let max_timeout = Duration::from_secs_f64(max_heartbeat_timeout_secs.max(0.01));

        let handle = tokio::spawn(async move {
            let mut heartbeat_interval: Option<Duration> = None;
            let mut next_heartbeat_at: Option<Instant> = None;
            let mut last_heartbeat_send: Option<Instant> = None;
            let mut last_recv = Instant::now();

            loop {
                let hb_fut = async {
                    if let Some(at) = next_heartbeat_at {
                        sleep_until_instant(at).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                };

                tokio::select! {
                    biased;

                    maybe_out = outbound_rx.recv() => {
                        match maybe_out {
                            Some(OutboundVoiceMsg::Text(payload)) => {
                                if let Err(e) = ws_write.send(WsMessage::Text(payload)).await {
                                    driver_shared.open.store(false, Ordering::SeqCst);
                                    let code = driver_shared.close_code.lock().unwrap_or(1006);
                                    let _ = event_tx.send(VoiceGatewayEvent::Closed {
                                        code,
                                        reason: e.to_string(),
                                    });
                                    break;
                                }
                            }
                            Some(OutboundVoiceMsg::Binary(payload)) => {
                                if let Err(e) = ws_write.send(WsMessage::Binary(payload)).await {
                                    driver_shared.open.store(false, Ordering::SeqCst);
                                    let code = driver_shared.close_code.lock().unwrap_or(1006);
                                    let _ = event_tx.send(VoiceGatewayEvent::Closed {
                                        code,
                                        reason: e.to_string(),
                                    });
                                    break;
                                }
                            }
                            Some(OutboundVoiceMsg::Close(code, reason)) => {
                                driver_shared.closed_by_client.store(true, Ordering::SeqCst);
                                *driver_shared.close_code.lock() = Some(code);
                                let frame = CloseFrame {
                                    code: CloseCode::from(code),
                                    reason: reason.clone().into(),
                                };
                                let _ = ws_write.send(WsMessage::Close(Some(frame))).await;
                                let _ = ws_write.close().await;
                                driver_shared.open.store(false, Ordering::SeqCst);
                                let _ = event_tx.send(VoiceGatewayEvent::Closed {
                                    code,
                                    reason,
                                });
                                break;
                            }
                            None => {
                                driver_shared.open.store(false, Ordering::SeqCst);
                                break;
                            }
                        }
                    }

                    _ = hb_fut, if next_heartbeat_at.is_some() => {
                        if last_recv.elapsed() > max_timeout {
                            *driver_shared.close_code.lock() = Some(4000);
                            let frame = CloseFrame {
                                code: CloseCode::from(4000),
                                reason: "Heartbeat timeout".into(),
                            };
                            let _ = ws_write.send(WsMessage::Close(Some(frame))).await;
                            let _ = ws_write.close().await;
                            driver_shared.open.store(false, Ordering::SeqCst);
                            let _ = event_tx.send(VoiceGatewayEvent::Timeout);
                            break;
                        }

                        let seq_ack = driver_shared.seq_ack.load(Ordering::SeqCst);
                        let now_ms = SystemTime::now()
                            .duration_since(UNIX_EPOCH)
                            .unwrap_or_default()
                            .as_millis() as u64;
                        let hb = serde_json::json!({
                            "op": 3,
                            "d": {
                                "t": now_ms,
                                "seq_ack": seq_ack
                            }
                        }).to_string();
                        last_heartbeat_send = Some(Instant::now());
                        if let Err(e) = ws_write.send(WsMessage::Text(hb)).await {
                            driver_shared.open.store(false, Ordering::SeqCst);
                            let code = driver_shared.close_code.lock().unwrap_or(1006);
                            let _ = event_tx.send(VoiceGatewayEvent::Closed {
                                code,
                                reason: e.to_string(),
                            });
                            break;
                        }
                        if let Some(iv) = heartbeat_interval {
                            next_heartbeat_at = Some(Instant::now() + iv);
                        }
                    }

                    maybe_msg = ws_read.next() => {
                        match maybe_msg {
                            Some(Ok(WsMessage::Text(text))) => {
                                last_recv = Instant::now();
                                if let Ok(v) = serde_json::from_str::<Value>(&text) {
                                    if let Some(op) = v.get("op").and_then(|o| o.as_u64()) {
                                        if let Some(seq) = v.get("seq").and_then(|s| s.as_i64()) {
                                            driver_shared.seq_ack.store(seq, Ordering::SeqCst);
                                        }
                                        match op {
                                            8 => {
                                                // HELLO
                                                if let Some(d) = v.get("d") {
                                                    let iv_ms = d.get("heartbeat_interval")
                                                        .and_then(|i| i.as_f64())
                                                        .unwrap_or(13750.0);
                                                    let dur = Duration::from_secs_f64((iv_ms / 1000.0).min(5.0).max(0.01));
                                                    heartbeat_interval = Some(dur);
                                                    next_heartbeat_at = Some(Instant::now() + dur);
                                                    let _ = event_tx.send(VoiceGatewayEvent::Hello {
                                                        heartbeat_interval_ms: iv_ms as u64,
                                                        raw_json: text,
                                                    });
                                                }
                                            }
                                            2 => {
                                                // READY
                                                if let Some(d) = v.get("d") {
                                                    let ssrc = d.get("ssrc").and_then(|s| s.as_u64()).unwrap_or(0) as u32;
                                                    let ip = d.get("ip").and_then(|i| i.as_str()).unwrap_or("").to_string();
                                                    let port = d.get("port").and_then(|p| p.as_u64()).unwrap_or(0) as u16;
                                                    let modes = d.get("modes")
                                                        .and_then(|m| m.as_array())
                                                        .map(|arr| arr.iter().filter_map(|x| x.as_str().map(String::from)).collect())
                                                        .unwrap_or_default();
                                                    let _ = event_tx.send(VoiceGatewayEvent::Ready {
                                                        ssrc,
                                                        ip,
                                                        port,
                                                        modes,
                                                        raw_json: text,
                                                    });
                                                }
                                            }
                                            4 => {
                                                // SESSION_DESCRIPTION
                                                if let Some(d) = v.get("d") {
                                                    let mode = d.get("mode").and_then(|m| m.as_str()).unwrap_or("").to_string();
                                                    let secret_key: Vec<u8> = d.get("secret_key")
                                                        .and_then(|k| k.as_array())
                                                        .map(|arr| arr.iter().filter_map(|x| x.as_u64().map(|n| n as u8)).collect())
                                                        .unwrap_or_default();
                                                    let dave_version = d.get("dave_protocol_version")
                                                        .and_then(|v| v.as_u64())
                                                        .unwrap_or(0) as u16;
                                                    *driver_shared.secret_key.lock() = Some(secret_key.clone());
                                                    let _ = event_tx.send(VoiceGatewayEvent::SessionDescription {
                                                        mode,
                                                        secret_key,
                                                        dave_protocol_version: dave_version,
                                                        raw_json: text,
                                                    });
                                                }
                                            }
                                            6 => {
                                                // HEARTBEAT_ACK
                                                let latency = last_heartbeat_send
                                                    .map(|t| t.elapsed().as_secs_f64())
                                                    .unwrap_or(f64::INFINITY);
                                                *driver_shared.latency_secs.lock() = latency;
                                                let mut recent = driver_shared.recent_ack_latencies.lock();
                                                if recent.len() >= 20 {
                                                    recent.pop_front();
                                                }
                                                recent.push_back(latency);
                                                let _ = event_tx.send(VoiceGatewayEvent::HeartbeatAck {
                                                    latency,
                                                    raw_json: text,
                                                });
                                            }
                                            9 => {
                                                // RESUMED
                                                let _ = event_tx.send(VoiceGatewayEvent::Resumed { raw_json: text });
                                            }
                                            _ => {
                                                let _ = event_tx.send(VoiceGatewayEvent::JsonMessage {
                                                    op,
                                                    data_json: v.get("d").map(|d| d.to_string()).unwrap_or_default(),
                                                    raw_json: text,
                                                });
                                            }
                                        }
                                    }
                                }
                            }
                            Some(Ok(WsMessage::Binary(bin))) => {
                                last_recv = Instant::now();
                                if bin.len() >= 3 {
                                    let seq_ack = u16::from_be_bytes([bin[0], bin[1]]);
                                    let op = bin[2];
                                    let payload = bin[3..].to_vec();
                                    driver_shared.seq_ack.store(seq_ack as i64, Ordering::SeqCst);
                                    let _ = event_tx.send(VoiceGatewayEvent::BinaryMessage {
                                        seq_ack,
                                        op,
                                        payload,
                                    });
                                }
                            }
                            Some(Ok(WsMessage::Ping(data))) => {
                                last_recv = Instant::now();
                                let _ = ws_write.send(WsMessage::Pong(data)).await;
                            }
                            Some(Ok(WsMessage::Pong(_))) => {
                                last_recv = Instant::now();
                            }
                            Some(Ok(WsMessage::Close(frame_opt))) => {
                                let code = frame_opt.as_ref().map(|f| u16::from(f.code)).unwrap_or(1000);
                                let reason = frame_opt
                                    .map(|f| f.reason.to_string())
                                    .unwrap_or_default();
                                let mut guard = driver_shared.close_code.lock();
                                if guard.is_none() {
                                    *guard = Some(code);
                                }
                                let final_code = guard.unwrap_or(code);
                                drop(guard);
                                driver_shared.open.store(false, Ordering::SeqCst);
                                let _ = event_tx.send(VoiceGatewayEvent::Closed {
                                    code: final_code,
                                    reason,
                                });
                                break;
                            }
                            Some(Ok(WsMessage::Frame(_))) => {}
                            Some(Err(e)) => {
                                driver_shared.open.store(false, Ordering::SeqCst);
                                let code = driver_shared.close_code.lock().unwrap_or(1006);
                                let _ = event_tx.send(VoiceGatewayEvent::Closed {
                                    code,
                                    reason: e.to_string(),
                                });
                                break;
                            }
                            None => {
                                driver_shared.open.store(false, Ordering::SeqCst);
                                let code = driver_shared.close_code.lock().unwrap_or(1000);
                                let _ = event_tx.send(VoiceGatewayEvent::Closed {
                                    code,
                                    reason: "Connection closed".to_string(),
                                });
                                break;
                            }
                        }
                    }
                }
            }
        });

        Ok(Self {
            outbound_tx,
            event_rx: Arc::new(AsyncMutex::new(event_rx)),
            shared,
            driver_handle: Arc::new(Mutex::new(Some(handle))),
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
        let recent = self.shared.recent_ack_latencies.lock();
        if recent.is_empty() {
            f64::INFINITY
        } else {
            let sum: f64 = recent.iter().sum();
            sum / (recent.len() as f64)
        }
    }

    pub fn close_code(&self) -> Option<u16> {
        *self.shared.close_code.lock()
    }

    pub async fn send_text(&self, payload: String) -> Result<(), GatewayError> {
        self.outbound_tx
            .send(OutboundVoiceMsg::Text(payload))
            .map_err(|_| GatewayError::Transport("Voice gateway outbound channel closed".to_string()))
    }

    pub async fn send_binary(&self, opcode: u8, data: Vec<u8>) -> Result<(), GatewayError> {
        let mut pkt = vec![opcode];
        pkt.extend(data);
        self.outbound_tx
            .send(OutboundVoiceMsg::Binary(pkt))
            .map_err(|_| GatewayError::Transport("Voice gateway outbound channel closed".to_string()))
    }

    pub async fn send_identify(
        &self,
        server_id: &str,
        user_id: &str,
        session_id: &str,
        token: &str,
        max_dave_protocol_version: u16,
    ) -> Result<(), GatewayError> {
        let msg = serde_json::json!({
            "op": 0,
            "d": {
                "server_id": server_id,
                "user_id": user_id,
                "session_id": session_id,
                "token": token,
                "max_dave_protocol_version": max_dave_protocol_version
            }
        }).to_string();
        self.send_text(msg).await
    }

    pub async fn send_resume(
        &self,
        server_id: &str,
        session_id: &str,
        token: &str,
        seq_ack: i64,
    ) -> Result<(), GatewayError> {
        let msg = serde_json::json!({
            "op": 7,
            "d": {
                "server_id": server_id,
                "session_id": session_id,
                "token": token,
                "seq_ack": seq_ack
            }
        }).to_string();
        self.send_text(msg).await
    }

    pub async fn send_select_protocol(
        &self,
        ip: &str,
        port: u16,
        mode: &str,
    ) -> Result<(), GatewayError> {
        let msg = serde_json::json!({
            "op": 1,
            "d": {
                "protocol": "udp",
                "data": {
                    "address": ip,
                    "port": port,
                    "mode": mode
                }
            }
        }).to_string();
        self.send_text(msg).await
    }

    pub async fn send_speaking(
        &self,
        speaking: u8,
        delay: u32,
        ssrc: u32,
    ) -> Result<(), GatewayError> {
        let msg = serde_json::json!({
            "op": 5,
            "d": {
                "speaking": speaking,
                "delay": delay,
                "ssrc": ssrc
            }
        }).to_string();
        self.send_text(msg).await
    }

    pub async fn send_transition_ready(
        &self,
        transition_id: u16,
    ) -> Result<(), GatewayError> {
        let msg = serde_json::json!({
            "op": 23,
            "d": {
                "transition_id": transition_id
            }
        }).to_string();
        self.send_text(msg).await
    }

    pub async fn recv_event(&self) -> Option<VoiceGatewayEvent> {
        let mut rx = self.event_rx.lock().await;
        rx.recv().await
    }

    pub async fn close(&self, code: u16, reason: String) {
        *self.shared.close_code.lock() = Some(code);
        self.shared.open.store(false, Ordering::SeqCst);
        let _ = self.outbound_tx.send(OutboundVoiceMsg::Close(code, reason));
    }
}

impl Drop for VoiceGatewayClient {
    fn drop(&mut self) {
        if Arc::strong_count(&self.driver_handle) == 1 {
            if let Some(handle) = self.driver_handle.lock().take() {
                handle.abort();
            }
        }
    }
}

async fn sleep_until_instant(at: Instant) {
    let now = Instant::now();
    if at > now {
        sleep(at - now).await;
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

            let hello = serde_json::json!({ "op": 8, "d": { "heartbeat_interval": 100.0 } }).to_string();
            ws.send(WsMessage::Text(hello)).await.unwrap();

            let mut saw_binary = false;
            let mut saw_transition_ready = false;
            let mut saw_heartbeat = false;

            while let Some(Ok(msg)) = ws.next().await {
                match msg {
                    WsMessage::Text(text) => {
                        let v: Value = serde_json::from_str(&text).unwrap();
                        let op = v.get("op").and_then(|o| o.as_u64()).unwrap_or(99);
                        if op == 0 {
                            let d = &v["d"];
                            assert!(d["server_id"].is_string(), "server_id must be a JSON string");
                            assert_eq!(d["server_id"].as_str(), Some("1234"));
                            assert!(d["user_id"].is_string(), "user_id must be a JSON string");
                            assert_eq!(d["user_id"].as_str(), Some("5678"));
                            let ready = serde_json::json!({
                                "op": 2,
                                "d": {
                                    "ssrc": 12345,
                                    "ip": "127.0.0.1",
                                    "port": 50000,
                                    "modes": ["xsalsa20_poly1305"]
                                }
                            }).to_string();
                            ws.send(WsMessage::Text(ready)).await.unwrap();
                        } else if op == 1 {
                            let desc = serde_json::json!({
                                "op": 4,
                                "d": {
                                    "mode": "xsalsa20_poly1305",
                                    "secret_key": [1, 2, 3, 4],
                                    "dave_protocol_version": 1
                                }
                            }).to_string();
                            ws.send(WsMessage::Text(desc)).await.unwrap();
                        } else if op == 3 {
                            let d = &v["d"];
                            assert!(d["t"].as_u64().is_some(), "heartbeat d.t must be integer ms");
                            assert_eq!(d["seq_ack"].as_i64(), Some(7), "heartbeat must carry updated seq_ack=7");
                            saw_heartbeat = true;
                            let ack = serde_json::json!({ "op": 6, "d": {} }).to_string();
                            ws.send(WsMessage::Text(ack)).await.unwrap();
                        } else if op == 5 {
                            let mut bin = vec![0, 7]; // seq_ack = 7
                            bin.push(25); // op
                            bin.extend_from_slice(b"test-payload");
                            ws.send(WsMessage::Binary(bin)).await.unwrap();
                        } else if op == 23 {
                            assert_eq!(v["d"]["transition_id"].as_u64(), Some(4));
                            saw_transition_ready = true;
                        }
                    }
                    WsMessage::Binary(bin) => {
                        assert_eq!(bin, vec![26, 1, 2]);
                        saw_binary = true;
                    }
                    WsMessage::Close(_) => break,
                    _ => {}
                }
            }

            assert!(saw_binary, "server never received outgoing binary frame [26, 1, 2]");
            assert!(saw_transition_ready, "server never received op 23 transition_ready");
            assert!(saw_heartbeat, "server never received op 3 heartbeat");
        });

        let url = format!("ws://{}", addr);
        let client = VoiceGatewayClient::connect(&url, -1, 2.0).await.unwrap();

        match client.recv_event().await.unwrap() {
            VoiceGatewayEvent::Hello { heartbeat_interval_ms, .. } => {
                assert_eq!(heartbeat_interval_ms, 100);
            }
            other => panic!("Expected Hello, got {:?}", other),
        }

        client.send_identify("1234", "5678", "sess1", "token1", 1).await.unwrap();

        match client.recv_event().await.unwrap() {
            VoiceGatewayEvent::Ready { ssrc, ip, port, modes, .. } => {
                assert_eq!(ssrc, 12345);
                assert_eq!(ip, "127.0.0.1");
                assert_eq!(port, 50000);
                assert_eq!(modes, vec!["xsalsa20_poly1305".to_string()]);
            }
            other => panic!("Expected Ready, got {:?}", other),
        }

        client.send_select_protocol("127.0.0.1", 50000, "xsalsa20_poly1305").await.unwrap();

        match client.recv_event().await.unwrap() {
            VoiceGatewayEvent::SessionDescription { mode, secret_key, dave_protocol_version, .. } => {
                assert_eq!(mode, "xsalsa20_poly1305");
                assert_eq!(secret_key, vec![1, 2, 3, 4]);
                assert_eq!(dave_protocol_version, 1);
            }
            other => panic!("Expected SessionDescription, got {:?}", other),
        }

        client.send_speaking(1, 0, 12345).await.unwrap();
        client.send_binary(26, vec![1, 2]).await.unwrap();
        client.send_transition_ready(4).await.unwrap();

        let mut got_binary = false;
        let mut got_hb_ack = false;
        while !(got_binary && got_hb_ack) {
            let ev = tokio::time::timeout(Duration::from_secs(5), client.recv_event())
                .await
                .expect("Timed out waiting for BinaryMessage and HeartbeatAck")
                .unwrap();
            match ev {
                VoiceGatewayEvent::BinaryMessage { seq_ack, op, payload } => {
                    assert_eq!(seq_ack, 7);
                    assert_eq!(op, 25);
                    assert_eq!(payload, b"test-payload");
                    assert_eq!(client.seq_ack(), 7);
                    got_binary = true;
                }
                VoiceGatewayEvent::HeartbeatAck { latency, .. } => {
                    assert!(latency.is_finite());
                    got_hb_ack = true;
                }
                other => panic!("Unexpected event: {:?}", other),
            }
        }

        assert!(client.latency().is_finite());
        assert!(client.average_latency().is_finite());

        client.close(1000, "done".to_string()).await;
        server.await.unwrap();
    }

    #[tokio::test]
    async fn test_voice_gateway_resume_and_resumed() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(stream).await.unwrap();

            let hello = serde_json::json!({ "op": 8, "d": { "heartbeat_interval": 1000.0 } }).to_string();
            ws.send(WsMessage::Text(hello)).await.unwrap();

            while let Some(Ok(msg)) = ws.next().await {
                if let WsMessage::Text(text) = msg {
                    if let Ok(v) = serde_json::from_str::<Value>(&text) {
                        if v.get("op").and_then(|o| o.as_u64()) == Some(7) {
                            assert!(v["d"]["server_id"].is_string(), "RESUME server_id must be a JSON string");
                            assert_eq!(v["d"]["server_id"].as_str(), Some("123"));
                            assert_eq!(v["d"]["seq_ack"].as_i64(), Some(5));
                            let resumed = serde_json::json!({ "op": 9, "d": {} }).to_string();
                            ws.send(WsMessage::Text(resumed)).await.unwrap();
                        }
                    }
                }
            }
        });

        let url = format!("ws://{}", addr);
        let client = VoiceGatewayClient::connect(&url, 5, 2.0).await.unwrap();
        assert_eq!(client.seq_ack(), 5);

        let _ = client.recv_event().await.unwrap(); // Hello
        client.send_resume("123", "sess", "tok", 5).await.unwrap();

        match client.recv_event().await.unwrap() {
            VoiceGatewayEvent::Resumed { .. } => {}
            other => panic!("Expected Resumed, got {:?}", other),
        }

        client.close(1000, "done".to_string()).await;
        server.await.unwrap();
    }

    #[tokio::test]
    async fn test_voice_gateway_close_codes() {
        for code in [1000, 4014, 4015, 4021, 4022] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();

            let server = tokio::spawn(async move {
                let (stream, _) = listener.accept().await.unwrap();
                let mut ws = accept_async(stream).await.unwrap();
                let frame = CloseFrame {
                    code: CloseCode::from(code),
                    reason: "test close".into(),
                };
                ws.send(WsMessage::Close(Some(frame))).await.unwrap();
            });

            let url = format!("ws://{}", addr);
            let client = VoiceGatewayClient::connect(&url, -1, 2.0).await.unwrap();

            match client.recv_event().await.unwrap() {
                VoiceGatewayEvent::Closed { code: c, reason } => {
                    assert_eq!(c, code);
                    assert_eq!(reason, "test close");
                }
                other => panic!("Expected Closed, got {:?}", other),
            }

            assert_eq!(client.close_code(), Some(code));
            assert!(!client.is_open());
            server.await.unwrap();
        }
    }

    #[tokio::test]
    async fn test_voice_gateway_heartbeat_timeout() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(stream).await.unwrap();
            let hello = serde_json::json!({ "op": 8, "d": { "heartbeat_interval": 10.0 } }).to_string();
            ws.send(WsMessage::Text(hello)).await.unwrap();
            std::future::pending::<()>().await;
        });

        let url = format!("ws://{}", addr);
        let client = VoiceGatewayClient::connect(&url, -1, 0.05).await.unwrap();

        let mut got_timeout = false;
        while let Some(ev) = client.recv_event().await {
            if let VoiceGatewayEvent::Timeout = ev {
                got_timeout = true;
                break;
            }
        }
        assert!(got_timeout);
        assert!(!client.is_open());
        server.abort();
    }

    #[tokio::test]
    async fn test_voice_gateway_latency_ring_buffer() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(stream).await.unwrap();
            let hello = serde_json::json!({ "op": 8, "d": { "heartbeat_interval": 10.0 } }).to_string();
            ws.send(WsMessage::Text(hello)).await.unwrap();

            while let Some(Ok(msg)) = ws.next().await {
                match msg {
                    WsMessage::Text(text) => {
                        if let Ok(v) = serde_json::from_str::<Value>(&text) {
                            if v.get("op").and_then(|o| o.as_u64()) == Some(3) {
                                let ack = serde_json::json!({ "op": 6, "d": {} }).to_string();
                                ws.send(WsMessage::Text(ack)).await.unwrap();
                            }
                        }
                    }
                    WsMessage::Close(_) => break,
                    _ => {}
                }
            }
        });

        let url = format!("ws://{}", addr);
        let client = VoiceGatewayClient::connect(&url, -1, 2.0).await.unwrap();

        let _ = client.recv_event().await.unwrap(); // Hello

        let mut ack_count = 0usize;
        let mut last_ack_latency = f64::INFINITY;
        while ack_count < 25 {
            let ev = tokio::time::timeout(Duration::from_secs(5), client.recv_event())
                .await
                .expect("Timed out waiting for 25 heartbeat ACKs")
                .unwrap();
            if let VoiceGatewayEvent::HeartbeatAck { latency, .. } = ev {
                assert!(latency.is_finite());
                last_ack_latency = latency;
                ack_count += 1;
            }
        }

        let recent: Vec<f64> = client.shared.recent_ack_latencies.lock().iter().copied().collect();
        assert_eq!(recent.len(), 20, "ring buffer must cap at 20 latencies");
        let expected_avg = recent.iter().sum::<f64>() / 20.0;
        assert!((client.average_latency() - expected_avg).abs() < 1e-12);
        assert_eq!(recent.last().copied(), Some(last_ack_latency));
        assert_eq!(client.latency(), last_ack_latency);

        client.close(1000, "done".to_string()).await;
        server.await.unwrap();
    }

    #[tokio::test]
    async fn test_voice_gateway_top_level_seq_update() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(stream).await.unwrap();
            let hello = serde_json::json!({ "op": 8, "d": { "heartbeat_interval": 1000.0 } }).to_string();
            ws.send(WsMessage::Text(hello)).await.unwrap();
            let msg = serde_json::json!({ "op": 11, "seq": 13, "d": { "user_ids": [] } }).to_string();
            ws.send(WsMessage::Text(msg)).await.unwrap();
            while let Some(Ok(m)) = ws.next().await {
                if matches!(m, WsMessage::Close(_)) {
                    break;
                }
            }
        });

        let url = format!("ws://{}", addr);
        let client = VoiceGatewayClient::connect(&url, 5, 2.0).await.unwrap();
        assert_eq!(client.seq_ack(), 5);

        let _ = client.recv_event().await.unwrap(); // Hello
        match client.recv_event().await.unwrap() {
            VoiceGatewayEvent::JsonMessage { op, .. } => {
                assert_eq!(op, 11);
                assert_eq!(client.seq_ack(), 13);
            }
            other => panic!("Expected JsonMessage op 11, got {:?}", other),
        }

        client.close(1000, "done".to_string()).await;
        server.await.unwrap();
    }
}
