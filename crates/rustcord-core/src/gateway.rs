use flate2::{Decompress, FlushDecompress, Status};
use zstd::stream::raw::Operation;
use futures_util::{SinkExt, StreamExt};
use parking_lot::Mutex;
use serde_json::Value;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tokio::sync::{mpsc, Mutex as AsyncMutex};
use tokio::task::JoinHandle;
use tokio::time::{sleep, Duration, Instant};
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::{Error as WsError, Message as WsMessage};

const ZLIB_SUFFIX: [u8; 4] = [0x00, 0x00, 0xff, 0xff];

#[derive(Debug, Clone)]
pub enum GatewayError {
    Handshake { status: u16, message: String },
    Transport(String),
    Closed { code: u16, reason: String },
    Json(String),
}

impl std::fmt::Display for GatewayError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            GatewayError::Handshake { status, message } => {
                write!(f, "WebSocket handshake failed ({}): {}", status, message)
            }
            GatewayError::Transport(e) => write!(f, "WebSocket transport error: {}", e),
            GatewayError::Closed { code, reason } => {
                write!(f, "WebSocket closed ({}): {}", code, reason)
            }
            GatewayError::Json(e) => write!(f, "Gateway JSON error: {}", e),
        }
    }
}

impl std::error::Error for GatewayError {}

#[derive(Debug, Clone, PartialEq)]
pub enum GatewayEvent {
    Hello {
        heartbeat_interval_ms: u64,
        raw_json: String,
    },
    Dispatch {
        event: String,
        data_json: String,
        raw_json: String,
        sequence: Option<u64>,
    },
    HeartbeatAck {
        latency: f64,
        raw_json: String,
    },
    Reconnect {
        resume: bool,
    },
    Timeout,
    Closed {
        code: u16,
        reason: String,
        can_reconnect: bool,
    },
}

#[derive(Debug)]
struct RateLimiterState {
    remaining: u32,
    window_start: Option<Instant>,
}

#[derive(Debug, Clone)]
pub struct GatewayRateLimiter {
    max_count: u32,
    window: Duration,
    state: Arc<Mutex<RateLimiterState>>,
}

impl GatewayRateLimiter {
    pub fn new(max_count: u32, window_secs: f64) -> Self {
        Self {
            max_count,
            window: Duration::from_secs_f64(window_secs.max(0.0)),
            state: Arc::new(Mutex::new(RateLimiterState {
                remaining: max_count,
                window_start: None,
            })),
        }
    }

    pub fn is_ratelimited(&self) -> bool {
        let st = self.state.lock();
        let Some(start) = st.window_start else {
            return false;
        };
        if Instant::now().duration_since(start) >= self.window {
            return false;
        }
        st.remaining == 0
    }

    pub async fn acquire(&self) {
        loop {
            let wait_dur = {
                let mut st = self.state.lock();
                let now = Instant::now();
                match st.window_start {
                    None => {
                        st.window_start = Some(now);
                        st.remaining = self.max_count.saturating_sub(1);
                        None
                    }
                    Some(start) if now.duration_since(start) >= self.window => {
                        st.window_start = Some(now);
                        st.remaining = self.max_count.saturating_sub(1);
                        None
                    }
                    Some(start) if st.remaining == 0 => {
                        Some(self.window.saturating_sub(now.duration_since(start)))
                    }
                    Some(_) => {
                        st.remaining -= 1;
                        None
                    }
                }
            };
            match wait_dur {
                Some(d) if !d.is_zero() => sleep(d).await,
                Some(_) => continue,
                None => return,
            }
        }
    }
}

enum OutboundMsg {
    Text(String),
    Heartbeat(String),
    Close(u16, String),
}

struct GatewaySharedState {
    open: AtomicBool,
    closed_by_client: AtomicBool,
    close_code: Mutex<Option<u16>>,
    sequence: Mutex<Option<u64>>,
    session_id: Mutex<Option<String>>,
    latency_secs: Mutex<f64>,
    ratelimiter: GatewayRateLimiter,
}

impl GatewaySharedState {
    fn new(max_events: u32, window_secs: f64) -> Self {
        Self {
            open: AtomicBool::new(true),
            closed_by_client: AtomicBool::new(false),
            close_code: Mutex::new(None),
            sequence: Mutex::new(None),
            session_id: Mutex::new(None),
            latency_secs: Mutex::new(f64::INFINITY),
            ratelimiter: GatewayRateLimiter::new(max_events, window_secs),
        }
    }

    fn can_handle_close(&self, remote_code: Option<u16>) -> bool {
        let explicit = *self.close_code.lock();
        let code = explicit.or(remote_code).unwrap_or(1006);
        let is_improper_close = explicit.is_none() && remote_code == Some(1000);
        is_improper_close || !matches!(code, 1000 | 4004 | 4010 | 4011 | 4012 | 4013 | 4014)
    }
}

struct NoStreamDecompressor;

impl StreamDecompressor for NoStreamDecompressor {
    fn decompress(&mut self, data: &[u8]) -> Result<Option<String>, GatewayError> {
        String::from_utf8(data.to_vec())
            .map(Some)
            .map_err(|e| GatewayError::Transport(format!("Invalid UTF-8 in gateway payload: {}", e)))
    }

    #[allow(dead_code)]
    fn reset(&mut self) -> Result<(), GatewayError> {
        Ok(())
    }
}

trait StreamDecompressor: Send {
    fn decompress(&mut self, data: &[u8]) -> Result<Option<String>, GatewayError>;
    fn reset(&mut self) -> Result<(), GatewayError>;
}

struct ZlibStreamDecompressor {
    decompressor: Decompress,
    buffer: Vec<u8>,
}

impl ZlibStreamDecompressor {
    fn new() -> Self {
        Self {
            decompressor: Decompress::new(true),
            buffer: Vec::new(),
        }
    }
}

impl StreamDecompressor for ZlibStreamDecompressor {
    fn decompress(&mut self, data: &[u8]) -> Result<Option<String>, GatewayError> {
        self.buffer.extend_from_slice(data);
        if self.buffer.len() < 4 || self.buffer[self.buffer.len() - 4..] != ZLIB_SUFFIX {
            return Ok(None);
        }

        let mut output = Vec::with_capacity(self.buffer.len() * 4 + 256);
        let mut offset = 0usize;

        while offset < self.buffer.len() {
            let before_in = self.decompressor.total_in();
            let before_out = self.decompressor.total_out();
            let status = self
                .decompressor
                .decompress_vec(&self.buffer[offset..], &mut output, FlushDecompress::Sync)
                .map_err(|e| GatewayError::Transport(format!("zlib decompression error: {}", e)))?;

            let consumed = (self.decompressor.total_in() - before_in) as usize;
            let produced = (self.decompressor.total_out() - before_out) as usize;
            offset += consumed;

            if status == Status::StreamEnd {
                break;
            }
            if offset >= self.buffer.len() && produced == 0 {
                break;
            }
            if output.len() == output.capacity() {
                output.reserve(output.capacity().max(1024));
            } else if consumed == 0 && produced == 0 {
                break;
            }
        }

        self.buffer.clear();
        String::from_utf8(output)
            .map(Some)
            .map_err(|e| GatewayError::Transport(format!("Invalid UTF-8 in gateway payload: {}", e)))
    }

    #[allow(dead_code)]
    fn reset(&mut self) -> Result<(), GatewayError> {
        self.decompressor.reset(true);
        self.buffer.clear();
        Ok(())
    }
}

struct ZstdStreamDecompressor {
    decoder: zstd::stream::raw::Decoder<'static>,
}

impl ZstdStreamDecompressor {
    fn new() -> Result<Self, GatewayError> {
        let decoder = zstd::stream::raw::Decoder::new()
            .map_err(|e| GatewayError::Transport(format!("zstd decoder init error: {}", e)))?;
        Ok(Self { decoder })
    }
}

impl StreamDecompressor for ZstdStreamDecompressor {
    fn decompress(&mut self, data: &[u8]) -> Result<Option<String>, GatewayError> {
        let mut in_buf = zstd::stream::raw::InBuffer::around(data);
        let mut output: Vec<u8> = Vec::with_capacity(data.len().saturating_mul(4).max(256));

        loop {
            if output.capacity() - output.len() < 4096 {
                output.reserve(4096);
            }

            let cap = output.capacity();
            let len = output.len();
            let mut scratch = vec![0u8; cap - len];
            let mut out_buf = zstd::stream::raw::OutBuffer::around(&mut scratch[..]);

            let hint = self
                .decoder
                .run(&mut in_buf, &mut out_buf)
                .map_err(|e| GatewayError::Transport(format!("zstd decompression error: {}", e)))?;

            let produced = out_buf.pos();
            let filled_output = produced == scratch.len();
            output.extend_from_slice(&scratch[..produced]);

            let input_done = in_buf.pos() == data.len();
            if input_done && (!filled_output || hint == 0) {
                break;
            }
        }

        if output.is_empty() {
            return Ok(None);
        }

        let s = String::from_utf8(output)
            .map_err(|e| GatewayError::Transport(format!("Invalid UTF-8 in gateway payload: {}", e)))?;
        Ok(Some(s))
    }

    #[allow(dead_code)]
    fn reset(&mut self) -> Result<(), GatewayError> {
        self.decoder
            .reinit()
            .map_err(|e| GatewayError::Transport(format!("zstd reset error: {}", e)))?;
        Ok(())
    }
}

enum TransportDecompressor {
    None(NoStreamDecompressor),
    ZlibStream(ZlibStreamDecompressor),
    ZstdStream(ZstdStreamDecompressor),
}

impl TransportDecompressor {
    fn new(compress_param: Option<&str>) -> Result<Self, GatewayError> {
        match compress_param {
            Some("none") | Some("false") => Ok(TransportDecompressor::None(NoStreamDecompressor)),
            None | Some("zlib-stream") | Some("") => Ok(TransportDecompressor::ZlibStream(ZlibStreamDecompressor::new())),
            Some("zstd-stream") => Ok(TransportDecompressor::ZstdStream(ZstdStreamDecompressor::new()?)),
            Some(other) => Err(GatewayError::Handshake {
                status: 400,
                message: format!("Unsupported compression mode: {}", other),
            }),
        }
    }

    fn decompress(&mut self, data: &[u8]) -> Result<Option<String>, GatewayError> {
        match self {
            TransportDecompressor::None(d) => d.decompress(data),
            TransportDecompressor::ZlibStream(d) => d.decompress(data),
            TransportDecompressor::ZstdStream(d) => d.decompress(data),
        }
    }

    #[allow(dead_code)]
    fn reset(&mut self) -> Result<(), GatewayError> {
        match self {
            TransportDecompressor::None(d) => d.reset(),
            TransportDecompressor::ZlibStream(d) => d.reset(),
            TransportDecompressor::ZstdStream(d) => d.reset(),
        }
    }
}

#[derive(Clone)]
pub struct GatewayClient {
    outbound_tx: mpsc::UnboundedSender<OutboundMsg>,
    event_rx: Arc<AsyncMutex<mpsc::UnboundedReceiver<GatewayEvent>>>,
    shared: Arc<GatewaySharedState>,
    driver_handle: Arc<Mutex<Option<JoinHandle<()>>>>,
}

impl GatewayClient {
    pub async fn connect(
        url: &str,
        max_heartbeat_timeout_secs: f64,
    ) -> Result<Self, GatewayError> {
        Self::connect_with_compression(url, max_heartbeat_timeout_secs, None, 120, 60.0).await
    }

    pub async fn connect_with_ratelimit(
        url: &str,
        max_heartbeat_timeout_secs: f64,
        max_events: u32,
        window_secs: f64,
    ) -> Result<Self, GatewayError> {
        Self::connect_with_compression(url, max_heartbeat_timeout_secs, None, max_events, window_secs).await
    }

    pub async fn connect_with_compression(
        url: &str,
        max_heartbeat_timeout_secs: f64,
        compress: Option<&str>,
        max_events: u32,
        window_secs: f64,
    ) -> Result<Self, GatewayError> {
        let parsed_url = reqwest::Url::parse(url).map_err(|e| GatewayError::Handshake {
            status: 400,
            message: format!("Invalid URL: {}", e),
        })?;

        let compress_str = match compress {
            Some(s) => Some(s.to_string()),
            None => parsed_url
                .query_pairs()
                .find(|(k, _)| k == "compress")
                .map(|(_, v)| v.into_owned()),
        };

        let decompressor = TransportDecompressor::new(compress_str.as_deref())?;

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
        let (outbound_tx, mut outbound_rx) = mpsc::unbounded_channel::<OutboundMsg>();
        let (event_tx, event_rx) = mpsc::unbounded_channel::<GatewayEvent>();
        let shared = Arc::new(GatewaySharedState::new(max_events, window_secs));
        let driver_shared = shared.clone();

        let max_timeout = Duration::from_secs_f64(max_heartbeat_timeout_secs.max(1.0));

        let handle = tokio::spawn(async move {
            let mut decompressor = decompressor;
            let mut heartbeat_interval: Option<Duration> = None;
            let mut next_heartbeat_at: Option<Instant> = None;
            let mut last_recv = Instant::now();
            let mut last_heartbeat_send: Option<Instant> = None;

            loop {
                let hb_fut = async {
                    if let Some(deadline) = next_heartbeat_at {
                        tokio::time::sleep_until(deadline).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                };

                tokio::select! {
                    biased;

                    maybe_out = outbound_rx.recv() => {
                        match maybe_out {
                            Some(OutboundMsg::Text(payload)) | Some(OutboundMsg::Heartbeat(payload)) => {
                                if let Err(e) = ws_write.send(WsMessage::Text(payload)).await {
                                    driver_shared.open.store(false, Ordering::SeqCst);
                                    let can_reconnect = driver_shared.can_handle_close(None);
                                    let code = driver_shared.close_code.lock().unwrap_or(1006);
                                    let _ = event_tx.send(GatewayEvent::Closed {
                                        code,
                                        reason: e.to_string(),
                                        can_reconnect,
                                    });
                                    break;
                                }
                            }
                            Some(OutboundMsg::Close(code, reason)) => {
                                driver_shared.closed_by_client.store(true, Ordering::SeqCst);
                                *driver_shared.close_code.lock() = Some(code);
                                let frame = CloseFrame {
                                    code: CloseCode::from(code),
                                    reason: reason.clone().into(),
                                };
                                let _ = ws_write.send(WsMessage::Close(Some(frame))).await;
                                let _ = ws_write.close().await;
                                driver_shared.open.store(false, Ordering::SeqCst);
                                let can_reconnect = driver_shared.can_handle_close(Some(code));
                                let _ = event_tx.send(GatewayEvent::Closed {
                                    code,
                                    reason,
                                    can_reconnect,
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
                            let _ = event_tx.send(GatewayEvent::Timeout);
                            break;
                        }

                        let seq = *driver_shared.sequence.lock();
                        let hb = serde_json::json!({ "op": 1, "d": seq }).to_string();
                        last_heartbeat_send = Some(Instant::now());
                        if let Err(e) = ws_write.send(WsMessage::Text(hb)).await {
                            driver_shared.open.store(false, Ordering::SeqCst);
                            let can_reconnect = driver_shared.can_handle_close(None);
                            let _ = event_tx.send(GatewayEvent::Closed {
                                code: 1006,
                                reason: e.to_string(),
                                can_reconnect,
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
                                if let Some(control) = handle_gateway_payload(
                                    &text,
                                    &driver_shared,
                                    &event_tx,
                                    &mut ws_write,
                                    &mut heartbeat_interval,
                                    &mut next_heartbeat_at,
                                    &mut last_heartbeat_send,
                                ).await {
                                    if control == DriverControl::Stop {
                                        driver_shared.open.store(false, Ordering::SeqCst);
                                        break;
                                    }
                                }
                            }
                            Some(Ok(WsMessage::Binary(bin))) => {
                                last_recv = Instant::now();
                                match decompressor.decompress(&bin) {
                                    Ok(Some(text)) => {
                                        if let Some(control) = handle_gateway_payload(
                                            &text,
                                            &driver_shared,
                                            &event_tx,
                                            &mut ws_write,
                                            &mut heartbeat_interval,
                                            &mut next_heartbeat_at,
                                            &mut last_heartbeat_send,
                                        ).await {
                                            if control == DriverControl::Stop {
                                                driver_shared.open.store(false, Ordering::SeqCst);
                                                break;
                                            }
                                        }
                                    }
                                    Ok(None) => {}
                                    Err(e) => {
                                        driver_shared.open.store(false, Ordering::SeqCst);
                                        let can_reconnect = driver_shared.can_handle_close(Some(4000));
                                        if driver_shared.close_code.lock().is_none() {
                                            *driver_shared.close_code.lock() = Some(4000);
                                        }
                                        let _ = event_tx.send(GatewayEvent::Closed {
                                            code: 4000,
                                            reason: e.to_string(),
                                            can_reconnect,
                                        });
                                        break;
                                    }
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
                                let can_reconnect = driver_shared.can_handle_close(Some(code));
                                if driver_shared.close_code.lock().is_none() {
                                    *driver_shared.close_code.lock() = Some(code);
                                }
                                driver_shared.open.store(false, Ordering::SeqCst);
                                let _ = event_tx.send(GatewayEvent::Closed {
                                    code,
                                    reason,
                                    can_reconnect,
                                });
                                break;
                            }
                            Some(Ok(WsMessage::Frame(_))) => {}
                            Some(Err(e)) => {
                                driver_shared.open.store(false, Ordering::SeqCst);
                                let can_reconnect = driver_shared.can_handle_close(None);
                                let code = if let Some(c) = *driver_shared.close_code.lock() { c } else { 1006 };
                                if driver_shared.close_code.lock().is_none() {
                                    *driver_shared.close_code.lock() = Some(code);
                                }
                                let _ = event_tx.send(GatewayEvent::Closed {
                                    code,
                                    reason: e.to_string(),
                                    can_reconnect,
                                });
                                break;
                            }
                            None => {
                                driver_shared.open.store(false, Ordering::SeqCst);
                                let can_reconnect = driver_shared.can_handle_close(Some(1000));
                                if driver_shared.close_code.lock().is_none() {
                                    *driver_shared.close_code.lock() = Some(1000);
                                }
                                let _ = event_tx.send(GatewayEvent::Closed {
                                    code: 1000,
                                    reason: String::new(),
                                    can_reconnect,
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

    pub fn is_ratelimited(&self) -> bool {
        self.shared.ratelimiter.is_ratelimited()
    }

    pub fn latency(&self) -> f64 {
        *self.shared.latency_secs.lock()
    }

    pub fn sequence(&self) -> Option<u64> {
        *self.shared.sequence.lock()
    }

    pub fn close_code(&self) -> Option<u16> {
        *self.shared.close_code.lock()
    }

    pub fn session_id(&self) -> Option<String> {
        self.shared.session_id.lock().clone()
    }

    pub async fn send_text(&self, payload: String) -> Result<(), GatewayError> {
        if !self.is_open() {
            return Err(GatewayError::Closed {
                code: self.shared.close_code.lock().unwrap_or(1000),
                reason: "WebSocket is closed".to_string(),
            });
        }
        self.shared.ratelimiter.acquire().await;
        self.outbound_tx
            .send(OutboundMsg::Text(payload))
            .map_err(|_| GatewayError::Closed {
                code: self.shared.close_code.lock().unwrap_or(1000),
                reason: "WebSocket driver is closed".to_string(),
            })
    }

    pub async fn send_heartbeat(&self, payload: String) -> Result<(), GatewayError> {
        if !self.is_open() {
            return Err(GatewayError::Closed {
                code: self.shared.close_code.lock().unwrap_or(1000),
                reason: "WebSocket is closed".to_string(),
            });
        }
        self.outbound_tx
            .send(OutboundMsg::Heartbeat(payload))
            .map_err(|_| GatewayError::Closed {
                code: self.shared.close_code.lock().unwrap_or(1000),
                reason: "WebSocket driver is closed".to_string(),
            })
    }

    pub async fn send_identify(
        &self,
        token: &str,
        os_name: &str,
        intents: Option<u64>,
        shard: Option<(u64, u64)>,
        large_threshold: u64,
        presence: Option<Value>,
        compress: bool,
    ) -> Result<(), GatewayError> {
        let mut d = serde_json::json!({
            "token": token,
            "properties": {
                "os": os_name,
                "browser": "discord.py",
                "device": "discord.py",
            },
            "compress": compress,
            "large_threshold": large_threshold,
        });
        if let Some((sid, scount)) = shard {
            d["shard"] = serde_json::json!([sid, scount]);
        }
        if let Some(p) = presence {
            d["presence"] = p;
        }
        if let Some(i) = intents {
            d["intents"] = serde_json::json!(i);
        }
        let payload = serde_json::json!({ "op": 2, "d": d }).to_string();
        self.send_text(payload).await
    }

    pub async fn send_resume(
        &self,
        token: &str,
        session_id: Option<&str>,
        sequence: Option<u64>,
    ) -> Result<(), GatewayError> {
        let payload = serde_json::json!({
            "op": 6,
            "d": {
                "seq": sequence,
                "session_id": session_id,
                "token": token,
            }
        })
        .to_string();
        self.send_text(payload).await
    }

    pub async fn recv_event(&self) -> Option<GatewayEvent> {
        let mut rx = self.event_rx.lock().await;
        rx.recv().await
    }

    pub async fn close(&self, code: u16, reason: String) {
        self.shared.closed_by_client.store(true, Ordering::SeqCst);
        *self.shared.close_code.lock() = Some(code);
        self.shared.open.store(false, Ordering::SeqCst);
        let _ = self.outbound_tx.send(OutboundMsg::Close(code, reason));
    }
}

impl Drop for GatewayClient {
    fn drop(&mut self) {
        // Only abort background task if this is the last handle
        if Arc::strong_count(&self.driver_handle) == 1 {
            if let Some(handle) = self.driver_handle.lock().take() {
                handle.abort();
            }
        }
    }
}

#[derive(PartialEq, Eq)]
enum DriverControl {
    Continue,
    Stop,
}

async fn handle_gateway_payload<S>(
    raw_text: &str,
    shared: &Arc<GatewaySharedState>,
    event_tx: &mpsc::UnboundedSender<GatewayEvent>,
    ws_write: &mut S,
    heartbeat_interval: &mut Option<Duration>,
    next_heartbeat_at: &mut Option<Instant>,
    last_heartbeat_send: &mut Option<Instant>,
) -> Option<DriverControl>
where
    S: SinkExt<WsMessage> + Unpin,
{
    let Ok(val) = serde_json::from_str::<Value>(raw_text) else {
        return Some(DriverControl::Continue);
    };

    let op = val.get("op").and_then(|o| o.as_u64()).unwrap_or(u64::MAX);
    let seq = val.get("s").and_then(|s| s.as_u64());
    if let Some(s) = seq {
        *shared.sequence.lock() = Some(s);
    }

    match op {
        // OP 0: DISPATCH
        0 => {
            let event_name = val
                .get("t")
                .and_then(|t| t.as_str())
                .unwrap_or("")
                .to_string();
            let data_val = val.get("d").unwrap_or(&Value::Null);
            if event_name == "READY" {
                if let Some(sid) = data_val.get("session_id").and_then(|s| s.as_str()) {
                    *shared.session_id.lock() = Some(sid.to_string());
                }
            }
            let data_json = data_val.to_string();
            let _ = event_tx.send(GatewayEvent::Dispatch {
                event: event_name,
                data_json,
                raw_json: raw_text.to_string(),
                sequence: seq,
            });
            Some(DriverControl::Continue)
        }
        // OP 1: HEARTBEAT
        1 => {
            let current_seq = *shared.sequence.lock();
            let hb = serde_json::json!({ "op": 1, "d": current_seq }).to_string();
            *last_heartbeat_send = Some(Instant::now());
            let _ = ws_write.send(WsMessage::Text(hb)).await;
            Some(DriverControl::Continue)
        }
        // OP 7: RECONNECT
        7 => {
            *shared.close_code.lock() = Some(4000);
            let frame = CloseFrame {
                code: CloseCode::from(4000),
                reason: "Reconnect requested".into(),
            };
            let _ = ws_write.send(WsMessage::Close(Some(frame))).await;
            let _ = ws_write.close().await;
            shared.open.store(false, Ordering::SeqCst);
            let _ = event_tx.send(GatewayEvent::Reconnect { resume: true });
            Some(DriverControl::Stop)
        }
        // OP 9: INVALIDATE_SESSION
        9 => {
            let resume = val.get("d").and_then(|d| d.as_bool()).unwrap_or(false);
            if !resume {
                *shared.sequence.lock() = None;
                *shared.session_id.lock() = None;
            }
            let code = if resume { 4000 } else { 1000 };
            *shared.close_code.lock() = Some(code);
            let frame = CloseFrame {
                code: CloseCode::from(code),
                reason: "Session invalidated".into(),
            };
            let _ = ws_write.send(WsMessage::Close(Some(frame))).await;
            let _ = ws_write.close().await;
            shared.open.store(false, Ordering::SeqCst);
            let _ = event_tx.send(GatewayEvent::Reconnect { resume });
            Some(DriverControl::Stop)
        }
        // OP 10: HELLO
        10 => {
            let interval_ms = val
                .get("d")
                .and_then(|d| d.get("heartbeat_interval"))
                .and_then(|h| h.as_u64())
                .unwrap_or(41250);
            let iv = Duration::from_millis(interval_ms.max(1));
            *heartbeat_interval = Some(iv);
            *next_heartbeat_at = Some(Instant::now() + iv);

            // Send initial heartbeat immediately per Discord Gateway spec
            let current_seq = *shared.sequence.lock();
            let hb = serde_json::json!({ "op": 1, "d": current_seq }).to_string();
            *last_heartbeat_send = Some(Instant::now());
            let _ = ws_write.send(WsMessage::Text(hb)).await;

            let _ = event_tx.send(GatewayEvent::Hello {
                heartbeat_interval_ms: interval_ms,
                raw_json: raw_text.to_string(),
            });
            Some(DriverControl::Continue)
        }
        // OP 11: HEARTBEAT_ACK
        11 => {
            let lat = last_heartbeat_send
                .map(|t| t.elapsed().as_secs_f64())
                .unwrap_or(f64::INFINITY);
            *shared.latency_secs.lock() = lat;
            let _ = event_tx.send(GatewayEvent::HeartbeatAck {
                latency: lat,
                raw_json: raw_text.to_string(),
            });
            Some(DriverControl::Continue)
        }
        _ => Some(DriverControl::Continue),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::write::ZlibEncoder;
    use flate2::Compression;
    use std::io::Write;
    use tokio::net::TcpListener;
    use tokio_tungstenite::accept_async;

    #[tokio::test]
    async fn test_gateway_hello_heartbeat_identify_dispatch_and_close() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(stream).await.unwrap();

            // 1. Send OP 10 HELLO with short heartbeat interval
            let hello = serde_json::json!({ "op": 10, "d": { "heartbeat_interval": 80 } }).to_string();
            ws.send(WsMessage::Text(hello)).await.unwrap();

            // 2. Expect initial OP 1 HEARTBEAT, reply with OP 11 HEARTBEAT_ACK
            let hb_msg = ws.next().await.unwrap().unwrap();
            let hb_json: Value = serde_json::from_str(hb_msg.to_text().unwrap()).unwrap();
            assert_eq!(hb_json["op"], 1);
            ws.send(WsMessage::Text(r#"{"op":11}"#.to_string()))
                .await
                .unwrap();

            // 3. Expect OP 2 IDENTIFY, reply with OP 0 READY (zlib-stream compressed)
            loop {
                let msg = ws.next().await.unwrap().unwrap();
                let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
                if v["op"] == 2 {
                    assert_eq!(v["d"]["token"], "Bot test-token");
                    let ready = serde_json::json!({
                        "op": 0,
                        "s": 1,
                        "t": "READY",
                        "d": {
                            "session_id": "sess-123",
                            "resume_gateway_url": "wss://resume.example"
                        }
                    })
                    .to_string();
                    let mut encoder = ZlibEncoder::new(Vec::new(), Compression::default());
                    encoder.write_all(ready.as_bytes()).unwrap();
                    let mut compressed = encoder.finish().unwrap();
                    compressed.extend_from_slice(&ZLIB_SUFFIX);
                    ws.send(WsMessage::Binary(compressed)).await.unwrap();
                    break;
                }
            }

            // 4. Expect clean close 1000
            while let Some(Ok(msg)) = ws.next().await {
                if let WsMessage::Close(Some(frame)) = msg {
                    assert_eq!(u16::from(frame.code), 1000);
                    break;
                }
            }
        });

        let client = GatewayClient::connect(&format!("ws://{}", addr), 5.0)
            .await
            .unwrap();

        match client.recv_event().await.unwrap() {
            GatewayEvent::Hello {
                heartbeat_interval_ms,
                ..
            } => assert_eq!(heartbeat_interval_ms, 80),
            other => panic!("Expected Hello, got {:?}", other),
        }

        match client.recv_event().await.unwrap() {
            GatewayEvent::HeartbeatAck { latency, .. } => assert!(latency.is_finite()),
            other => panic!("Expected HeartbeatAck, got {:?}", other),
        }

        client
            .send_identify("Bot test-token", "linux", Some(513), Some((0, 1)), 250, None, true)
            .await
            .unwrap();

        match client.recv_event().await.unwrap() {
            GatewayEvent::Dispatch {
                event,
                sequence,
                ..
            } => {
                assert_eq!(event, "READY");
                assert_eq!(sequence, Some(1));
                assert_eq!(client.session_id().as_deref(), Some("sess-123"));
            }
            other => panic!("Expected READY dispatch, got {:?}", other),
        }

        client.close(1000, "done".to_string()).await;
        match client.recv_event().await.unwrap() {
            GatewayEvent::Closed {
                code,
                can_reconnect,
                ..
            } => {
                assert_eq!(code, 1000);
                assert!(!can_reconnect);
            }
            other => panic!("Expected Closed, got {:?}", other),
        }

        server.await.unwrap();
    }

    #[tokio::test]
    async fn test_gateway_resume_reconnect_and_invalid_session() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            // Connection 1: OP 10 Hello -> OP 6 Resume -> OP 7 Reconnect
            let (stream1, _) = listener.accept().await.unwrap();
            let mut ws1 = accept_async(stream1).await.unwrap();
            ws1.send(WsMessage::Text(r#"{"op":10,"d":{"heartbeat_interval":60000}}"#.into()))
                .await
                .unwrap();
            let _hb = ws1.next().await.unwrap().unwrap();
            let resume_msg = ws1.next().await.unwrap().unwrap();
            let rv: Value = serde_json::from_str(resume_msg.to_text().unwrap()).unwrap();
            assert_eq!(rv["op"], 6);
            assert_eq!(rv["d"]["session_id"], "sess-abc");
            assert_eq!(rv["d"]["seq"], 42);
            ws1.send(WsMessage::Text(r#"{"op":7}"#.into()))
                .await
                .unwrap();

            // Connection 2: OP 10 Hello -> OP 9 Invalid Session (resumable=false)
            let (stream2, _) = listener.accept().await.unwrap();
            let mut ws2 = accept_async(stream2).await.unwrap();
            ws2.send(WsMessage::Text(r#"{"op":10,"d":{"heartbeat_interval":60000}}"#.into()))
                .await
                .unwrap();
            let _hb2 = ws2.next().await.unwrap().unwrap();
            ws2.send(WsMessage::Text(r#"{"op":9,"d":false}"#.into()))
                .await
                .unwrap();
        });

        let c1 = GatewayClient::connect(&format!("ws://{}", addr), 5.0)
            .await
            .unwrap();
        assert!(matches!(c1.recv_event().await.unwrap(), GatewayEvent::Hello { .. }));
        c1.send_resume("Bot tok", Some("sess-abc"), Some(42))
            .await
            .unwrap();
        assert_eq!(
            c1.recv_event().await.unwrap(),
            GatewayEvent::Reconnect { resume: true }
        );

        let c2 = GatewayClient::connect(&format!("ws://{}", addr), 5.0)
            .await
            .unwrap();
        assert!(matches!(c2.recv_event().await.unwrap(), GatewayEvent::Hello { .. }));
        assert_eq!(
            c2.recv_event().await.unwrap(),
            GatewayEvent::Reconnect { resume: false }
        );

        server.await.unwrap();
    }

    #[tokio::test]
    async fn test_gateway_ratelimiter_window() {
        let rl = GatewayRateLimiter::new(2, 0.05);
        assert!(!rl.is_ratelimited());
        rl.acquire().await;
        rl.acquire().await;
        assert!(rl.is_ratelimited());
        let start = Instant::now();
        rl.acquire().await;
        assert!(start.elapsed() >= Duration::from_millis(40));
    }

    #[tokio::test]
    async fn test_gateway_zstd_stream_compression() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(stream).await.unwrap();

            let hello = serde_json::json!({ "op": 10, "d": { "heartbeat_interval": 60000 } }).to_string();
            ws.send(WsMessage::Text(hello)).await.unwrap();

            loop {
                let msg = ws.next().await.unwrap().unwrap();
                let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
                if v["op"] == 2 {
                    let ready = serde_json::json!({
                        "op": 0,
                        "s": 2,
                        "t": "READY",
                        "d": {
                            "session_id": "sess-zstd",
                            "resume_gateway_url": "wss://resume.example"
                        }
                    })
                    .to_string();
                    let compressed = zstd::stream::encode_all(ready.as_bytes(), 3).unwrap();
                    ws.send(WsMessage::Binary(compressed)).await.unwrap();
                    break;
                }
            }

            while let Some(Ok(msg)) = ws.next().await {
                if let WsMessage::Close(_) = msg {
                    break;
                }
            }
        });

        let client = GatewayClient::connect_with_compression(
            &format!("ws://{}/?compress=zstd-stream", addr),
            5.0,
            Some("zstd-stream"),
            120,
            60.0,
        )
        .await
        .unwrap();

        match client.recv_event().await.unwrap() {
            GatewayEvent::Hello { .. } => {}
            other => panic!("Expected Hello, got {:?}", other),
        }

        client
            .send_identify("Bot token", "linux", None, None, 250, None, true)
            .await
            .unwrap();

        match client.recv_event().await.unwrap() {
            GatewayEvent::Dispatch { event, sequence, .. } => {
                assert_eq!(event, "READY");
                assert_eq!(sequence, Some(2));
                assert_eq!(client.session_id().as_deref(), Some("sess-zstd"));
            }
            other => panic!("Expected READY dispatch, got {:?}", other),
        }

        client.close(1000, "done".to_string()).await;
        server.await.unwrap();
    }

    #[tokio::test]
    async fn test_transport_decompressor_reset_clears_state() {
        let mut decompressor = TransportDecompressor::new(Some("zlib-stream")).unwrap();
        // Missing ZLIB_SUFFIX should return Ok(None)
        let res_partial = decompressor.decompress(b"partial payload without suffix").unwrap();
        assert!(res_partial.is_none());

        decompressor.reset().unwrap();

        let mut encoder2 = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
        let expected = "{\"op\":10,\"d\":{\"heartbeat_interval\":42}}";
        use std::io::Write;
        encoder2.write_all(expected.as_bytes()).unwrap();
        let mut compressed = encoder2.finish().unwrap();
        compressed.extend_from_slice(&ZLIB_SUFFIX);
        let res = decompressor.decompress(&compressed).unwrap();
        assert_eq!(res.as_deref(), Some(expected));

        let mut zstd_decompressor = TransportDecompressor::new(Some("zstd-stream")).unwrap();
        let mut zstd_enc = zstd::stream::Encoder::new(Vec::new(), 3).unwrap();
        zstd_enc.write_all(b"{\"partial\":true}").unwrap();
        let partial_zstd = zstd_enc.finish().unwrap();
        let _ = zstd_decompressor.decompress(&partial_zstd);

        zstd_decompressor.reset().unwrap();

        let mut zstd_enc2 = zstd::stream::Encoder::new(Vec::new(), 3).unwrap();
        let expected_zstd = "{\"op\":11}";
        zstd_enc2.write_all(expected_zstd.as_bytes()).unwrap();
        let zstd_bytes = zstd_enc2.finish().unwrap();
        let res2 = zstd_decompressor.decompress(&zstd_bytes).unwrap();
        assert_eq!(res2.as_deref(), Some(expected_zstd));
    }

    #[test]
    fn test_zlib_stream_decompressor_buffer_growth() {
        use std::io::Write;
        let mut decompressor = TransportDecompressor::new(Some("zlib-stream")).unwrap();
        let mut encoder = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
        let large_msg = format!("{{\"op\":0,\"t\":\"READY\",\"d\":{{\"large_field\":\"{}\"}}}}", "A".repeat(20000));
        encoder.write_all(large_msg.as_bytes()).unwrap();
        let mut compressed = encoder.finish().unwrap();
        compressed.extend_from_slice(&ZLIB_SUFFIX);
        let res = decompressor.decompress(&compressed).unwrap();
        assert!(res.is_some());
        assert_eq!(res.unwrap(), large_msg);
    }

    #[test]
    fn test_zstd_stream_decompressor_buffer_growth_large() {
        let mut decompressor = TransportDecompressor::new(Some("zstd-stream")).unwrap();
        let large_msg = format!("{{\"op\":0,\"t\":\"READY\",\"d\":{{\"large_field\":\"{}\"}}}}", "Z".repeat(128000));
        let compressed = zstd::stream::encode_all(large_msg.as_bytes(), 3).unwrap();
        let res = decompressor.decompress(&compressed).unwrap();
        assert!(res.is_some());
        assert_eq!(res.unwrap(), large_msg);
    }

    #[tokio::test]
    async fn test_gateway_zstd_stream_multi_frame_continuity() {
        use std::io::Write;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(stream).await.unwrap();

            let hello = serde_json::json!({ "op": 10, "d": { "heartbeat_interval": 60000 } }).to_string();
            ws.send(WsMessage::Text(hello)).await.unwrap();

            let mut encoder = zstd::stream::Encoder::new(Vec::new(), 3).unwrap();
            let pad = "discord-zstd-repeat-payload-content-string-continuity-test-".repeat(2000);

            loop {
                if let Some(Ok(msg)) = ws.next().await {
                    if let WsMessage::Text(text) = msg {
                        if let Ok(v) = serde_json::from_str::<Value>(&text) {
                            if v["op"] == 2 {
                                let msg1 = serde_json::json!({
                                    "op": 0,
                                    "s": 1,
                                    "t": "MESSAGE_CREATE",
                                    "d": { "content": "first frame", "pad": pad }
                                }).to_string();
                                let pos1 = encoder.get_mut().len();
                                encoder.write_all(msg1.as_bytes()).unwrap();
                                encoder.flush().unwrap();
                                let chunk1 = encoder.get_mut()[pos1..].to_vec();
                                assert!(!chunk1.is_empty());
                                ws.send(WsMessage::Binary(chunk1)).await.unwrap();

                                let msg2 = serde_json::json!({
                                    "op": 0,
                                    "s": 2,
                                    "t": "MESSAGE_CREATE",
                                    "d": { "content": "second frame", "pad": pad }
                                }).to_string();
                                let pos2 = encoder.get_mut().len();
                                encoder.write_all(msg2.as_bytes()).unwrap();
                                encoder.flush().unwrap();
                                let chunk2 = encoder.get_mut()[pos2..].to_vec();
                                assert!(!chunk2.is_empty());
                                ws.send(WsMessage::Binary(chunk2)).await.unwrap();
                            }
                        }
                    } else if let WsMessage::Close(_) = msg {
                        break;
                    }
                } else {
                    break;
                }
            }
        });

        let client = GatewayClient::connect_with_compression(
            &format!("ws://{}/?compress=zstd-stream", addr),
            5.0,
            Some("zstd-stream"),
            120,
            60.0,
        )
        .await
        .unwrap();

        match client.recv_event().await.unwrap() {
            GatewayEvent::Hello { .. } => {}
            other => panic!("Expected Hello, got {:?}", other),
        }

        client
            .send_identify("Bot token", "linux", None, None, 250, None, true)
            .await
            .unwrap();

        let expected_pad_len = "discord-zstd-repeat-payload-content-string-continuity-test-".len() * 2000;
        let mut dispatch_count = 0;
        while dispatch_count < 2 {
            let ev = tokio::time::timeout(Duration::from_secs(5), client.recv_event())
                .await
                .expect("Timed out waiting for gateway event")
                .unwrap();
            match ev {
                GatewayEvent::Dispatch { event, sequence, data_json, .. } => {
                    assert_eq!(event, "MESSAGE_CREATE");
                    dispatch_count += 1;
                    assert_eq!(sequence, Some(dispatch_count));
                    let parsed: Value = serde_json::from_str(&data_json).unwrap();
                    assert_eq!(parsed["pad"].as_str().unwrap().len(), expected_pad_len);
                    let expected_content = if dispatch_count == 1 { "first frame" } else { "second frame" };
                    assert_eq!(parsed["content"].as_str().unwrap(), expected_content);
                }
                GatewayEvent::HeartbeatAck { .. } => {}
                other => panic!("Expected Dispatch or HeartbeatAck, got {:?}", other),
            }
        }

        client.close(1000, "done".to_string()).await;
        server.await.unwrap();
    }

    #[tokio::test]
    async fn test_gateway_unsupported_compression() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let res = GatewayClient::connect_with_compression(
            &format!("ws://{}/?compress=unsupported-compression", addr),
            5.0,
            None,
            120,
            60.0,
        )
        .await;

        assert!(res.is_err());
        let err = match res {
            Ok(_) => panic!("Expected error, got Ok"),
            Err(e) => e,
        };
        match err {
            GatewayError::Handshake { status, message } => {
                assert_eq!(status, 400);
                assert!(message.contains("Unsupported compression mode"));
            }
            other => panic!("Expected Handshake error, got {:?}", other),
        }
    }

    #[tokio::test]
    async fn test_gateway_handshake_http_errors() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            for status in [503, 404] {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut req = vec![0u8; 512];
                let _ = tokio::io::AsyncReadExt::read(&mut stream, &mut req).await;
                let resp = format!(
                    "HTTP/1.1 {} Status\r\nContent-Length: 0\r\n\r\n",
                    status
                );
                let _ = tokio::io::AsyncWriteExt::write_all(&mut stream, resp.as_bytes()).await;
            }
        });

        let res1 = GatewayClient::connect(&format!("ws://{}", addr), 5.0).await;
        let err1 = match res1 {
            Ok(_) => panic!("Expected error"),
            Err(e) => e,
        };
        match err1 {
            GatewayError::Handshake { status, .. } => assert_eq!(status, 503),
            other => panic!("Expected Handshake 503, got {:?}", other),
        }

        let res2 = GatewayClient::connect(&format!("ws://{}", addr), 5.0).await;
        let err2 = match res2 {
            Ok(_) => panic!("Expected error"),
            Err(e) => e,
        };
        match err2 {
            GatewayError::Handshake { status, .. } => assert_eq!(status, 404),
            other => panic!("Expected Handshake 404, got {:?}", other),
        }

        server.await.unwrap();
    }

    #[tokio::test]
    async fn test_gateway_close_codes_1000_1006_and_4000_to_4014() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let codes_to_test = vec![
            (1000, true),
            (1006, true),
            (4000, true),
            (4001, true),
            (4004, false),
            (4010, false),
            (4014, false),
        ];

        let codes_clone = codes_to_test.clone();
        let server = tokio::spawn(async move {
            for (code, _expected_reconnect) in codes_clone {
                let (stream, _) = listener.accept().await.unwrap();
                if code == 1006 {
                    let mut ws = accept_async(stream).await.unwrap();
                    let hello = serde_json::json!({ "op": 10, "d": { "heartbeat_interval": 60000 } }).to_string();
                    let _ = ws.send(WsMessage::Text(hello)).await;
                    let _ = ws.next().await;
                    drop(ws);
                } else if code == 1000 {
                    let mut ws = accept_async(stream).await.unwrap();
                    let hello = serde_json::json!({ "op": 10, "d": { "heartbeat_interval": 60000 } }).to_string();
                    let _ = ws.send(WsMessage::Text(hello)).await;
                    let _ = ws.next().await;
                    let _ = ws.close(Some(CloseFrame { code: CloseCode::from(1000), reason: "remote-1000".into() })).await;
                } else {
                    let mut ws = accept_async(stream).await.unwrap();
                    let hello = serde_json::json!({ "op": 10, "d": { "heartbeat_interval": 60000 } }).to_string();
                    let _ = ws.send(WsMessage::Text(hello)).await;
                    let _ = ws.next().await;
                    let _ = ws.close(Some(CloseFrame { code: CloseCode::from(code), reason: format!("reason-{}", code).into() })).await;
                }
            }
        });

        for (code, expected_reconnect) in codes_to_test {
            let client = GatewayClient::connect(&format!("ws://{}", addr), 5.0).await.unwrap();
            let _ = client.recv_event().await; // HELLO
            let ev = client.recv_event().await;
            match ev {
                Some(GatewayEvent::Closed { code: c, can_reconnect, .. }) => {
                    assert_eq!(c, code);
                    assert_eq!(can_reconnect, expected_reconnect);
                    assert_eq!(client.close_code(), Some(code));
                    assert!(!client.is_open());
                }
                other => panic!("Expected Closed for code {}, got {:?}", code, other),
            }
        }

        server.await.unwrap();
    }

    #[tokio::test]
    async fn test_gateway_open_false_before_reconnect_event() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(stream).await.unwrap();
            let hello = serde_json::json!({ "op": 10, "d": { "heartbeat_interval": 60000 } }).to_string();
            ws.send(WsMessage::Text(hello)).await.unwrap();
            let _ = ws.next().await;
            ws.send(WsMessage::Text(r#"{"op":7}"#.to_string())).await.unwrap();
            tokio::time::sleep(Duration::from_millis(50)).await;
        });

        let client = GatewayClient::connect(&format!("ws://{}", addr), 5.0).await.unwrap();
        let _ = client.recv_event().await; // HELLO
        let ev = client.recv_event().await.unwrap();
        assert!(matches!(ev, GatewayEvent::Reconnect { resume: true }));
        assert!(!client.is_open());

        server.await.unwrap();
    }

    #[tokio::test]
    async fn test_gateway_heartbeat_timeout_emits_timeout_event() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(stream).await.unwrap();
            let hello =
                serde_json::json!({ "op": 10, "d": { "heartbeat_interval": 50 } }).to_string();
            ws.send(WsMessage::Text(hello)).await.unwrap();
            // Drain incoming heartbeats without sending HEARTBEAT_ACK so max_timeout triggers.
            while let Some(Ok(msg)) = ws.next().await {
                if matches!(msg, WsMessage::Close(_)) {
                    break;
                }
            }
        });

        let client = GatewayClient::connect(&format!("ws://{}", addr), 1.0)
            .await
            .unwrap();
        let hello_ev = client.recv_event().await;
        assert!(matches!(hello_ev, Some(GatewayEvent::Hello { .. })));

        let timeout_ev = tokio::time::timeout(Duration::from_secs(5), client.recv_event())
            .await
            .expect("timed out waiting for GatewayEvent::Timeout");
        assert!(matches!(timeout_ev, Some(GatewayEvent::Timeout)));
        assert!(!client.is_open());
        assert_eq!(client.close_code(), Some(4000));

        server.await.unwrap();
    }

    #[tokio::test]
    async fn test_gateway_corrupt_zlib_stream_closes_with_4000() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(stream).await.unwrap();
            let hello =
                serde_json::json!({ "op": 10, "d": { "heartbeat_interval": 60000 } }).to_string();
            ws.send(WsMessage::Text(hello)).await.unwrap();
            let _ = ws.next().await; // initial heartbeat
            // Corrupt zlib payload ending with Z_SYNC_FLUSH suffix 0x00 0x00 0xff 0xff
            let corrupt_frame = vec![0xde, 0xad, 0xbe, 0xef, 0x00, 0x00, 0xff, 0xff];
            ws.send(WsMessage::Binary(corrupt_frame)).await.unwrap();
            tokio::time::sleep(Duration::from_millis(50)).await;
        });

        let client = GatewayClient::connect_with_compression(
            &format!("ws://{}", addr),
            5.0,
            Some("zlib-stream"),
            120,
            60.0,
        )
        .await
        .unwrap();
        let _ = client.recv_event().await; // HELLO
        let ev = client.recv_event().await;
        match ev {
            Some(GatewayEvent::Closed {
                code,
                can_reconnect,
                ..
            }) => {
                assert_eq!(code, 4000);
                assert!(can_reconnect);
                assert!(!client.is_open());
            }
            other => panic!("Expected Closed(4000), got {:?}", other),
        }

        server.await.unwrap();
    }

    #[tokio::test]
    async fn test_gateway_send_after_close_returns_closed_error() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(stream).await.unwrap();
            let hello =
                serde_json::json!({ "op": 10, "d": { "heartbeat_interval": 60000 } }).to_string();
            ws.send(WsMessage::Text(hello)).await.unwrap();
            let _ = ws.next().await;
        });

        let client = GatewayClient::connect(&format!("ws://{}", addr), 5.0)
            .await
            .unwrap();
        let _ = client.recv_event().await; // HELLO
        client.close(1000, "done".to_string()).await;
        assert!(!client.is_open());

        let err_text = client.send_text("{\"op\":1}".to_string()).await.unwrap_err();
        assert!(matches!(err_text, GatewayError::Closed { code: 1000, .. }));

        let err_hb = client
            .send_heartbeat("{\"op\":1}".to_string())
            .await
            .unwrap_err();
        assert!(matches!(err_hb, GatewayError::Closed { code: 1000, .. }));

        server.await.unwrap();
    }
}
