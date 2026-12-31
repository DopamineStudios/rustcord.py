use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::Arc;
use tokio::sync::Mutex as AsyncMutex;
use tokio::time::{sleep, Duration, Instant};
use dashmap::DashMap;

#[derive(Debug, Clone)]
pub struct IdentifyLimiter {
    max_concurrency: usize,
    buckets: Arc<Vec<AsyncMutex<Instant>>>,
}

impl IdentifyLimiter {
    pub fn new(max_concurrency: usize) -> Self {
        let count = max_concurrency.max(1);
        let mut buckets = Vec::with_capacity(count);
        let epoch = Instant::now() - Duration::from_secs(10);
        for _ in 0..count {
            buckets.push(AsyncMutex::new(epoch));
        }
        Self {
            max_concurrency: count,
            buckets: Arc::new(buckets),
        }
    }

    pub async fn acquire(&self, shard_id: u64) {
        let bucket = (shard_id as usize) % self.max_concurrency;
        let mut last_identify = self.buckets[bucket].lock().await;
        let now = Instant::now();
        let elapsed = now.duration_since(*last_identify);
        let window = Duration::from_secs(5);
        if elapsed < window {
            let wait_time = window - elapsed;
            drop(last_identify);
            sleep(wait_time).await;
            let mut last_identify = self.buckets[bucket].lock().await;
            *last_identify = Instant::now();
        } else {
            *last_identify = now;
        }
    }
}

#[derive(Debug)]
pub struct ShardBackoff {
    base: u64,
    exp: AtomicI32,
    max: i32,
    reset_time: u64,
    last_invocation: parking_lot::Mutex<Instant>,
}

impl ShardBackoff {
    pub fn new(base: u64) -> Self {
        let base_val = base.max(1);
        Self {
            base: base_val,
            exp: AtomicI32::new(0),
            max: 10,
            reset_time: base_val * 2048,
            last_invocation: parking_lot::Mutex::new(Instant::now()),
        }
    }

    pub fn delay(&self) -> f64 {
        let now = Instant::now();
        let mut last = self.last_invocation.lock();
        let interval = now.duration_since(*last).as_secs_f64();
        *last = now;

        if interval > self.reset_time as f64 {
            self.exp.store(0, Ordering::SeqCst);
        }

        let current_exp = self.exp.load(Ordering::SeqCst);
        let next_exp = (current_exp + 1).min(self.max);
        self.exp.store(next_exp, Ordering::SeqCst);

        let max_delay = (self.base * 2u64.pow(next_exp as u32)) as f64;
        let nanos = std::time::Instant::now().elapsed().subsec_nanos() as f64;
        let rand_fraction = (nanos % 1000.0) / 1000.0;
        rand_fraction * max_delay
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DisconnectAction {
    Terminate { code: u16, message: String },
    Close { code: u16, reason: String },
    Resume,
    Reconnect,
}

#[derive(Debug, Clone)]
pub struct ShardCoordinator {
    identify_limiter: IdentifyLimiter,
    backoffs: Arc<DashMap<u64, Arc<ShardBackoff>>>,
}

impl ShardCoordinator {
    pub fn new(max_concurrency: usize) -> Self {
        Self {
            identify_limiter: IdentifyLimiter::new(max_concurrency),
            backoffs: Arc::new(DashMap::new()),
        }
    }

    pub async fn acquire_identify(&self, shard_id: u64) {
        self.identify_limiter.acquire(shard_id).await;
    }

    pub fn classify_disconnect(&self, _shard_id: u64, code: Option<u16>, errno: Option<i32>) -> DisconnectAction {
        if let Some(err) = errno {
            if err == 54 || err == 10054 {
                return DisconnectAction::Resume;
            }
        }

        if let Some(c) = code {
            if c == 4014 {
                return DisconnectAction::Terminate {
                    code: 4014,
                    message: "Privileged intents required".to_string(),
                };
            }
            if c == 4004 {
                return DisconnectAction::Close {
                    code: 4004,
                    reason: "Authentication failed".to_string(),
                };
            }
            if c == 1000 {
                return DisconnectAction::Close {
                    code: 1000,
                    reason: "Normal close".to_string(),
                };
            }
            if c != 1000 {
                return DisconnectAction::Close {
                    code: c,
                    reason: format!("Closed with code {}", c),
                };
            }
        }

        DisconnectAction::Reconnect
    }

    pub fn get_backoff_delay(&self, shard_id: u64) -> f64 {
        let backoff = self.backoffs
            .entry(shard_id)
            .or_insert_with(|| Arc::new(ShardBackoff::new(1)));
        backoff.delay()
    }
}
