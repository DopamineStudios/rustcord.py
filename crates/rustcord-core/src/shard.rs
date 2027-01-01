use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::Mutex as AsyncMutex;
use tokio::time::{sleep, Duration, Instant};
use dashmap::DashMap;
use parking_lot::{Mutex, RwLock};

#[derive(Debug, Clone)]
pub struct IdentifyLimiter {
    max_concurrency: usize,
    window: Duration,
    buckets: Arc<Vec<AsyncMutex<Instant>>>,
}

impl IdentifyLimiter {
    pub fn new(max_concurrency: usize) -> Self {
        Self::with_window(max_concurrency, Duration::from_secs(5))
    }

    pub(crate) fn with_window(max_concurrency: usize, window: Duration) -> Self {
        let count = max_concurrency.max(1);
        let mut buckets = Vec::with_capacity(count);
        let epoch = Instant::now() - Duration::from_secs(10);
        for _ in 0..count {
            buckets.push(AsyncMutex::new(epoch));
        }
        Self {
            max_concurrency: count,
            window,
            buckets: Arc::new(buckets),
        }
    }

    pub async fn acquire(&self, shard_id: u64) {
        let bucket = (shard_id as usize) % self.max_concurrency;
        let mut last_identify = self.buckets[bucket].lock().await;
        let now = Instant::now();
        let elapsed = now.duration_since(*last_identify);
        if elapsed < self.window {
            let wait_time = self.window - elapsed;
            sleep(wait_time).await;
        }
        *last_identify = Instant::now();
    }

    pub fn bucket_for(&self, shard_id: u64) -> u64 {
        shard_id % (self.max_concurrency as u64)
    }

    pub fn max_concurrency(&self) -> usize {
        self.max_concurrency
    }
}

#[derive(Debug)]
struct BackoffState {
    last_invocation: Instant,
    rng_state: u64,
}

#[derive(Debug)]
pub struct ShardBackoff {
    base: u64,
    exp: AtomicI32,
    max: i32,
    reset_time: u64,
    state: Mutex<BackoffState>,
}

impl ShardBackoff {
    pub fn new(base: u64) -> Self {
        let base_val = base.max(1);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as u64;
        let rng_state = (nanos ^ (base_val * 0x9E37_79B9_7F4A_7C15)) | 1;
        Self {
            base: base_val,
            exp: AtomicI32::new(0),
            max: 10,
            reset_time: base_val * 2048,
            state: Mutex::new(BackoffState {
                last_invocation: Instant::now(),
                rng_state,
            }),
        }
    }

    pub fn reset(&self) {
        self.exp.store(0, Ordering::SeqCst);
        let mut state = self.state.lock();
        state.last_invocation = Instant::now();
    }

    pub fn delay(&self) -> f64 {
        let now = Instant::now();
        let mut state = self.state.lock();
        let interval = now.duration_since(state.last_invocation).as_secs_f64();
        state.last_invocation = now;

        if interval > self.reset_time as f64 {
            self.exp.store(0, Ordering::SeqCst);
        }

        let current_exp = self.exp.load(Ordering::SeqCst);
        let next_exp = (current_exp + 1).min(self.max);
        self.exp.store(next_exp, Ordering::SeqCst);

        let max_delay = (self.base * 2u64.pow(next_exp as u32)) as f64;

        // Xorshift64* PRNG
        let mut x = state.rng_state;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        state.rng_state = x;
        let val = x.wrapping_mul(0x2545_F491_4F6C_DD1D);
        let frac = ((val >> 11) as f64) * (1.0 / ((1u64 << 53) as f64));
        frac * max_delay
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DisconnectAction {
    Terminate { code: u16, message: String },
    Close { code: u16, reason: String },
    Resume,
    Reconnect,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShardStatus {
    Disconnected,
    Connecting,
    Connected,
    Resuming,
    Closed { code: u16 },
}

#[derive(Debug, Clone)]
pub struct ShardCoordinator {
    identify_limiter: Arc<RwLock<IdentifyLimiter>>,
    backoffs: Arc<DashMap<u64, Arc<ShardBackoff>>>,
    statuses: Arc<DashMap<u64, ShardStatus>>,
}

impl ShardCoordinator {
    pub fn new(max_concurrency: usize) -> Self {
        Self {
            identify_limiter: Arc::new(RwLock::new(IdentifyLimiter::new(max_concurrency))),
            backoffs: Arc::new(DashMap::new()),
            statuses: Arc::new(DashMap::new()),
        }
    }

    pub fn set_max_concurrency(&self, max_concurrency: usize) {
        let mut limiter = self.identify_limiter.write();
        *limiter = IdentifyLimiter::new(max_concurrency);
    }

    pub fn max_concurrency(&self) -> usize {
        self.identify_limiter.read().max_concurrency()
    }

    pub fn bucket_for(&self, shard_id: u64) -> u64 {
        self.identify_limiter.read().bucket_for(shard_id)
    }

    pub fn reset_backoff(&self, shard_id: u64) {
        if let Some(backoff) = self.backoffs.get(&shard_id) {
            backoff.reset();
        }
    }

    pub fn set_status(&self, shard_id: u64, status: ShardStatus) {
        self.statuses.insert(shard_id, status);
    }

    pub fn get_status(&self, shard_id: u64) -> ShardStatus {
        self.statuses.get(&shard_id).map(|v| v.value().clone()).unwrap_or(ShardStatus::Disconnected)
    }

    pub async fn acquire_identify(&self, shard_id: u64) {
        let limiter = {
            self.identify_limiter.read().clone()
        };
        limiter.acquire(shard_id).await;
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
                return DisconnectAction::Reconnect;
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

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_identify_limiter_same_bucket_serialises() {
        let lim = IdentifyLimiter::with_window(1, Duration::from_millis(80));
        let start = Instant::now();
        tokio::join!(lim.acquire(0), lim.acquire(1));
        let elapsed = start.elapsed();
        assert!(elapsed >= Duration::from_millis(70));
    }

    #[tokio::test]
    async fn test_identify_limiter_different_buckets_parallel() {
        let lim = IdentifyLimiter::with_window(2, Duration::from_millis(200));
        let start = Instant::now();
        tokio::join!(lim.acquire(0), lim.acquire(1));
        let elapsed = start.elapsed();
        assert!(elapsed < Duration::from_millis(100));
    }

    #[test]
    fn test_shard_backoff_jitter_and_reset() {
        let backoff = ShardBackoff::new(1);
        let mut delays = Vec::new();
        for _ in 0..20 {
            delays.push(backoff.delay());
        }
        let max = delays.iter().cloned().fold(0.0_f64, f64::max);
        let min = delays.iter().cloned().fold(f64::INFINITY, f64::min);
        assert!(max - min > 0.0, "expected non-constant jitter across 20 backoff samples");
        
        backoff.reset();
        let first_delay_after_reset = backoff.delay();
        assert!(first_delay_after_reset <= 2.0);
    }

    #[test]
    fn test_classify_disconnect_codes() {
        let coord = ShardCoordinator::new(1);
        assert_eq!(coord.classify_disconnect(0, Some(1000), None), DisconnectAction::Reconnect);
        assert_eq!(
            coord.classify_disconnect(0, Some(4014), None),
            DisconnectAction::Terminate { code: 4014, message: "Privileged intents required".to_string() }
        );
        assert_eq!(
            coord.classify_disconnect(0, Some(4004), None),
            DisconnectAction::Close { code: 4004, reason: "Authentication failed".to_string() }
        );
        assert_eq!(coord.classify_disconnect(0, None, Some(54)), DisconnectAction::Resume);
        assert_eq!(coord.classify_disconnect(0, None, Some(10054)), DisconnectAction::Resume);
        assert_eq!(coord.classify_disconnect(0, None, None), DisconnectAction::Reconnect);
    }

    #[test]
    fn test_coordinator_status_and_max_concurrency() {
        let coord = ShardCoordinator::new(2);
        assert_eq!(coord.max_concurrency(), 2);
        assert_eq!(coord.bucket_for(3), 1);

        coord.set_max_concurrency(4);
        assert_eq!(coord.max_concurrency(), 4);
        assert_eq!(coord.bucket_for(5), 1);

        assert_eq!(coord.get_status(0), ShardStatus::Disconnected);
        coord.set_status(0, ShardStatus::Connected);
        assert_eq!(coord.get_status(0), ShardStatus::Connected);

        coord.reset_backoff(0);
    }
}
