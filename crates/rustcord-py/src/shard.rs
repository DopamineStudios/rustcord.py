use pyo3::prelude::*;
use pyo3::exceptions::PyValueError;
use rustcord_core::shard::{DisconnectAction, ShardCoordinator, IdentifyLimiter, ShardStatus};

#[pyclass(subclass, module = "rustcord._rustcord", name = "IdentifyLimiter")]
#[derive(Clone)]
pub struct PyIdentifyLimiter {
    inner: IdentifyLimiter,
}

#[pymethods]
impl PyIdentifyLimiter {
    #[new]
    fn new(max_concurrency: usize) -> Self {
        Self {
            inner: IdentifyLimiter::new(max_concurrency),
        }
    }

    fn acquire<'py>(&self, py: Python<'py>, shard_id: u64) -> PyResult<Bound<'py, PyAny>> {
        let limiter = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            limiter.acquire(shard_id).await;
            Ok(())
        })
    }

    fn bucket_for(&self, shard_id: u64) -> u64 {
        self.inner.bucket_for(shard_id)
    }

    fn max_concurrency(&self) -> usize {
        self.inner.max_concurrency()
    }
}

#[pyclass(subclass, module = "rustcord._rustcord", name = "ShardCoordinator")]
#[derive(Clone)]
pub struct PyShardCoordinator {
    inner: ShardCoordinator,
}

#[pymethods]
impl PyShardCoordinator {
    #[new]
    fn new(max_concurrency: usize) -> Self {
        Self {
            inner: ShardCoordinator::new(max_concurrency),
        }
    }

    fn set_max_concurrency(&self, max_concurrency: usize) {
        self.inner.set_max_concurrency(max_concurrency);
    }

    fn max_concurrency(&self) -> usize {
        self.inner.max_concurrency()
    }

    fn bucket_for(&self, shard_id: u64) -> u64 {
        self.inner.bucket_for(shard_id)
    }

    fn reset_backoff(&self, shard_id: u64) {
        self.inner.reset_backoff(shard_id);
    }

    #[pyo3(signature = (shard_id, status, code = None))]
    fn set_status(&self, shard_id: u64, status: &str, code: Option<u16>) -> PyResult<()> {
        let st = match status.to_lowercase().as_str() {
            "disconnected" => ShardStatus::Disconnected,
            "connecting" => ShardStatus::Connecting,
            "connected" => ShardStatus::Connected,
            "resuming" => ShardStatus::Resuming,
            "closed" => ShardStatus::Closed { code: code.unwrap_or(1000) },
            _ => return Err(PyValueError::new_err(format!("Invalid shard status: {}", status))),
        };
        self.inner.set_status(shard_id, st);
        Ok(())
    }

    fn get_status(&self, shard_id: u64) -> String {
        match self.inner.get_status(shard_id) {
            ShardStatus::Disconnected => "disconnected".to_string(),
            ShardStatus::Connecting => "connecting".to_string(),
            ShardStatus::Connected => "connected".to_string(),
            ShardStatus::Resuming => "resuming".to_string(),
            ShardStatus::Closed { .. } => "closed".to_string(),
        }
    }

    fn acquire_identify<'py>(&self, py: Python<'py>, shard_id: u64) -> PyResult<Bound<'py, PyAny>> {
        let coordinator = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            coordinator.acquire_identify(shard_id).await;
            Ok(())
        })
    }

    #[pyo3(signature = (shard_id, code = None, errno = None))]
    fn classify_disconnect(&self, shard_id: u64, code: Option<u16>, errno: Option<i32>) -> String {
        let action = self.inner.classify_disconnect(shard_id, code, errno);
        match action {
            DisconnectAction::Terminate { .. } => "terminate".to_string(),
            DisconnectAction::Close { .. } => "close".to_string(),
            DisconnectAction::Resume => "resume".to_string(),
            DisconnectAction::Reconnect => "reconnect".to_string(),
        }
    }

    fn get_backoff_delay(&self, shard_id: u64) -> f64 {
        self.inner.get_backoff_delay(shard_id)
    }
}
