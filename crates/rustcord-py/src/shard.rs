use pyo3::prelude::*;
use rustcord_core::shard::{DisconnectAction, ShardCoordinator, IdentifyLimiter};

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
