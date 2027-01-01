use pyo3::exceptions::{PyConnectionResetError, PyOSError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyTuple;
use rustcord_core::gateway::{GatewayClient, GatewayError, GatewayEvent};

pyo3::create_exception!(_rustcord, GatewayHandshakeError, PyOSError);

pub(crate) fn map_gateway_err(err: GatewayError) -> PyErr {
    match err {
        GatewayError::Handshake { status, message } => {
            GatewayHandshakeError::new_err(format!("{}:{}", status, message))
        }
        GatewayError::Transport(e) => PyOSError::new_err(e),
        GatewayError::Closed { code, reason } => {
            PyConnectionResetError::new_err(format!("{}:{}", code, reason))
        }
        GatewayError::Json(e) => PyValueError::new_err(e),
    }
}

#[pyclass(subclass, module = "rustcord._rustcord", name = "GatewayClient")]
#[derive(Clone)]
pub struct PyGatewayClient {
    inner: GatewayClient,
}

#[pymethods]
impl PyGatewayClient {
    #[staticmethod]
    #[pyo3(signature = (url, max_heartbeat_timeout = 60.0, compress = None))]
    fn connect<'py>(
        py: Python<'py>,
        url: String,
        max_heartbeat_timeout: f64,
        compress: Option<String>,
    ) -> PyResult<Bound<'py, PyAny>> {
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let client = GatewayClient::connect_with_compression(
                &url,
                max_heartbeat_timeout,
                compress.as_deref(),
                120,
                60.0,
            )
            .await
            .map_err(map_gateway_err)?;
            Ok(Self { inner: client })
        })
    }

    fn is_open(&self) -> bool {
        self.inner.is_open()
    }

    fn is_ratelimited(&self) -> bool {
        self.inner.is_ratelimited()
    }

    fn latency(&self) -> f64 {
        self.inner.latency()
    }

    fn sequence(&self) -> Option<u64> {
        self.inner.sequence()
    }

    fn close_code(&self) -> Option<u16> {
        self.inner.close_code()
    }

    fn session_id(&self) -> Option<String> {
        self.inner.session_id()
    }

    fn send_text<'py>(&self, py: Python<'py>, payload: String) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client.send_text(payload).await.map_err(map_gateway_err)
        })
    }

    fn send_heartbeat<'py>(&self, py: Python<'py>, payload: String) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client.send_heartbeat(payload).await.map_err(map_gateway_err)
        })
    }

    #[pyo3(signature = (token, os_name, intents = None, shard = None, large_threshold = 250, presence_json = None, compress = true))]
    #[allow(clippy::too_many_arguments)]
    fn send_identify<'py>(
        &self,
        py: Python<'py>,
        token: String,
        os_name: String,
        intents: Option<u64>,
        shard: Option<(u64, u64)>,
        large_threshold: u64,
        presence_json: Option<String>,
        compress: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let presence = match presence_json {
                Some(s) => Some(
                    serde_json::from_str(&s)
                        .map_err(|e| PyValueError::new_err(e.to_string()))?,
                ),
                None => None,
            };
            client
                .send_identify(
                    &token,
                    &os_name,
                    intents,
                    shard,
                    large_threshold,
                    presence,
                    compress,
                )
                .await
                .map_err(map_gateway_err)
        })
    }

    #[pyo3(signature = (token, session_id = None, sequence = None))]
    fn send_resume<'py>(
        &self,
        py: Python<'py>,
        token: String,
        session_id: Option<String>,
        sequence: Option<u64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client
                .send_resume(&token, session_id.as_deref(), sequence)
                .await
                .map_err(map_gateway_err)
        })
    }

    fn recv_event<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let ev = client.recv_event().await;
            Python::attach(|py| -> PyResult<Option<Py<PyAny>>> {
                let Some(event) = ev else {
                    return Ok(None);
                };
                let tup = match event {
                    GatewayEvent::Hello {
                        heartbeat_interval_ms,
                        raw_json,
                    } => PyTuple::new(
                        py,
                        &[
                            "hello".into_pyobject(py)?.into_any(),
                            heartbeat_interval_ms.into_pyobject(py)?.into_any(),
                            raw_json.into_pyobject(py)?.into_any(),
                        ],
                    )?,
                    GatewayEvent::Dispatch {
                        event,
                        data_json,
                        raw_json,
                        sequence,
                    } => PyTuple::new(
                        py,
                        &[
                            "dispatch".into_pyobject(py)?.into_any(),
                            event.into_pyobject(py)?.into_any(),
                            data_json.into_pyobject(py)?.into_any(),
                            raw_json.into_pyobject(py)?.into_any(),
                            sequence.into_pyobject(py)?.into_any(),
                        ],
                    )?,
                    GatewayEvent::HeartbeatAck { latency, raw_json } => PyTuple::new(
                        py,
                        &[
                            "heartbeat_ack".into_pyobject(py)?.into_any(),
                            latency.into_pyobject(py)?.into_any(),
                            raw_json.into_pyobject(py)?.into_any(),
                        ],
                    )?,
                    GatewayEvent::Reconnect { resume } => PyTuple::new(
                        py,
                        &[
                            "reconnect".into_pyobject(py)?.into_any(),
                            resume.into_pyobject(py)?.to_owned().into_any(),
                        ],
                    )?,
                    GatewayEvent::Timeout => {
                        PyTuple::new(py, &["timeout".into_pyobject(py)?.into_any()])?
                    }
                    GatewayEvent::Closed {
                        code,
                        reason,
                        can_reconnect,
                    } => PyTuple::new(
                        py,
                        &[
                            "closed".into_pyobject(py)?.into_any(),
                            code.into_pyobject(py)?.into_any(),
                            reason.into_pyobject(py)?.into_any(),
                            can_reconnect.into_pyobject(py)?.to_owned().into_any(),
                        ],
                    )?,
                };
                Ok(Some(tup.into_any().unbind()))
            })
        })
    }

    #[pyo3(signature = (code = 4000, reason = String::new()))]
    fn close<'py>(&self, py: Python<'py>, code: u16, reason: String) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client.close(code, reason).await;
            Ok(())
        })
    }
}
