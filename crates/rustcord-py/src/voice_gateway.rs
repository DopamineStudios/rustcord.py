use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyTuple};
use rustcord_core::voice_gateway::{VoiceGatewayClient, VoiceGatewayEvent};

use crate::gateway::map_gateway_err;

#[pyclass(subclass, module = "rustcord._rustcord", name = "VoiceGatewayClient")]
#[derive(Clone)]
pub struct PyVoiceGatewayClient {
    inner: VoiceGatewayClient,
}

#[pymethods]
impl PyVoiceGatewayClient {
    #[staticmethod]
    #[pyo3(signature = (url, initial_seq_ack = -1, max_heartbeat_timeout = 60.0))]
    fn connect<'py>(
        py: Python<'py>,
        url: String,
        initial_seq_ack: i64,
        max_heartbeat_timeout: f64,
    ) -> PyResult<Bound<'py, PyAny>> {
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let client = VoiceGatewayClient::connect(&url, initial_seq_ack, max_heartbeat_timeout)
                .await
                .map_err(map_gateway_err)?;
            Ok(Self { inner: client })
        })
    }

    fn is_open(&self) -> bool {
        self.inner.is_open()
    }

    fn seq_ack(&self) -> i64 {
        self.inner.seq_ack()
    }

    fn latency(&self) -> f64 {
        self.inner.latency()
    }

    fn average_latency(&self) -> f64 {
        self.inner.average_latency()
    }

    fn close_code(&self) -> Option<u16> {
        self.inner.close_code()
    }

    fn send_text<'py>(&self, py: Python<'py>, payload: String) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client.send_text(payload).await.map_err(map_gateway_err)
        })
    }

    fn send_binary<'py>(&self, py: Python<'py>, opcode: u8, data: Vec<u8>) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client.send_binary(opcode, data).await.map_err(map_gateway_err)
        })
    }

    fn send_identify<'py>(
        &self,
        py: Python<'py>,
        server_id: String,
        user_id: String,
        session_id: String,
        token: String,
        max_dave_protocol_version: u16,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client
                .send_identify(&server_id, &user_id, &session_id, &token, max_dave_protocol_version)
                .await
                .map_err(map_gateway_err)
        })
    }

    fn send_resume<'py>(
        &self,
        py: Python<'py>,
        server_id: String,
        session_id: String,
        token: String,
        seq_ack: i64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client
                .send_resume(&server_id, &session_id, &token, seq_ack)
                .await
                .map_err(map_gateway_err)
        })
    }

    fn send_select_protocol<'py>(
        &self,
        py: Python<'py>,
        ip: String,
        port: u16,
        mode: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client
                .send_select_protocol(&ip, port, &mode)
                .await
                .map_err(map_gateway_err)
        })
    }

    fn send_speaking<'py>(
        &self,
        py: Python<'py>,
        speaking: u8,
        delay: u32,
        ssrc: u32,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client
                .send_speaking(speaking, delay, ssrc)
                .await
                .map_err(map_gateway_err)
        })
    }

    fn send_transition_ready<'py>(
        &self,
        py: Python<'py>,
        transition_id: u16,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client
                .send_transition_ready(transition_id)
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
                    VoiceGatewayEvent::Hello { heartbeat_interval_ms, raw_json } => PyTuple::new(
                        py,
                        &[
                            "hello".into_pyobject(py)?.into_any(),
                            heartbeat_interval_ms.into_pyobject(py)?.into_any(),
                            raw_json.into_pyobject(py)?.into_any(),
                        ],
                    )?,
                    VoiceGatewayEvent::Ready { ssrc, ip, port, modes, raw_json } => PyTuple::new(
                        py,
                        &[
                            "ready".into_pyobject(py)?.into_any(),
                            ssrc.into_pyobject(py)?.into_any(),
                            ip.into_pyobject(py)?.into_any(),
                            port.into_pyobject(py)?.into_any(),
                            modes.into_pyobject(py)?.into_any(),
                            raw_json.into_pyobject(py)?.into_any(),
                        ],
                    )?,
                    VoiceGatewayEvent::SessionDescription { mode, secret_key, dave_protocol_version, raw_json } => PyTuple::new(
                        py,
                        &[
                            "session_description".into_pyobject(py)?.into_any(),
                            mode.into_pyobject(py)?.into_any(),
                            secret_key.into_pyobject(py)?.into_any(),
                            dave_protocol_version.into_pyobject(py)?.into_any(),
                            raw_json.into_pyobject(py)?.into_any(),
                        ],
                    )?,
                    VoiceGatewayEvent::HeartbeatAck { latency, raw_json } => PyTuple::new(
                        py,
                        &[
                            "heartbeat_ack".into_pyobject(py)?.into_any(),
                            latency.into_pyobject(py)?.into_any(),
                            raw_json.into_pyobject(py)?.into_any(),
                        ],
                    )?,
                    VoiceGatewayEvent::Resumed { raw_json } => PyTuple::new(
                        py,
                        &[
                            "resumed".into_pyobject(py)?.into_any(),
                            raw_json.into_pyobject(py)?.into_any(),
                        ],
                    )?,
                    VoiceGatewayEvent::JsonMessage { op, data_json, raw_json } => PyTuple::new(
                        py,
                        &[
                            "json_message".into_pyobject(py)?.into_any(),
                            op.into_pyobject(py)?.into_any(),
                            data_json.into_pyobject(py)?.into_any(),
                            raw_json.into_pyobject(py)?.into_any(),
                        ],
                    )?,
                    VoiceGatewayEvent::BinaryMessage { seq_ack, op, payload } => {
                        let py_bytes = PyBytes::new(py, &payload);
                        PyTuple::new(
                            py,
                            &[
                                "binary_message".into_pyobject(py)?.into_any(),
                                seq_ack.into_pyobject(py)?.into_any(),
                                op.into_pyobject(py)?.into_any(),
                                py_bytes.into_any(),
                            ],
                        )?
                    }
                    VoiceGatewayEvent::Timeout => PyTuple::new(
                        py,
                        &[
                            "timeout".into_pyobject(py)?.into_any(),
                        ],
                    )?,
                    VoiceGatewayEvent::Closed { code, reason } => PyTuple::new(
                        py,
                        &[
                            "closed".into_pyobject(py)?.into_any(),
                            code.into_pyobject(py)?.into_any(),
                            reason.into_pyobject(py)?.into_any(),
                        ],
                    )?,
                };
                Ok(Some(tup.into_any().unbind()))
            })
        })
    }

    #[pyo3(signature = (code = 1000, reason = String::new()))]
    fn close<'py>(&self, py: Python<'py>, code: u16, reason: String) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client.close(code, reason).await;
            Ok(())
        })
    }
}
