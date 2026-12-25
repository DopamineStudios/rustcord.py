use pyo3::prelude::*;
use rustcord_core::http::{HttpClient, HttpError};
use std::sync::Arc;

#[pyclass(subclass, module = "rustcord._rustcord", name = "HttpClient")]
#[derive(Clone)]
pub struct PyHttpClient {
    inner: Arc<HttpClient>,
}

#[pymethods]
impl PyHttpClient {
    #[new]
    fn new() -> PyResult<Self> {
        let client = HttpClient::new().map_err(|e| pyo3::exceptions::PyRuntimeError::new_err(e.to_string()))?;
        Ok(Self {
            inner: Arc::new(client),
        })
    }

    fn set_token<'py>(&self, py: Python<'py>, token: String) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client.set_token(token).await;
            Ok(())
        })
    }

    fn request<'py>(
        &self,
        py: Python<'py>,
        method: String,
        path: String,
        json_body: Option<String>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let body = match json_body {
                Some(s) => match serde_json::from_str(&s) {
                    Ok(v) => Some(v),
                    Err(e) => return Err(pyo3::exceptions::PyValueError::new_err(e.to_string())),
                },
                None => None,
            };

            match client.request(&method, &path, body).await {
                Ok(Some(val)) => Ok(Some(val)),
                Ok(None) => Ok(None),
                Err(HttpError::Discord { status, code: _, message }) => {
                    let err_type = match status {
                        403 => "Forbidden",
                        404 => "NotFound",
                        429 => "RateLimited",
                        500..=599 => "DiscordServerError",
                        _ => "HTTPException",
                    };
                    Err(pyo3::exceptions::PyRuntimeError::new_err(format!("{}: [{}] {}", err_type, status, message)))
                }
                Err(HttpError::RateLimited { retry_after, .. }) => {
                    Err(pyo3::exceptions::PyRuntimeError::new_err(format!("RateLimited: retry after {}s", retry_after)))
                }
                Err(HttpError::Transport(e)) => {
                    Err(pyo3::exceptions::PyRuntimeError::new_err(format!("TransportError: {}", e)))
                }
            }
        })
    }
}
