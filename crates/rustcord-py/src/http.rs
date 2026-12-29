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
        let client = HttpClient::new()
            .map_err(|e| pyo3::exceptions::PyRuntimeError::new_err(e.to_string()))?;
        Ok(Self {
            inner: Arc::new(client),
        })
    }

    #[pyo3(signature = (token = None))]
    fn set_token<'py>(
        &self,
        py: Python<'py>,
        token: Option<String>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client.set_token(token).await;
            Ok(())
        })
    }

    /// Executes an HTTP request and returns `(status, reason, body)` on HTTP responses.
    ///
    /// Returns `(200..299, reason, body)` for success, `(400..599, reason, body)` for Discord
    /// HTTP errors, or raises `TimeoutError` / `RuntimeError` for rate-limit timeout / transport
    /// failures.
    #[pyo3(signature = (method, path, json_body = None, headers = None, query_params = None, route_key = None, major_params = None, max_ratelimit_timeout = None))]
    fn request<'py>(
        &self,
        py: Python<'py>,
        method: String,
        path: String,
        json_body: Option<String>,
        headers: Option<Vec<(String, String)>>,
        query_params: Option<Vec<(String, String)>>,
        route_key: Option<String>,
        major_params: Option<String>,
        max_ratelimit_timeout: Option<f64>,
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

            match client
                .request(
                    &method,
                    &path,
                    body,
                    headers,
                    query_params,
                    route_key.as_deref(),
                    major_params.as_deref(),
                    max_ratelimit_timeout,
                )
                .await
            {
                Ok(val) => Ok((200u16, "OK".to_string(), val)),
                Err(HttpError::Discord {
                    status,
                    reason,
                    body,
                }) => Ok((status, reason, body)),
                Err(HttpError::RateLimited { retry_after, .. }) => Err(
                    pyo3::exceptions::PyTimeoutError::new_err(format!("{}", retry_after)),
                ),
                Err(HttpError::Transport(e)) => Err(pyo3::exceptions::PyOSError::new_err(e)),
            }
        })
    }
}
