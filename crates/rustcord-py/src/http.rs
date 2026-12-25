use pyo3::prelude::*;
use rustcord_core::HttpClient;
use std::sync::Arc;

#[pyclass(subclass, module = "rustcord._rustcord", name = "HttpClient")]
#[derive(Clone)]
pub struct PyHttpClient {
    inner: Arc<HttpClient>,
}

#[pymethods]
impl PyHttpClient {
    #[new]
    fn new() -> Self {
        Self {
            inner: Arc::new(HttpClient::new()),
        }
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

            match client.request(&method, &path, body, None).await {
                Ok(val) => Ok(val.to_string()),
                Err(e) => Err(pyo3::exceptions::PyRuntimeError::new_err(e)),
            }
        })
    }
}
