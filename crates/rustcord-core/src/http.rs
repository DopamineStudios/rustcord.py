use reqwest::{Client, StatusCode};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;

#[derive(Debug, Clone)]
pub struct HttpClient {
    client: Client,
    token: Arc<RwLock<Option<String>>>,
    _bucket_limits: Arc<RwLock<HashMap<String, u64>>>,
}

impl HttpClient {
    pub fn new() -> Self {
        Self {
            client: Client::builder()
                .user_agent("DiscordBot (https://github.com/smitewashere/rustcord.py, 2.8.0a)")
                .build()
                .unwrap(),
            token: Arc::new(RwLock::new(None)),
            _bucket_limits: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    pub async fn set_token(&self, token: String) {
        let mut t = self.token.write().await;
        *t = Some(token);
    }

    pub async fn request(
        &self,
        method: &str,
        path: &str,
        json_body: Option<Value>,
        _pyo3_client_stub: Option<()>,
    ) -> Result<Value, String> {
        let url = format!("https://discord.com/api/v10{}", path);
        let mut req_builder = match method.to_uppercase().as_str() {
            "GET" => self.client.get(&url),
            "POST" => self.client.post(&url),
            "PUT" => self.client.put(&url),
            "DELETE" => self.client.delete(&url),
            "PATCH" => self.client.patch(&url),
            _ => return Err(format!("Unsupported HTTP method: {}", method)),
        };

        if let Some(token) = &*self.token.read().await {
            req_builder = req_builder.header("Authorization", format!("Bot {}", token));
        }

        if let Some(body) = json_body {
            req_builder = req_builder.json(&body);
        }

        let resp = req_builder.send().await.map_err(|e| e.to_string())?;
        let status = resp.status();

        if status == StatusCode::TOO_MANY_REQUESTS {
            return Err("RateLimited".into());
        } else if status == StatusCode::NOT_FOUND {
            return Err("NotFound".into());
        } else if status == StatusCode::FORBIDDEN {
            return Err("Forbidden".into());
        } else if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            return Err(format!("HTTP error {}: {}", status, text));
        }

        let text = resp.text().await.map_err(|e| e.to_string())?;
        if text.is_empty() {
            Ok(Value::Null)
        } else {
            serde_json::from_str(&text).map_err(|e| e.to_string())
        }
    }
}
