use reqwest::{header::HeaderMap, Client, StatusCode};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;
use tokio::time::{sleep, Duration};

#[derive(Debug, Clone)]
pub enum HttpError {
    Discord { status: u16, code: Option<i32>, message: String },
    RateLimited { retry_after: f64, global: bool },
    Transport(String),
}

impl std::fmt::Display for HttpError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            HttpError::Discord { status, code, message } => {
                write!(f, "HTTP error {} (code: {:?}): {}", status, code, message)
            }
            HttpError::RateLimited { retry_after, global } => {
                write!(f, "Rate limited (global: {}), retry after: {}s", global, retry_after)
            }
            HttpError::Transport(e) => write!(f, "Transport error: {}", e),
        }
    }
}

impl std::error::Error for HttpError {}

#[derive(Debug, Clone)]
struct RateLimitBucket {
    remaining: i32,
    reset_after: f64,
}

#[derive(Debug, Clone)]
pub struct HttpClient {
    client: Client,
    base_url: String,
    token: Arc<RwLock<Option<String>>>,
    buckets: Arc<RwLock<HashMap<String, RateLimitBucket>>>,
}

impl HttpClient {
    pub fn new() -> Result<Self, reqwest::Error> {
        let client = Client::builder()
            .user_agent("DiscordBot (https://github.com/smitewashere/rustcord.py, 2.8.0a)")
            .build()?;
        Ok(Self {
            client,
            base_url: "https://discord.com/api/v10".to_string(),
            token: Arc::new(RwLock::new(None)),
            buckets: Arc::new(RwLock::new(HashMap::new())),
        })
    }

    pub fn with_base_url(base_url: String) -> Result<Self, reqwest::Error> {
        let client = Client::builder()
            .user_agent("DiscordBot (https://github.com/smitewashere/rustcord.py, 2.8.0a)")
            .build()?;
        Ok(Self {
            client,
            base_url,
            token: Arc::new(RwLock::new(None)),
            buckets: Arc::new(RwLock::new(HashMap::new())),
        })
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
    ) -> Result<Option<String>, HttpError> {
        let url = format!("{}{}", self.base_url, path);
        let bucket_key = format!("{}:{}", method.to_uppercase(), path);

        // Check bucket remaining
        {
            let buckets = self.buckets.read().await;
            if let Some(bucket) = buckets.get(&bucket_key) {
                if bucket.remaining <= 0 {
                    let wait_time = (bucket.reset_after * 1000.0).ceil() as u64;
                    drop(buckets);
                    sleep(Duration::from_millis(wait_time)).await;
                }
            }
        }

        let mut retries = 0;
        let max_retries = 5;

        loop {
            let mut req_builder = match method.to_uppercase().as_str() {
                "GET" => self.client.get(&url),
                "POST" => self.client.post(&url),
                "PUT" => self.client.put(&url),
                "DELETE" => self.client.delete(&url),
                "PATCH" => self.client.patch(&url),
                _ => return Err(HttpError::Transport(format!("Unsupported HTTP method: {}", method))),
            };

            if let Some(token) = &*self.token.read().await {
                let auth_header = if token.starts_with("Bot ") || token.starts_with("Bearer ") {
                    token.clone()
                } else {
                    format!("Bot {}", token)
                };
                req_builder = req_builder.header("Authorization", auth_header);
            }

            if let Some(body) = &json_body {
                req_builder = req_builder.json(body);
            }

            let resp = match req_builder.send().await {
                Ok(r) => r,
                Err(e) => return Err(HttpError::Transport(e.to_string())),
            };

            let status = resp.status();
            let headers = resp.headers().clone();

            // Parse rate limit headers if present
            self.update_bucket(&bucket_key, &headers).await;

            if status == StatusCode::TOO_MANY_REQUESTS {
                retries += 1;
                if retries > max_retries {
                    return Err(HttpError::RateLimited { retry_after: 5.0, global: false });
                }

                let retry_after = headers
                    .get("retry-after")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|s| s.parse::<f64>().ok())
                    .unwrap_or(1.0);

                let _is_global = headers
                    .get("x-ratelimit-global")
                    .and_then(|v| v.to_str().ok())
                    .map(|s| s == "true")
                    .unwrap_or(false);

                sleep(Duration::from_secs_f64(retry_after)).await;
                continue;
            }

            if !status.is_success() {
                let text = resp.text().await.unwrap_or_default();
                let code = serde_json::from_str::<Value>(&text)
                    .ok()
                    .and_then(|v| v.get("code").and_then(|c| c.as_i64()).map(|c| c as i32));

                return Err(HttpError::Discord {
                    status: status.as_u16(),
                    code,
                    message: text,
                });
            }

            if status == StatusCode::NO_CONTENT {
                return Ok(None);
            }

            let text = resp.text().await.map_err(|e| HttpError::Transport(e.to_string()))?;
            if text.is_empty() {
                return Ok(None);
            }
            return Ok(Some(text));
        }
    }

    async fn update_bucket(&self, bucket_key: &str, headers: &HeaderMap) {
        if let (Some(rem_val), Some(reset_val)) = (headers.get("x-ratelimit-remaining"), headers.get("x-ratelimit-reset-after")) {
            if let (Ok(rem_str), Ok(reset_str)) = (rem_val.to_str(), reset_val.to_str()) {
                if let (Ok(remaining), Ok(reset_after)) = (rem_str.parse::<i32>(), reset_str.parse::<f64>()) {
                    let mut buckets = self.buckets.write().await;
                    buckets.insert(bucket_key.to_string(), RateLimitBucket { remaining, reset_after });
                }
            }
        }
    }
}
