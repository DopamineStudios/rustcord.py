use dashmap::DashMap;
use reqwest::{header::HeaderMap, Client, StatusCode};
use serde_json::Value;
use std::sync::Arc;
use tokio::sync::RwLock;
use tokio::time::{sleep, Duration, Instant};

#[derive(Debug, Clone)]
pub enum HttpError {
    Discord {
        status: u16,
        reason: String,
        body: Option<String>,
    },
    RateLimited {
        retry_after: f64,
        global: bool,
    },
    Transport(String),
}

impl std::fmt::Display for HttpError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            HttpError::Discord { status, reason, body } => {
                write!(
                    f,
                    "HTTP error {} {}: {}",
                    status,
                    reason,
                    body.as_deref().unwrap_or("")
                )
            }
            HttpError::RateLimited { retry_after, global } => {
                write!(
                    f,
                    "Rate limited (global: {}), retry after: {}s",
                    global, retry_after
                )
            }
            HttpError::Transport(e) => write!(f, "Transport error: {}", e),
        }
    }
}

impl std::error::Error for HttpError {}

#[derive(Debug, Clone)]
struct RateLimitBucket {
    remaining: i32,
    reset_at: Instant,
}

#[derive(Debug, Clone)]
pub struct HttpClient {
    client: Client,
    base_url: String,
    token: Arc<RwLock<Option<String>>>,
    route_hashes: Arc<DashMap<String, String>>,
    buckets: Arc<DashMap<String, RateLimitBucket>>,
    global_reset_at: Arc<RwLock<Option<Instant>>>,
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
            route_hashes: Arc::new(DashMap::new()),
            buckets: Arc::new(DashMap::new()),
            global_reset_at: Arc::new(RwLock::new(None)),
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
            route_hashes: Arc::new(DashMap::new()),
            buckets: Arc::new(DashMap::new()),
            global_reset_at: Arc::new(RwLock::new(None)),
        })
    }

    pub async fn set_token(&self, token: Option<String>) {
        let mut t = self.token.write().await;
        *t = token;
    }

    fn resolve_bucket_key(&self, route_key: &str, major_params: &str) -> String {
        if let Some(hash) = self.route_hashes.get(route_key) {
            format!("{}:{}", hash.value(), major_params)
        } else {
            format!("{}:{}", route_key, major_params)
        }
    }

    pub async fn request(
        &self,
        method: &str,
        path: &str,
        json_body: Option<Value>,
        extra_headers: Option<Vec<(String, String)>>,
        query_params: Option<Vec<(String, String)>>,
        route_key: Option<&str>,
        major_params: Option<&str>,
        max_ratelimit_timeout: Option<f64>,
    ) -> Result<Option<String>, HttpError> {
        let url = if path.starts_with("http://") || path.starts_with("https://") {
            path.to_string()
        } else {
            format!("{}{}", self.base_url, path)
        };

        let r_key = route_key.unwrap_or(path);
        let m_params = major_params.unwrap_or("");
        let bucket_key = self.resolve_bucket_key(r_key, m_params);

        // Wait for any active global rate limit window.
        {
            let global_guard = self.global_reset_at.read().await;
            if let Some(reset_at) = *global_guard {
                if let Some(wait) = reset_at.checked_duration_since(Instant::now()) {
                    if let Some(max_timeout) = max_ratelimit_timeout {
                        if wait.as_secs_f64() > max_timeout {
                            return Err(HttpError::RateLimited {
                                retry_after: wait.as_secs_f64(),
                                global: true,
                            });
                        }
                    }
                    drop(global_guard);
                    sleep(wait).await;
                }
            }
        }

        // Wait for any exhausted per-bucket rate limit window if not yet expired.
        if let Some(bucket) = self.buckets.get(&bucket_key) {
            if bucket.remaining <= 0 {
                if let Some(wait) = bucket.reset_at.checked_duration_since(Instant::now()) {
                    if let Some(max_timeout) = max_ratelimit_timeout {
                        if wait.as_secs_f64() > max_timeout {
                            return Err(HttpError::RateLimited {
                                retry_after: wait.as_secs_f64(),
                                global: false,
                            });
                        }
                    }
                    drop(bucket);
                    sleep(wait).await;
                } else {
                    drop(bucket);
                    self.buckets.remove(&bucket_key);
                }
            }
        }

        let max_retries = 5u32;
        for attempt in 0..max_retries {
            let mut req_builder = match method.to_uppercase().as_str() {
                "GET" => self.client.get(&url),
                "POST" => self.client.post(&url),
                "PUT" => self.client.put(&url),
                "DELETE" => self.client.delete(&url),
                "PATCH" => self.client.patch(&url),
                _ => {
                    return Err(HttpError::Transport(format!(
                        "Unsupported HTTP method: {}",
                        method
                    )))
                }
            };

            if let Some(token) = &*self.token.read().await {
                let auth_header = if token.starts_with("Bot ") || token.starts_with("Bearer ") {
                    token.clone()
                } else {
                    format!("Bot {}", token)
                };
                req_builder = req_builder.header("Authorization", auth_header);
            }

            if let Some(ref headers) = extra_headers {
                for (k, v) in headers {
                    req_builder = req_builder.header(k.as_str(), v.as_str());
                }
            }

            if let Some(ref params) = query_params {
                req_builder = req_builder.query(params);
            }

            if let Some(ref body) = json_body {
                req_builder = req_builder.json(body);
            }

            let resp = match req_builder.send().await {
                Ok(r) => r,
                Err(e) => return Err(HttpError::Transport(e.to_string())),
            };

            let status = resp.status();
            let reason = status.canonical_reason().unwrap_or("").to_string();
            let headers = resp.headers().clone();

            self.update_bucket(r_key, m_params, &headers, status == StatusCode::TOO_MANY_REQUESTS);

            if status == StatusCode::TOO_MANY_REQUESTS {
                let body_text = resp.text().await.unwrap_or_default();
                let body_json: Option<Value> = serde_json::from_str(&body_text).ok();
                let retry_after = body_json
                    .as_ref()
                    .and_then(|v| v.get("retry_after").and_then(|r| r.as_f64()))
                    .or_else(|| {
                        headers
                            .get("retry-after")
                            .and_then(|v| v.to_str().ok())
                            .and_then(|s| s.parse::<f64>().ok())
                    })
                    .unwrap_or(1.0);

                let is_global = body_json
                    .as_ref()
                    .and_then(|v| v.get("global").and_then(|g| g.as_bool()))
                    .unwrap_or_else(|| {
                        headers
                            .get("x-ratelimit-global")
                            .and_then(|v| v.to_str().ok())
                            .map(|s| s == "true")
                            .unwrap_or(false)
                    });

                if let Some(max_timeout) = max_ratelimit_timeout {
                    if retry_after > max_timeout {
                        return Err(HttpError::RateLimited {
                            retry_after,
                            global: is_global,
                        });
                    }
                }

                if attempt + 1 >= max_retries {
                    return Err(HttpError::RateLimited {
                        retry_after,
                        global: is_global,
                    });
                }

                if is_global {
                    let mut g = self.global_reset_at.write().await;
                    *g = Some(Instant::now() + Duration::from_secs_f64(retry_after));
                }

                sleep(Duration::from_secs_f64(retry_after)).await;
                continue;
            }

            if matches!(status.as_u16(), 500 | 502 | 504 | 524) && attempt + 1 < max_retries {
                sleep(Duration::from_secs(1 + (attempt as u64) * 2)).await;
                continue;
            }

            if !status.is_success() {
                let text = resp.text().await.unwrap_or_default();
                return Err(HttpError::Discord {
                    status: status.as_u16(),
                    reason,
                    body: if text.is_empty() { None } else { Some(text) },
                });
            }

            if status == StatusCode::NO_CONTENT {
                return Ok(None);
            }

            let text = resp
                .text()
                .await
                .map_err(|e| HttpError::Transport(e.to_string()))?;
            if text.is_empty() {
                return Ok(None);
            }
            return Ok(Some(text));
        }

        Err(HttpError::Transport("Exhausted HTTP retries".to_string()))
    }

    fn update_bucket(
        &self,
        route_key: &str,
        major_params: &str,
        headers: &HeaderMap,
        is_429: bool,
    ) {
        if let Some(hash_val) = headers.get("x-ratelimit-bucket") {
            if let Ok(hash_str) = hash_val.to_str() {
                self.route_hashes
                    .insert(route_key.to_string(), hash_str.to_string());
            }
        }

        if is_429 {
            return;
        }

        if let (Some(rem_val), Some(reset_val)) = (
            headers.get("x-ratelimit-remaining"),
            headers.get("x-ratelimit-reset-after"),
        ) {
            if let (Ok(rem_str), Ok(reset_str)) = (rem_val.to_str(), reset_val.to_str()) {
                if let (Ok(remaining), Ok(reset_after)) =
                    (rem_str.parse::<i32>(), reset_str.parse::<f64>())
                {
                    let key = self.resolve_bucket_key(route_key, major_params);
                    let reset_at = Instant::now() + Duration::from_secs_f64(reset_after.max(0.0));
                    self.buckets
                        .insert(key, RateLimitBucket { remaining, reset_at });
                }
            }
        }
    }
}
