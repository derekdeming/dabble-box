use crate::Token;
use dabblebox_core::protocol::ApiError;
use futures::StreamExt;
use serde::{Serialize, de::DeserializeOwned};
use std::time::Duration;
use uuid::Uuid;

#[derive(Debug, thiserror::Error)]
pub enum ClientError {
    #[error("invalid service endpoint")]
    Endpoint,
    #[error("service transport failed")]
    Transport(#[source] reqwest::Error),
    #[error("service returned {status}: {code}: {message}")]
    Response {
        status: u16,
        code: String,
        message: String,
    },
    #[error("service response exceeds its size limit")]
    Size,
    #[error("invalid service response")]
    Encoding(#[from] serde_json::Error),
}
#[derive(Clone)]
pub struct ApiTransport {
    client: reqwest::Client,
    token: Token,
}

impl ApiTransport {
    pub fn new(token: Token) -> Result<Self, ClientError> {
        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .redirect(reqwest::redirect::Policy::none())
            .pool_max_idle_per_host(4)
            .build()
            .map_err(ClientError::Transport)?;
        Ok(Self { client, token })
    }

    /// Bind an endpoint and request deadline to the existing connection pool.
    pub fn for_endpoint(
        &self,
        endpoint: &str,
        deadline: Duration,
    ) -> Result<ApiClient, ClientError> {
        let base = reqwest::Url::parse(endpoint).map_err(|_| ClientError::Endpoint)?;
        let local = matches!(base.host_str(), Some("127.0.0.1" | "[::1]" | "::1"));
        if !base.username().is_empty()
            || base.path() != "/"
            || deadline.is_zero()
            || deadline > Duration::from_secs(7200)
            || base.password().is_some()
            || base.query().is_some()
            || base.fragment().is_some()
            || (base.scheme() != "https" && !(base.scheme() == "http" && local))
        {
            return Err(ClientError::Endpoint);
        }
        Ok(ApiClient {
            base,
            transport: self.clone(),
            deadline,
        })
    }
}

#[derive(Clone)]
pub struct ApiClient {
    base: reqwest::Url,
    transport: ApiTransport,
    deadline: Duration,
}

impl ApiClient {
    pub fn new(endpoint: &str, token: Token, deadline: Duration) -> Result<Self, ClientError> {
        ApiTransport::new(token)?.for_endpoint(endpoint, deadline)
    }
    pub async fn request<T: Serialize, R: DeserializeOwned>(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<&T>,
        request_id: Uuid,
    ) -> Result<R, ClientError> {
        if !path.starts_with("/v1/") {
            return Err(ClientError::Endpoint);
        }
        let url = self.base.join(path).map_err(|_| ClientError::Endpoint)?;
        let mut request = self
            .transport
            .client
            .request(method, url)
            .timeout(self.deadline)
            .bearer_auth(self.transport.token.value())
            .header("x-request-id", request_id.to_string());
        if let Some(body) = body {
            request = request.json(body);
        }
        let response = request.send().await.map_err(ClientError::Transport)?;
        let status = response.status();
        if response
            .content_length()
            .is_some_and(|bytes| bytes > 16 * 1024 * 1024)
        {
            return Err(ClientError::Size);
        }
        let mut stream = response.bytes_stream();
        let mut bytes = Vec::new();
        while let Some(part) = stream.next().await {
            let part = part.map_err(ClientError::Transport)?;
            if part.len() > (16_usize * 1024 * 1024).saturating_sub(bytes.len()) {
                return Err(ClientError::Size);
            }
            bytes.extend_from_slice(&part);
        }
        if !status.is_success() {
            let error: ApiError = serde_json::from_slice(&bytes)?;
            return Err(ClientError::Response {
                status: status.as_u16(),
                code: error.code,
                message: error.message,
            });
        }
        Ok(serde_json::from_slice(&bytes)?)
    }
    pub async fn get<R: DeserializeOwned>(&self, path: &str) -> Result<R, ClientError> {
        self.request::<(), R>(reqwest::Method::GET, path, None, Uuid::new_v4())
            .await
    }
}
