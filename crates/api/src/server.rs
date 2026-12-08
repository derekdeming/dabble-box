use axum::{
    Json, Router,
    body::Body,
    extract::{DefaultBodyLimit, MatchedPath, Request, State},
    http::{HeaderValue, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
};
use dabblebox_core::protocol::ApiError;
use serde::{Deserialize, Serialize};
use std::{
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use subtle::ConstantTimeEq;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use tracing::Instrument;
use uuid::Uuid;
use zeroize::Zeroizing;

#[derive(Clone)]
pub struct Token(Arc<Zeroizing<String>>);
impl Token {
    pub async fn load(path: &Path) -> Result<Self, ApiFailure> {
        let metadata = tokio::fs::metadata(path)
            .await
            .map_err(ApiFailure::internal)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if metadata.permissions().mode() & 0o077 != 0 {
                return Err(ApiFailure::invalid(
                    "token file must be private to its owner",
                ));
            }
        }
        if metadata.len() > 1024 {
            return Err(ApiFailure::invalid("token file too large"));
        }
        let value = Zeroizing::new(
            tokio::fs::read_to_string(path)
                .await
                .map_err(ApiFailure::internal)?,
        );
        Self::new(value.trim().to_owned())
    }
    pub fn new(value: String) -> Result<Self, ApiFailure> {
        if value.len() < 32
            || value.len() > 1024
            || !value.bytes().all(|byte| byte.is_ascii_graphic())
        {
            return Err(ApiFailure::invalid(
                "tokens require 32–1024 printable ASCII characters",
            ));
        }
        Ok(Self(Arc::new(Zeroizing::new(value))))
    }
    pub fn value(&self) -> &str {
        self.0.as_str()
    }
    fn matches(&self, value: &[u8]) -> bool {
        self.value().as_bytes().ct_eq(value).into()
    }
}
#[derive(Clone)]
pub struct Auth {
    token: Token,
    slots: Arc<Semaphore>,
    deadline: Duration,
}
impl Auth {
    pub fn new(
        token: Token,
        maximum_requests: usize,
        deadline: Duration,
    ) -> Result<Self, ApiFailure> {
        if maximum_requests == 0
            || maximum_requests > 65536
            || deadline.is_zero()
            || deadline > Duration::from_secs(7200)
        {
            return Err(ApiFailure::invalid(
                "invalid request concurrency or deadline",
            ));
        }
        Ok(Self {
            token,
            slots: Arc::new(Semaphore::new(maximum_requests)),
            deadline,
        })
    }
    pub fn protect(&self, router: Router) -> Router {
        router
            .layer(DefaultBodyLimit::max(8 * 1024 * 1024))
            .layer(middleware::from_fn_with_state(self.clone(), authenticate))
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TlsConfig {
    pub certificate: PathBuf,
    pub private_key: PathBuf,
}

#[derive(Debug, thiserror::Error)]
#[error("{code}: {message}")]
pub struct ApiFailure {
    pub status: StatusCode,
    pub code: &'static str,
    pub message: String,
}
impl ApiFailure {
    pub fn invalid(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            code: "invalid_request",
            message: message.into(),
        }
    }
    pub fn conflict(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::CONFLICT,
            code: "conflict",
            message: message.into(),
        }
    }
    pub fn missing() -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            code: "not_found",
            message: "resource not found".into(),
        }
    }
    pub fn internal(error: impl std::fmt::Display) -> Self {
        tracing::error!(error=%error,"request failed");
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            code: "internal_error",
            message: "operation failed; see the correlated service log".into(),
        }
    }
    pub fn unavailable(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::SERVICE_UNAVAILABLE,
            code: "unavailable",
            message: message.into(),
        }
    }
}
impl IntoResponse for ApiFailure {
    fn into_response(self) -> Response {
        (
            self.status,
            Json(ApiError {
                code: self.code.into(),
                message: self.message,
                request_id: String::new(),
            }),
        )
            .into_response()
    }
}
async fn authenticate(State(auth): State<Auth>, mut request: Request, next: Next) -> Response {
    let values = request.headers().get_all("authorization");
    let valid = values.iter().count() == 1
        && values
            .iter()
            .next()
            .and_then(|value| value.as_bytes().strip_prefix(b"Bearer "))
            .is_some_and(|value| auth.token.matches(value));
    if !valid {
        return (
            StatusCode::UNAUTHORIZED,
            Json(ApiError {
                code: "unauthorized".into(),
                message: "valid bearer authentication is required".into(),
                request_id: String::new(),
            }),
        )
            .into_response();
    }
    let request_id = match request.headers().get("x-request-id") {
        Some(value) => match value
            .to_str()
            .ok()
            .and_then(|value| Uuid::parse_str(value).ok())
        {
            Some(id) => id,
            None => return ApiFailure::invalid("x-request-id must be a UUID").into_response(),
        },
        None => Uuid::new_v4(),
    };
    request.extensions_mut().insert(request_id);
    let Ok(_permit) = auth.slots.clone().try_acquire_owned() else {
        return ApiFailure::unavailable("request concurrency limit reached").into_response();
    };
    let route = request
        .extensions()
        .get::<MatchedPath>()
        .map(MatchedPath::as_str)
        .unwrap_or("unmatched")
        .to_owned();
    let span = tracing::info_span!("http_request",request_id=%request_id,route=%route,method=%request.method());
    let mut response =
        match tokio::time::timeout(auth.deadline, next.run(request).instrument(span)).await {
            Ok(response) => response,
            Err(_) => (
                StatusCode::GATEWAY_TIMEOUT,
                Json(ApiError {
                    code: "deadline".into(),
                    message: "request deadline exceeded; a mutation may have completed".into(),
                    request_id: request_id.to_string(),
                }),
            )
                .into_response(),
        };
    if let Ok(value) = HeaderValue::from_str(&request_id.to_string()) {
        response.headers_mut().insert("x-request-id", value);
    }
    response
}

pub async fn serve(
    router: Router,
    address: SocketAddr,
    tls: Option<TlsConfig>,
    stop: CancellationToken,
) -> Result<(), ApiFailure> {
    if let Some(tls) = tls {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let config =
            axum_server::tls_rustls::RustlsConfig::from_pem_file(tls.certificate, tls.private_key)
                .await
                .map_err(ApiFailure::internal)?;
        let handle = axum_server::Handle::new();
        let shutdown = handle.clone();
        let watcher = tokio::spawn(async move {
            stop.cancelled().await;
            shutdown.graceful_shutdown(Some(Duration::from_secs(30)));
        });
        let result = axum_server::bind_rustls(address, config)
            .handle(handle)
            .serve(router.into_make_service())
            .await
            .map_err(ApiFailure::internal);
        watcher.abort();
        let _ = watcher.await;
        result
    } else {
        if !address.ip().is_loopback() {
            return Err(ApiFailure::invalid("remote listeners require TLS"));
        }
        let listener = tokio::net::TcpListener::bind(address)
            .await
            .map_err(ApiFailure::internal)?;
        axum::serve(listener, router)
            .with_graceful_shutdown(stop.cancelled_owned())
            .await
            .map_err(ApiFailure::internal)
    }
}

pub fn binary(data: impl Into<bytes::Bytes>) -> Response {
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "application/octet-stream")
        .body(Body::from(data.into()))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}
