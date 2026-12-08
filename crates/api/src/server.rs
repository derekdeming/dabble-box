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
    maximum_connections: usize,
    stop: CancellationToken,
) -> Result<(), ApiFailure> {
    if maximum_connections == 0 || maximum_connections > 65536 {
        return Err(ApiFailure::invalid("invalid connection limit"));
    }
    if tls.is_none() && !address.ip().is_loopback() {
        return Err(ApiFailure::invalid("remote listeners require TLS"));
    }
    let tls = match tls {
        Some(config) => Some(load_tls(config).await?),
        None => None,
    };
    let listener = tokio::net::TcpListener::bind(address)
        .await
        .map_err(ApiFailure::internal)?;
    let slots = Arc::new(Semaphore::new(maximum_connections));
    let mut connections = tokio::task::JoinSet::new();
    let outcome = loop {
        tokio::select! {
            _ = stop.cancelled() => break Ok(()),
            Some(result) = connections.join_next(), if !connections.is_empty() => {
                if let Err(error) = result { tracing::error!(error=%error, "HTTP connection worker failed"); }
            }
            accepted = listener.accept() => {
                let (stream, _) = match accepted { Ok(value) => value, Err(error) => break Err(ApiFailure::internal(error)) };
                let Ok(permit) = slots.clone().try_acquire_owned() else { continue; };
                let router = router.clone(); let tls = tls.clone(); let stopping = stop.clone();
                connections.spawn(async move {
                    let _permit = permit;
                    if let Some(acceptor) = tls {
                        let stream = tokio::select! { _ = stopping.cancelled() => return, result = tokio::time::timeout(Duration::from_secs(5), acceptor.accept(stream)) => match result { Ok(Ok(stream)) => stream, _ => return } };
                        connection(stream, router, stopping).await;
                    } else { connection(stream, router, stopping).await; }
                });
            }
        }
    };
    stop.cancel();
    while connections.join_next().await.is_some() {}
    outcome
}
async fn load_tls(config: TlsConfig) -> Result<tokio_rustls::TlsAcceptor, ApiFailure> {
    for path in [&config.certificate, &config.private_key] {
        if tokio::fs::metadata(path)
            .await
            .map_err(ApiFailure::internal)?
            .len()
            > 1024 * 1024
        {
            return Err(ApiFailure::invalid("TLS file exceeds size limit"));
        }
    }
    let certificate = tokio::fs::read(config.certificate)
        .await
        .map_err(ApiFailure::internal)?;
    let key = Zeroizing::new(
        tokio::fs::read(config.private_key)
            .await
            .map_err(ApiFailure::internal)?,
    );
    let certificates = rustls_pemfile::certs(&mut certificate.as_slice())
        .collect::<Result<Vec<_>, _>>()
        .map_err(ApiFailure::internal)?;
    let key = rustls_pemfile::private_key(&mut key.as_slice())
        .map_err(ApiFailure::internal)?
        .ok_or_else(|| ApiFailure::invalid("TLS private key missing"))?;
    let mut server = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(ApiFailure::internal)?
    .with_no_client_auth()
    .with_single_cert(certificates, key)
    .map_err(ApiFailure::internal)?;
    server.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(tokio_rustls::TlsAcceptor::from(Arc::new(server)))
}
async fn connection<I>(stream: I, router: Router, stop: CancellationToken)
where
    I: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    use hyper_util::{
        rt::{TokioExecutor, TokioIo, TokioTimer},
        server::conn::auto::Builder,
        service::TowerToHyperService,
    };
    let mut builder = Builder::new(TokioExecutor::new());
    builder
        .http1()
        .timer(TokioTimer::new())
        .header_read_timeout(Duration::from_secs(5))
        .max_buf_size(32 * 1024);
    builder
        .http2()
        .timer(TokioTimer::new())
        .max_concurrent_streams(16)
        .max_header_list_size(16 * 1024)
        .keep_alive_interval(Duration::from_secs(15))
        .keep_alive_timeout(Duration::from_secs(5));
    let connection = builder
        .serve_connection_with_upgrades(TokioIo::new(stream), TowerToHyperService::new(router));
    tokio::pin!(connection);
    tokio::select! {
        result = &mut connection => { if let Err(error) = result { tracing::debug!(error=%error, "HTTP connection closed"); } }
        _ = stop.cancelled() => { connection.as_mut().graceful_shutdown(); let _ = tokio::time::timeout(Duration::from_secs(30), connection).await; }
    }
}

pub fn binary(data: impl Into<bytes::Bytes>) -> Response {
    let mut response = Response::new(Body::from(data.into()));
    response.headers_mut().insert(
        "content-type",
        HeaderValue::from_static("application/octet-stream"),
    );
    response
}
