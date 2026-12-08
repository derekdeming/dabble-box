#![allow(clippy::unwrap_used)]
use axum::{
    Json, Router,
    body::Body,
    http::{Request, StatusCode},
    routing::post,
};
use dabblebox_api::{Auth, Token};
use dabblebox_core::protocol::FileWrite;
use std::{sync::Arc, time::Duration};
use tokio::sync::Notify;
use tower::ServiceExt;

fn request(token: &str, body: Body) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri("/v1/test")
        .header("authorization", format!("Bearer {token}"))
        .header("content-type", "application/json")
        .body(body)
        .unwrap()
}
#[tokio::test]
async fn authentication_precedes_body_processing_and_body_size_is_bounded() {
    let token = "a".repeat(32);
    let router = Auth::new(
        Token::new(token.clone()).unwrap(),
        2,
        Duration::from_secs(1),
    )
    .unwrap()
    .protect(Router::new().route(
        "/v1/test",
        post(|Json(_): Json<FileWrite>| async { StatusCode::OK }),
    ));
    assert_eq!(
        router
            .clone()
            .oneshot(request("wrong", Body::from("invalid JSON")))
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    let oversized = format!(
        "{{\"path\":\"file\",\"data\":\"{}\"}}",
        "A".repeat(9 * 1024 * 1024)
    );
    assert_eq!(
        router
            .oneshot(request(&token, Body::from(oversized)))
            .await
            .unwrap()
            .status(),
        StatusCode::PAYLOAD_TOO_LARGE
    );
}
#[tokio::test]
async fn admission_rejects_excess_work_and_deadlines_release_the_slot() {
    let token = "b".repeat(32);
    let entered = Arc::new(Notify::new());
    let observed = entered.clone();
    let router = Auth::new(
        Token::new(token.clone()).unwrap(),
        1,
        Duration::from_millis(200),
    )
    .unwrap()
    .protect(Router::new().route(
        "/v1/test",
        post(move || {
            let entered = entered.clone();
            async move {
                entered.notify_one();
                std::future::pending::<()>().await;
                StatusCode::OK
            }
        }),
    ));
    let first = tokio::spawn(router.clone().oneshot(request(&token, Body::empty())));
    observed.notified().await;
    assert_eq!(
        router
            .clone()
            .oneshot(request(&token, Body::empty()))
            .await
            .unwrap()
            .status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    let response = first.await.unwrap().unwrap();
    assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
    assert!(response.headers().contains_key("x-request-id"));
    assert_eq!(
        router
            .oneshot(request(&token, Body::empty()))
            .await
            .unwrap()
            .status(),
        StatusCode::GATEWAY_TIMEOUT
    );
}
