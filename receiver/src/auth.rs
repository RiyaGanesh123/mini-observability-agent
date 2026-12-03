
use axum::{
    extract::{Request, State},
    http::{header::AUTHORIZATION, StatusCode},
    middleware::Next,
    response::Response,
};

use subtle::ConstantTimeEq;

pub async fn authenticate(
    State(expected_token): State<String>,
    request: Request,
    next: Next,
) -> Result<Response, StatusCode> {

    let provided_token = request
        .headers()
        .get(AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .ok_or(StatusCode::UNAUTHORIZED)?;

    let valid = provided_token
        .as_bytes()
        .ct_eq(expected_token.as_bytes());

    if !bool::from(valid) {
        return Err(StatusCode::UNAUTHORIZED);
    }

    Ok(next.run(request).await)
}
