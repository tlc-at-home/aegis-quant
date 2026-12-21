//! Axum router composition wiring static assets, REST endpoints, and the 1s/2s SSE stream (`aegis-web::routes`).

use crate::auth::security_and_auth_middleware;
use crate::handlers::{
    get_dashboard_handler, get_health_handler, post_alerts_digest_handler,
    post_alerts_test_handler, post_auth_login_handler, post_auth_logout_handler,
    post_config_handler, post_positions_close_handler, post_reconcile_handler,
    post_risk_tier_handler, post_run_mode_handler, post_vault_inspect_handler,
    post_vault_sync_handler, serve_app_js, serve_apple_touch_icon, serve_brand_asset,
    serve_favicon_32, serve_favicon_ico, serve_index, serve_js_module, serve_site_webmanifest,
    serve_styles_css,
};
use crate::server::AppState;
use crate::stream::sse_stream_handler;
use axum::{
    middleware,
    routing::{get, post},
    Router,
};

/// Builds the complete Aegis Quant Axum `Router` backed by MariaDB 13.0 and the 7 SQL Views.
pub fn build_router(state: AppState) -> Router {
    Router::new()
        // Static Showroom UI & Brand Assets (web/static/)
        .route("/", get(serve_index))
        .route("/index.html", get(serve_index))
        .route("/styles.css", get(serve_styles_css))
        .route("/static/styles.css", get(serve_styles_css))
        .route("/app.js", get(serve_app_js))
        .route("/static/app.js", get(serve_app_js))
        .route("/js/:filename", get(serve_js_module))
        .route("/favicon.ico", get(serve_favicon_ico))
        .route("/favicon-32x32.png", get(serve_favicon_32))
        .route("/apple-touch-icon.png", get(serve_apple_touch_icon))
        .route("/site.webmanifest", get(serve_site_webmanifest))
        .route("/assets/:filename", get(serve_brand_asset))
        // REST API & Real-Time SSE Stream
        .route("/api/v1/health", get(get_health_handler))
        .route("/api/v1/dashboard", get(get_dashboard_handler))
        .route("/api/v1/state", get(get_dashboard_handler))
        .route("/api/v1/stream", get(sse_stream_handler))
        .route("/api/v1/risk-tier", post(post_risk_tier_handler))
        .route("/api/v1/run-mode", post(post_run_mode_handler))
        .route("/api/v1/config", post(post_config_handler))
        .route("/api/v1/alerts/test", post(post_alerts_test_handler))
        .route("/api/v1/alerts/digest", post(post_alerts_digest_handler))
        .route(
            "/api/v1/positions/close",
            post(post_positions_close_handler),
        )
        .route("/api/v1/reconcile", post(post_reconcile_handler))
        .route("/api/v1/vault/inspect", post(post_vault_inspect_handler))
        .route("/api/v1/vault/sync", post(post_vault_sync_handler))
        .route("/api/v1/auth/login", post(post_auth_login_handler))
        .route("/api/v1/auth/logout", post(post_auth_logout_handler))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            security_and_auth_middleware,
        ))
        .with_state(state)
}

#[cfg(test)]
mod tests {
    use crate::assets::{
        resolve_brand_asset, StaticAssetEntry, ASSET_APPLE_TOUCH_ICON, ASSET_FAVICON_32,
        ASSET_FAVICON_ICO, ASSET_SITE_WEBMANIFEST,
    };
    use axum::{
        body::Body,
        extract::Path,
        http::{header, Request, StatusCode},
        response::{IntoResponse, Response},
        routing::get,
        Router,
    };
    use tower::ServiceExt;

    fn embedded_asset_ok(asset: &'static StaticAssetEntry) -> Response {
        (
            StatusCode::OK,
            [(header::CONTENT_TYPE, asset.content_type)],
            asset.bytes,
        )
            .into_response()
    }

    fn brand_routes_test_router() -> Router {
        Router::new()
            .route(
                "/favicon.ico",
                get(|| async { embedded_asset_ok(&ASSET_FAVICON_ICO) }),
            )
            .route(
                "/favicon-32x32.png",
                get(|| async { embedded_asset_ok(&ASSET_FAVICON_32) }),
            )
            .route(
                "/apple-touch-icon.png",
                get(|| async { embedded_asset_ok(&ASSET_APPLE_TOUCH_ICON) }),
            )
            .route(
                "/site.webmanifest",
                get(|| async { embedded_asset_ok(&ASSET_SITE_WEBMANIFEST) }),
            )
            .route(
                "/assets/:filename",
                get(|Path(filename): Path<String>| async move {
                    match resolve_brand_asset(&filename) {
                        Some(asset) => embedded_asset_ok(asset),
                        None => (StatusCode::NOT_FOUND, "Not Found").into_response(),
                    }
                }),
            )
    }

    #[tokio::test]
    async fn test_brand_asset_routes_non_db_status_and_content_types() {
        let app = brand_routes_test_router();

        for (uri, expected_ct) in [
            ("/favicon.ico", "image/x-icon"),
            ("/favicon-32x32.png", "image/png"),
            ("/apple-touch-icon.png", "image/png"),
            (
                "/site.webmanifest",
                "application/manifest+json; charset=utf-8",
            ),
            ("/assets/aegis-icon-192.png", "image/png"),
            ("/assets/aegis-icon-512.png", "image/png"),
        ] {
            let res = app
                .clone()
                .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(res.status(), StatusCode::OK, "expected 200 for {uri}");
            let ct = res
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok());
            assert_eq!(ct, Some(expected_ct), "unexpected Content-Type for {uri}");
            let body = axum::body::to_bytes(res.into_body(), 1024 * 1024)
                .await
                .unwrap();
            assert!(!body.is_empty(), "expected non-empty body for {uri}");
        }

        let res_404 = app
            .oneshot(
                Request::builder()
                    .uri("/assets/unknown.png")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res_404.status(), StatusCode::NOT_FOUND);
    }
}
