use crate::cluster::admin;
use crate::error::ApiError;
use crate::state::AppState;
use axum::Json;
use axum::extract::{Path, State};
use futures_util::future::join_all;
use serde_json::{Value, json};

pub async fn list(State(state): State<AppState>) -> Json<Value> {
    let handles = state.registry.all();
    let healths = join_all(handles.iter().map(|h| h.health())).await;
    let clusters: Vec<Value> = handles
        .iter()
        .zip(healths)
        .map(|(h, (health, as_of))| {
            json!({
                "name": h.name,
                "status": health.status,
                "broker_count": health.broker_count,
                "error": health.error,
                // How Arne reaches it and whether it may change it — what a
                // page needs to offer an action, or the CLI command and the
                // client.properties to run it with. Never the credentials.
                "bootstrap": h.config.bootstrap,
                "sasl": h.config.sasl.as_ref().map(|s| json!({ "mechanism": s.mechanism.name(), "tls": s.tls })),
                "actions": { "reset_offsets": h.config.actions.reset_offsets, "publish": h.config.actions.publish },
                // The reading may be served from cache (stale-while-
                // revalidate) — it states its own sample time.
                "as_of": as_of,
            })
        })
        .collect();
    // The build identifies itself by the COMMIT it was built from (baked in
    // as a compile-time env, set from a Docker build arg). Only the commit:
    // releases are promotions of an existing main build, so a version number
    // is a name the registry gives the artifact later — the binary states
    // what it verifiably is. Rides this response because the sidebar already
    // polls it. Absent (null) when the build was given none: a bare `cargo
    // run` states nothing rather than inventing an identity. option_env! is
    // compile-time, so the positive path is verified against the built image.
    Json(json!({ "clusters": clusters, "version": option_env!("ARNE_BUILD_VERSION") }))
}

/// What Arne has asked this cluster's brokers, as librdkafka counted it.
/// Diagnostic: empty until `broker_call_stats_ms` is configured for the
/// cluster, and it never itself talks to a broker.
pub async fn broker_calls(
    State(state): State<AppState>,
    Path(cluster): Path<String>,
) -> Result<Json<crate::cluster::call_stats::CallReport>, ApiError> {
    let handle = state.registry.get(&cluster)?;
    handle.serve_client_events();
    Ok(Json(handle.call_stats.report()))
}

pub async fn overview(
    State(state): State<AppState>,
    Path(cluster): Path<String>,
) -> Result<Json<std::sync::Arc<admin::Overview>>, ApiError> {
    let handle = state.registry.get(&cluster)?;
    Ok(Json(admin::overview(handle).await?))
}
